//! The audit entries of a session, one for each of its request, its start and
//! its end, and `GET /api/v1/sessions`, which lists sessions from them.

use std::num::NonZeroU64;
use std::time::Duration;

use anyhow::Context;
use axum::http::StatusCode;
use ed25519_dalek::SigningKey;
use rstest::rstest;
use serde_json::{Value, json};

use pipette_httpapi::state::AppState;
use pipette_plan_types::{
    AuditAction, ClientId, ClientPermission, JobId, PlanId, SessionEndCause, UserPermission,
};
use pipette_web_testkit::*;

/// The `session_max_duration_secs` of every test.
const LIMIT: u64 = 7200;

/// A server that files sessions, an account in its own organization, and a
/// device of that organization that can host a session.
struct World {
    state: AppState,
    user: UserSigner,
    device: (SigningKey, ClientId),
    _dir: tempfile::TempDir,
}

async fn world(lease_secs: Option<u64>) -> anyhow::Result<World> {
    let dir = tempfile::tempdir()?;
    setup_benchmarks(dir.path())?;
    let base = test_config(dir.path());
    let config = pipette_core::config::Config {
        session_max_duration_secs: NonZeroU64::new(LIMIT),
        plan_lease_duration_secs: lease_secs
            .and_then(NonZeroU64::new)
            .unwrap_or(base.plan_lease_duration_secs),
        ..base
    };
    let state = make_state_from_config(config).await?;
    let user = registered_user(&state, &[UserPermission::OpenSessions]).await?;
    let device = host(&state, &user).await?;
    Ok(World {
        state,
        user,
        device,
        _dir: dir,
    })
}

/// A device in `user`'s organization that can host a session.
async fn host(state: &AppState, user: &UserSigner) -> anyhow::Result<(SigningKey, ClientId)> {
    let device = register_approve_and_grant(
        state,
        &[
            ClientPermission::HostSessions,
            ClientPermission::PerformWork,
        ],
    )
    .await?;
    own_client_by_org(state, &device.1, &org_of(state, &user.1).await?).await?;
    Ok(device)
}

/// A session of `user` on `device`, queued: its plan and its job.
async fn file(
    state: &AppState,
    user: &UserSigner,
    device: &ClientId,
    expires_at: Option<jiff::Timestamp>,
) -> anyhow::Result<(PlanId, JobId)> {
    // A `null` field reads as an absent one.
    let body = json!({"client_id": device, "expires_at": expires_at});
    let resp = signed_json(state, user, "POST", "/api/v1/sessions", &body).await?;
    anyhow::ensure!(resp.status() == StatusCode::CREATED, "{:?}", resp.status());
    let plan_id: PlanId = json_str(&body_json(resp).await?, "plan_id")?.parse()?;
    let manifest = state
        .plan_store
        .get_plan(&plan_id)
        .await?
        .context("the plan is stored")?;
    let [job_id] = manifest.job_ids.as_slice() else {
        anyhow::bail!("the plan holds one job: {:?}", manifest.job_ids);
    };
    run_qm(state).await?;
    Ok((plan_id, job_id.clone()))
}

async fn claim(
    state: &AppState,
    device: &(SigningKey, ClientId),
    job_id: &JobId,
) -> anyhow::Result<()> {
    let resp = authed_post(state, &device.0, &device.1, "/plans/claim", &json!({})).await?;
    anyhow::ensure!(resp.status() == StatusCode::OK, "{:?}", resp.status());
    anyhow::ensure!(body_json(resp).await?.get("job_id") == Some(&json!(job_id)));
    Ok(())
}

fn result(job_id: &JobId, session_end: Option<&str>) -> Value {
    json!({
        "job_id": job_id,
        "benchmark_id": "session",
        "benchmark_type": "session",
        "benchmark_params": {},
        "device_name": "lab-1",
        "device_form_factor": "desktop",
        "device_os_name": "Linux",
        "device_os_version": "24.04",
        "device_chip_model": "test-chip",
        "device_ram_bytes": 17_179_869_184_i64,
        "session_duration": 60,
        "session_end": session_end,
    })
}

fn failure(job_id: &JobId) -> Value {
    json!({
        "job_id": job_id,
        "message_type": "failure",
        "benchmark_id": "session",
        "retriable": false,
        "failure_reason": "the session container did not start",
    })
}

async fn submit(
    state: &AppState,
    device: &(SigningKey, ClientId),
    body: &Value,
) -> anyhow::Result<StatusCode> {
    Ok(
        authed_post(state, &device.0, &device.1, "/benchmarks", body)
            .await?
            .status(),
    )
}

async fn cancel(state: &AppState, user: &UserSigner, plan_id: &PlanId) -> anyhow::Result<()> {
    let uri = format!("/api/v1/sessions/{plan_id}/cancel");
    let status = signed_empty(state, user, "POST", &uri).await?.status();
    anyhow::ensure!(status == StatusCode::ACCEPTED, "{status:?}");
    Ok(())
}

async fn list(
    state: &AppState,
    reader: &UserSigner,
    query: &str,
) -> anyhow::Result<(StatusCode, Value)> {
    let resp = signed_empty(state, reader, "GET", &format!("/api/v1/sessions{query}")).await?;
    let status = resp.status();
    Ok((status, body_json(resp).await?))
}

#[derive(Debug, Clone, Copy)]
enum End {
    /// A result that names how the session ended, or names nothing.
    Result(Option<&'static str>),
    Failure,
    Cancel,
    CancelWhileWaiting,
    LostLease,
    Expiry,
}

/// Each way a session ends leaves one Ended entry with its cause. A second
/// maintenance run, and a resent result, leave no second entry.
#[rstest]
#[case::exited(End::Result(Some("exited")), SessionEndCause::Exited, true)]
#[case::hard_limit(End::Result(Some("hard_limit")), SessionEndCause::HardLimit, true)]
#[case::unnamed_result(End::Result(None), SessionEndCause::Exited, true)]
#[case::failure(End::Failure, SessionEndCause::Failed, true)]
#[case::cancel(End::Cancel, SessionEndCause::Cancelled, true)]
#[case::cancel_while_waiting(End::CancelWhileWaiting, SessionEndCause::Cancelled, false)]
#[case::lost_lease(End::LostLease, SessionEndCause::LeaseLost, true)]
#[case::expiry(End::Expiry, SessionEndCause::Expired, false)]
#[tokio::test]
async fn each_end_leaves_one_entry_with_its_cause(
    #[case] end: End,
    #[case] cause: SessionEndCause,
    #[case] started: bool,
) -> anyhow::Result<()> {
    let lease_secs = matches!(end, End::LostLease).then_some(1);
    let world = world(lease_secs).await?;
    let (state, device) = (&world.state, &world.device);
    let expires_at = matches!(end, End::Expiry)
        .then(|| jiff::Timestamp::now() + jiff::SignedDuration::from_secs(2));
    let (plan_id, job_id) = file(state, &world.user, &device.1, expires_at).await?;
    if started {
        claim(state, device, &job_id).await?;
    }
    match end {
        End::Result(session_end) => {
            let body = result(&job_id, session_end);
            assert_eq!(submit(state, device, &body).await?, StatusCode::ACCEPTED);
            assert_ne!(submit(state, device, &body).await?, StatusCode::ACCEPTED);
        }
        End::Failure => {
            let body = failure(&job_id);
            assert_eq!(submit(state, device, &body).await?, StatusCode::ACCEPTED);
        }
        End::Cancel | End::CancelWhileWaiting => cancel(state, &world.user, &plan_id).await?,
        End::LostLease | End::Expiry => tokio::time::sleep(Duration::from_secs(3)).await,
    }
    run_qm(state).await?;
    run_qm(state).await?;

    let expected: &[&str] = if started {
        &["session_requested", "session_started", "session_ended"]
    } else {
        &["session_requested", "session_ended"]
    };
    let log = state.audit_store.as_deref().context("an audit log")?;
    let events = log.session_events(std::slice::from_ref(&job_id)).await?;
    let kinds: Vec<_> = events.iter().map(|event| event.action.kind()).collect();
    assert_eq!(kinds, expected);
    let last = events.last().context("an Ended entry")?;
    let AuditAction::SessionEnded {
        cause: recorded,
        duration_secs,
        ..
    } = &last.action
    else {
        anyhow::bail!("the last event is not an Ended entry");
    };
    assert_eq!(*recorded, cause);
    assert_eq!(duration_secs.is_some(), started);
    let uri = format!("/api/v1/sessions/{plan_id}");
    let response = signed_empty(state, &world.user, "GET", &uri).await?;
    assert_eq!(response.status(), StatusCode::OK);
    let view = body_json(response).await?;
    assert_eq!(view["state"], "ended", "{view}");
    assert_eq!(view["end_cause"], json!(cause), "{view}");

    let reader = registered_user(state, &[UserPermission::ReadClients]).await?;
    let (status, page) = list(state, &reader, "").await?;
    assert_eq!(status, StatusCode::OK, "{page}");
    let row = page["items"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|row| row["plan_id"] == json!(plan_id.to_string()))
        .context("a history row for the session")?;
    assert_eq!(row["end_cause"], json!(cause), "{row}");
    assert_eq!(row["started_at"].is_string(), started, "{row}");
    assert_eq!(row["duration_secs"].is_u64(), started, "{row}");
    Ok(())
}

/// The history lists the sessions of the whole fleet to `read_clients`, the
/// newest request first, filtered by session user and by device.
#[tokio::test]
async fn the_history_lists_the_sessions_of_the_fleet() -> anyhow::Result<()> {
    let world = world(None).await?;
    let state = &world.state;
    let (first, first_job) = file(state, &world.user, &world.device.1, None).await?;
    claim(state, &world.device, &first_job).await?;
    let body = result(&first_job, Some("hard_limit"));
    assert_eq!(
        submit(state, &world.device, &body).await?,
        StatusCode::ACCEPTED
    );

    // Another organization's session on another device.
    let other = registered_user(state, &[UserPermission::OpenSessions]).await?;
    let other_device = host(state, &other).await?;
    let (second, _) = file(state, &other, &other_device.1, None).await?;

    let reader = registered_user(state, &[UserPermission::ReadClients]).await?;
    let (status, page) = list(state, &reader, "").await?;
    assert_eq!(status, StatusCode::OK, "{page}");
    crate::api_schema::assert_conforms("SessionHistoryRowPage", &page)?;
    let plans = |page: &Value| -> Vec<String> {
        page["items"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|row| row["plan_id"].as_str().map(str::to_owned))
            .collect()
    };
    assert_eq!(plans(&page), [second.to_string(), first.to_string()]);
    let ended_row = &page["items"][1];
    assert_eq!(ended_row["user_id"], json!(world.user.1));
    assert_eq!(ended_row["client_id"], json!(world.device.1));
    assert_eq!(ended_row["max_duration"], json!(LIMIT));
    assert_eq!(ended_row["end_cause"], "hard_limit");
    assert!(ended_row["started_at"].is_string(), "{ended_row}");
    assert!(ended_row["duration_secs"].is_u64(), "{ended_row}");
    let waiting_row = &page["items"][0];
    assert_eq!(waiting_row["started_at"], Value::Null);
    assert_eq!(waiting_row["end_cause"], Value::Null);

    let cases = [
        (format!("?user_id={}", other.1), vec![second.to_string()]),
        (
            format!("?client_id={}", world.device.1),
            vec![first.to_string()],
        ),
        (
            format!("?user_id={}&client_id={}", world.user.1, world.device.1),
            vec![first.to_string()],
        ),
        (
            format!("?user_id={}&client_id={}", other.1, world.device.1),
            vec![],
        ),
    ];
    for (query, expected) in cases {
        let (_, page) = list(state, &reader, &query).await?;
        assert_eq!(plans(&page), expected, "{query}");
    }

    let (_, page) = list(state, &reader, "?limit=1").await?;
    assert_eq!(plans(&page), [second.to_string()]);
    let cursor = page["next_cursor"].as_str().context("a next page")?;
    let (_, page) = list(state, &reader, &format!("?limit=1&cursor={cursor}")).await?;
    assert_eq!(plans(&page), [first.to_string()]);
    assert_eq!(page["next_cursor"], Value::Null);
    Ok(())
}

#[rstest]
#[case::no_read_clients("", StatusCode::FORBIDDEN, None)]
#[case::bad_user_id(
    "?user_id=not%20an%20id",
    StatusCode::BAD_REQUEST,
    Some(r#"user_id must be a valid user ID. Received "not an id"."#)
)]
#[case::bad_client_id(
    "?client_id=not%20an%20id",
    StatusCode::BAD_REQUEST,
    Some(r#"client_id must be a valid device ID. Received "not an id"."#)
)]
#[tokio::test]
async fn the_history_refuses(
    #[case] query: &str,
    #[case] status: StatusCode,
    #[case] message: Option<&str>,
) -> anyhow::Result<()> {
    let world = world(None).await?;
    let reader = if status == StatusCode::FORBIDDEN {
        world.user.clone()
    } else {
        registered_user(&world.state, &[UserPermission::ReadClients]).await?
    };
    let (answered, body) = list(&world.state, &reader, query).await?;
    assert_eq!(answered, status, "{body}");
    if let Some(message) = message {
        assert_eq!(json_str(&body, "error")?, message);
    }
    Ok(())
}
