//! `POST /api/v1/sessions`: who may file a session, on which device, with
//! which keys, and what the filed job holds.

use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use axum::http::StatusCode;
use base64::Engine;
use ed25519_dalek::SigningKey;
use rstest::rstest;
use serde_json::{Value, json};
use tokio::sync::Notify;

use pipette_core::campaign::Campaign;
use pipette_httpapi::state::AppState;
use pipette_plan_types::{
    CampaignState, ClientId, ClientPermission, ExpiresAt, JobId, PlanId, PlanStatus, UserId,
    UserKeyId, UserPermission,
};
use pipette_web_testkit::*;

/// The `session_max_duration_secs` of every test that turns filing on.
const LIMIT: u64 = 7200;

/// A key in OpenSSH form that no account holds.
const REQUEST_KEY: &str =
    "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIN/FMml96KDuI1caEtzsD5DZFUh8YIpNjnxAmJPuqnic me@laptop";

/// A server with session filing on (`limit` set) or off, an account in its own
/// organization, and a device of that organization that can host a session.
struct World {
    state: AppState,
    user: UserSigner,
    device: (SigningKey, ClientId),
    _dir: tempfile::TempDir,
}

async fn world(limit: Option<u64>, permissions: &[UserPermission]) -> anyhow::Result<World> {
    let dir = tempfile::tempdir()?;
    setup_benchmarks(dir.path())?;
    let config = pipette_core::config::Config {
        session_max_duration_secs: limit.and_then(NonZeroU64::new),
        ..test_config(dir.path())
    };
    let state = make_state_from_config(config).await?;
    let user = registered_user(&state, permissions).await?;
    let device = register_approve_and_grant(
        &state,
        &[
            ClientPermission::HostSessions,
            ClientPermission::PerformWork,
        ],
    )
    .await?;
    own_client_by_org(&state, &device.1, &org_of(&state, &user.1).await?).await?;
    Ok(World {
        state,
        user,
        device,
        _dir: dir,
    })
}

async fn open(
    world: &World,
    signer: &UserSigner,
    body: &Value,
) -> anyhow::Result<(StatusCode, Value)> {
    let resp = signed_json(&world.state, signer, "POST", "/api/v1/sessions", body).await?;
    let status = resp.status();
    Ok((status, body_json(resp).await?))
}

/// The OpenSSH line of a key the account registered.
fn machine_line(key: &SigningKey, key_id: &UserKeyId) -> String {
    let mut blob = vec![0, 0, 0, 11];
    blob.extend_from_slice(b"ssh-ed25519");
    blob.extend_from_slice(&[0, 0, 0, 32]);
    blob.extend_from_slice(key.verifying_key().as_bytes());
    format!(
        "ssh-ed25519 {} {key_id}",
        base64::engine::general_purpose::STANDARD.encode(blob)
    )
}

/// Register a browser key for `signer`'s account: one with an `expires_at`.
async fn add_browser_key(state: &AppState, signer: &UserSigner) -> anyhow::Result<UserSigner> {
    let key = signing_key()?;
    let expires_at = jiff::Timestamp::now() + jiff::SignedDuration::from_hours(24 * 7);
    let body = json!({
        "public_key": hex::encode(key.verifying_key().as_bytes()),
        "key_details": "browser",
        "expires_at": expires_at.to_string(),
    });
    let resp = signed_json(state, signer, "POST", "/api/v1/users/me/keys", &body).await?;
    anyhow::ensure!(resp.status() == StatusCode::CREATED, "{:?}", resp.status());
    let key_id: UserKeyId = json_str(&body_json(resp).await?, "key_id")?.parse()?;
    Ok((key, signer.1.clone(), key_id))
}

async fn session_campaign(state: &AppState, user_id: &UserId) -> anyhow::Result<Campaign> {
    Ok(pipette_pipeline::campaign_admin::session_campaign(
        state.campaign_store.as_ref(),
        user_id,
        &org_of(state, user_id).await?,
    )
    .await?)
}

/// The one job body of `plan_id`.
async fn job_of(state: &AppState, plan_id: &PlanId) -> anyhow::Result<(JobId, Value)> {
    let manifest = state
        .plan_store
        .get_plan(plan_id)
        .await?
        .context("the plan is stored")?;
    let [job_id] = manifest.job_ids.as_slice() else {
        anyhow::bail!("the plan holds one job: {:?}", manifest.job_ids);
    };
    let body = state
        .todo_store
        .get_avail_by_job(job_id)
        .await?
        .context("the job is queued")?;
    Ok((job_id.clone(), body))
}

/// The filed job names the device, the session entry, the limit that applies
/// and the machine keys with the request's key. A browser key is left out.
#[rstest]
#[case::no_duration(None, LIMIT)]
#[case::above_the_limit(Some(LIMIT * 2), LIMIT)]
#[case::below_the_limit(Some(60), 60)]
#[tokio::test]
async fn a_session_files_one_job_in_the_session_campaign(
    #[case] asked: Option<u64>,
    #[case] applies: u64,
) -> anyhow::Result<()> {
    let world = world(Some(LIMIT), &[UserPermission::OpenSessions]).await?;
    add_browser_key(&world.state, &world.user).await?;
    let client_id = world.device.1.to_string();
    let mut body =
        json!({"client_id": client_id, "ssh_public_key": REQUEST_KEY, "image": "ubuntu:24.04"});
    if let Some(asked) = asked {
        body["max_duration"] = json!(asked);
    }

    let before = jiff::Timestamp::now();
    let (status, filed) = open(&world, &world.user, &body).await?;
    assert_eq!(status, StatusCode::CREATED, "{filed}");
    assert_eq!(filed["max_duration"], json!(applies));
    assert_eq!(filed["client_id"], json!(client_id));
    assert_eq!(filed["authorized_key_count"], json!(2));

    let plan_id: PlanId = json_str(&filed, "plan_id")?.parse()?;
    let (job_id, mut job) = job_of(&world.state, &plan_id).await?;
    let object = job.as_object_mut().context("the job is an object")?;
    assert_eq!(object.remove("job_id"), Some(json!(job_id)));
    // The queue stores the deadline in basic format.
    let stored: jiff::Timestamp = object
        .remove("expires_at")
        .and_then(|at| at.as_str().and_then(|at| at.parse().ok()))
        .context("the job has a deadline")?;
    let expires_at: jiff::Timestamp = json_str(&filed, "expires_at")?.parse()?;
    assert_eq!(stored, expires_at);
    let request_line = REQUEST_KEY
        .rsplit_once(' ')
        .context("the key has a comment")?
        .0;
    assert_eq!(
        job,
        json!({
            "clients": [client_id],
            "merge_duplicates": false,
            "spec": {
                "benchmark": "session",
                "max_duration": applies,
                "authorized_keys": [
                    machine_line(&world.user.0, &world.user.2),
                    format!("{request_line} requested"),
                ],
                "image": "ubuntu:24.04",
            },
        })
    );
    let wait = expires_at.duration_since(before);
    assert!(
        wait > jiff::SignedDuration::from_hours(24) - jiff::SignedDuration::from_secs(1)
            && wait < jiff::SignedDuration::from_hours(25),
        "{wait:?}"
    );

    let campaign = session_campaign(&world.state, &world.user.1).await?;
    assert_eq!(filed["campaign_id"], json!(campaign.campaign_id));
    assert_eq!(campaign.current_plan_id, Some(plan_id));
    Ok(())
}

#[tokio::test]
async fn filing_a_session_does_not_need_the_private_catalog_or_tag_index() -> anyhow::Result<()> {
    let mut world = world(Some(LIMIT), &[UserPermission::OpenSessions]).await?;
    let dir = tempfile::tempdir()?;
    let stores = pipette_store_fs::build_local_fs_stores(
        &test_config(dir.path()),
        pipette_store_testkit::no_queue(),
    )?;
    std::fs::write(dir.path().join(pipette_store::ORG_BENCHMARKS_PREFIX), "")?;
    assert!(stores.catalog.list_org_benchmark_ids().await.is_err());
    world.state.catalog_store = stores.catalog;
    world.state.tag_store = Arc::new(pipette_store_testkit::TagStoreUnimplemented);
    let body = json!({"client_id": world.device.1});
    let (status, answer) = open(&world, &world.user, &body).await?;
    assert_eq!(status, StatusCode::CREATED, "{answer}");
    Ok(())
}

/// The device takes the session ahead of a benchmark job queued before it.
#[tokio::test]
async fn the_device_claims_the_session_ahead_of_its_benchmarks() -> anyhow::Result<()> {
    let world = world(Some(LIMIT), &[UserPermission::OpenSessions]).await?;
    let (key, client_id) = &world.device;
    let benchmark = seed_avail(
        world.state.todo_store.as_ref(),
        "job-0195c3e2-a4f3-7b8c-9d1e-2f3a4b5c6d7e",
        ExpiresAt::Never,
        &json!({"clients": [client_id], "spec": job_spec()}),
    )
    .await?;
    commit_job(&world.state, &benchmark).await?;

    let (status, filed) = open(&world, &world.user, &json!({"client_id": client_id})).await?;
    assert_eq!(status, StatusCode::CREATED, "{filed}");
    let plan_id: PlanId = json_str(&filed, "plan_id")?.parse()?;
    let (session, _) = job_of(&world.state, &plan_id).await?;
    run_qm(&world.state).await?;

    let resp = authed_post(&world.state, key, client_id, "/plans/claim", &json!({})).await?;
    assert_eq!(resp.status(), StatusCode::OK);
    let claimed = body_json(resp).await?;
    assert_eq!(claimed["job_id"], json!(session), "{claimed}");
    assert_eq!(claimed["benchmark_id"], json!("session"));
    Ok(())
}

#[rstest]
#[case::advances(true)]
#[case::overtaken(false)]
#[tokio::test]
async fn a_session_is_claimable_only_if_its_campaign_advanced(
    #[case] first_advances: bool,
) -> anyhow::Result<()> {
    let world = world(Some(LIMIT), &[UserPermission::OpenSessions]).await?;
    let (key, client_id) = &world.device;
    let body = json!({"client_id": client_id});
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mut gated = world.state.clone();
    gated.campaign_store = Arc::new(crate::campaigns::GatedPut {
        inner: world.state.campaign_store.clone(),
        entered: entered.clone(),
        release: release.clone(),
    });
    let mut filing = std::pin::pin!(signed_json(
        &gated,
        &world.user,
        "POST",
        "/api/v1/sessions",
        &body
    ));
    tokio::select! {
        entered = tokio::time::timeout(Duration::from_secs(10), entered.notified()) => {
            entered.context("the session never reached campaign publication")?;
        }
        response = &mut filing => {
            anyhow::bail!("filing finished before campaign publication: {:?}", response?.status());
        }
    }
    let plans = world
        .state
        .plan_store
        .list_plans(None, None, NonZeroUsize::MIN)
        .await?;
    let staged = plans.items.first().context("the session plan is staged")?;
    assert_eq!(staged.status, PlanStatus::Creating);
    assert_eq!(
        session_campaign(&world.state, &world.user.1)
            .await?
            .current_plan_id,
        None
    );
    run_qm(&world.state).await?;
    let response = authed_post(&world.state, key, client_id, "/plans/claim", &json!({})).await?;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);

    let winner = if first_advances {
        None
    } else {
        let (status, answer) = open(&world, &world.user, &body).await?;
        assert_eq!(status, StatusCode::CREATED, "{answer}");
        Some(json_str(&answer, "plan_id")?.parse::<PlanId>()?)
    };
    release.notify_one();
    let response = filing.await?;
    let status = response.status();
    let answer = body_json(response).await?;
    let winner = if let Some(winner) = winner {
        assert_eq!(status, StatusCode::CONFLICT, "{answer}");
        assert!(json_str(&answer, "error")?.contains("moved to another plan"));
        assert_ne!(winner, staged.plan_id);
        winner
    } else {
        assert_eq!(status, StatusCode::CREATED, "{answer}");
        assert_eq!(answer["plan_id"], json!(staged.plan_id));
        staged.plan_id.clone()
    };
    let (job_id, _) = job_of(&world.state, &winner).await?;
    run_qm(&world.state).await?;
    let claimed = authed_post(&world.state, key, client_id, "/plans/claim", &json!({})).await?;
    assert_eq!(claimed.status(), StatusCode::OK);
    assert_eq!(body_json(claimed).await?["job_id"], json!(job_id));
    Ok(())
}

#[tokio::test]
async fn a_clerk_account_needs_an_ssh_key_to_open_a_session() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    setup_benchmarks(dir.path())?;
    let clerk = ClerkInstance::new()?;
    let state = make_state_from_config(pipette_core::config::Config {
        clerk: Some(clerk.config(&[])?),
        session_max_duration_secs: NonZeroU64::new(LIMIT),
        ..test_config(dir.path())
    })
    .await?;
    let email = "session-operator@example.test";
    let user = create_user(&state, email).await?;
    let org = seed_org(&state, "operators").await?;
    set_user_org(&state, &user.user_id, Some(org.org_id.clone())).await?;
    grant_user(&state, &user.user_id, &[UserPermission::OpenSessions]).await?;
    let (_, client_id) = register_approve_and_grant(
        &state,
        &[
            ClientPermission::HostSessions,
            ClientPermission::PerformWork,
        ],
    )
    .await?;
    own_client_by_org(&state, &client_id, &org.org_id).await?;

    let browser = signing_key()?;
    let token = clerk.token(&clerk.claims(email))?;
    let registration = json_request(
        &state,
        "POST",
        "/api/v1/users/register/clerk",
        &[("Authorization", format!("Bearer {token}"))],
        &json!({
            "public_key": hex::encode(browser.verifying_key().as_bytes()),
            "key_details": "console browser",
        }),
    )
    .await?;
    assert_eq!(registration.status(), StatusCode::CREATED);
    let receipt = body_json(registration).await?;
    let key_id = json_str(&receipt, "key_id")?.parse()?;
    let signer = (browser, user.user_id, key_id);

    let refused = signed_json(
        &state,
        &signer,
        "POST",
        "/api/v1/sessions",
        &json!({"client_id": client_id}),
    )
    .await?;
    assert_eq!(refused.status(), StatusCode::BAD_REQUEST);
    let answer = body_json(refused).await?;
    assert!(json_str(&answer, "error")?.contains("no SSH key can log in"));

    let filed = signed_json(
        &state,
        &signer,
        "POST",
        "/api/v1/sessions",
        &json!({"client_id": client_id, "ssh_public_key": REQUEST_KEY}),
    )
    .await?;
    assert_eq!(filed.status(), StatusCode::CREATED);
    assert_eq!(body_json(filed).await?["authorized_key_count"], json!(1));
    Ok(())
}

/// `open_any_sessions` reaches a device that another organization owns.
#[tokio::test]
async fn open_any_sessions_reaches_every_device() -> anyhow::Result<()> {
    let world = world(Some(LIMIT), &[UserPermission::OpenAnySessions]).await?;
    let other = seed_org(&world.state, "other").await?;
    own_client_by_org(&world.state, &world.device.1, &other.org_id).await?;
    let (status, filed) = open(&world, &world.user, &json!({"client_id": world.device.1})).await?;
    assert_eq!(status, StatusCode::CREATED, "{filed}");
    Ok(())
}

#[rstest]
#[case::org_scoped(UserPermission::OpenSessions, StatusCode::NO_CONTENT)]
#[case::cross_org(UserPermission::OpenAnySessions, StatusCode::OK)]
#[tokio::test]
async fn a_device_claims_a_pending_session_under_its_current_owner(
    #[case] permission: UserPermission,
    #[case] expected: StatusCode,
) -> anyhow::Result<()> {
    let world = world(Some(LIMIT), &[permission]).await?;
    let (key, client_id) = &world.device;
    let (status, answer) = open(&world, &world.user, &json!({"client_id": client_id})).await?;
    assert_eq!(status, StatusCode::CREATED, "{answer}");
    let plan_id = json_str(&answer, "plan_id")?.parse()?;
    let (job_id, _) = job_of(&world.state, &plan_id).await?;
    run_qm(&world.state).await?;

    let other = seed_org(&world.state, "other").await?;
    own_client_by_org(&world.state, client_id, &other.org_id).await?;
    let claimed = authed_post(&world.state, key, client_id, "/plans/claim", &json!({})).await?;
    assert_eq!(claimed.status(), expected);
    if expected == StatusCode::OK {
        assert_eq!(body_json(claimed).await?["job_id"], json!(job_id));
    }
    Ok(())
}

/// What each refusal changes from a request that files a session.
#[derive(Debug, Clone, Copy)]
enum Refusal {
    Disabled,
    NoPermission,
    OtherOrg,
    NoOrg,
    NoDevice,
    PendingDevice,
    NoHostSessions,
    NoPerformWork,
    ZeroDuration,
    PastExpiry,
    RsaKey,
    NoUsableKey,
    LockedCampaign,
    ArchivedCampaign,
}

#[rstest]
#[case::disabled(
    Refusal::Disabled,
    StatusCode::SERVICE_UNAVAILABLE,
    "session filing is disabled"
)]
#[case::no_permission(Refusal::NoPermission, StatusCode::FORBIDDEN, "open_sessions")]
#[case::other_org(Refusal::OtherOrg, StatusCode::FORBIDDEN, "needs open_any_sessions")]
#[case::no_org(Refusal::NoOrg, StatusCode::FORBIDDEN, "belongs to no organization")]
#[case::no_device(Refusal::NoDevice, StatusCode::NOT_FOUND, "ev1_")]
#[case::pending_device(Refusal::PendingDevice, StatusCode::CONFLICT, "is not approved")]
#[case::no_host_sessions(Refusal::NoHostSessions, StatusCode::CONFLICT, "lacks host_sessions")]
#[case::no_perform_work(Refusal::NoPerformWork, StatusCode::CONFLICT, "lacks perform_work")]
#[case::zero_duration(Refusal::ZeroDuration, StatusCode::BAD_REQUEST, "max_duration")]
#[case::past_expiry(Refusal::PastExpiry, StatusCode::BAD_REQUEST, "has already passed")]
#[case::rsa_key(Refusal::RsaKey, StatusCode::BAD_REQUEST, "one ssh-ed25519 public key")]
#[case::no_usable_key(Refusal::NoUsableKey, StatusCode::BAD_REQUEST, "no SSH key can log in")]
#[case::locked_campaign(Refusal::LockedCampaign, StatusCode::CONFLICT, "locked")]
#[case::archived_campaign(Refusal::ArchivedCampaign, StatusCode::CONFLICT, "archived")]
#[tokio::test]
async fn a_refused_session_says_why(
    #[case] refusal: Refusal,
    #[case] status: StatusCode,
    #[case] reason: &str,
) -> anyhow::Result<()> {
    let limit = (!matches!(refusal, Refusal::Disabled)).then_some(LIMIT);
    let permissions: &[UserPermission] = if matches!(refusal, Refusal::NoPermission) {
        &[]
    } else if matches!(refusal, Refusal::LockedCampaign | Refusal::ArchivedCampaign) {
        &[UserPermission::OpenSessions, UserPermission::ReadClients]
    } else {
        &[UserPermission::OpenSessions]
    };
    let world = world(limit, permissions).await?;
    let state = &world.state;
    let mut signer = world.user.clone();
    let mut body = json!({"client_id": world.device.1});
    match refusal {
        Refusal::Disabled | Refusal::NoPermission => {}
        Refusal::OtherOrg => {
            let other = seed_org(state, "other").await?;
            own_client_by_org(state, &world.device.1, &other.org_id).await?;
        }
        Refusal::NoOrg => set_user_org(state, &signer.1, None).await?,
        Refusal::NoDevice => body["client_id"] = json!(register_pending(state).await?.1),
        Refusal::PendingDevice => {
            let (_, pending) = register_pending(state).await?;
            grant(
                state,
                &pending,
                &[
                    ClientPermission::HostSessions,
                    ClientPermission::PerformWork,
                ],
            )
            .await?;
            own_client_by_org(state, &pending, &org_of(state, &signer.1).await?).await?;
            body["client_id"] = json!(pending);
        }
        Refusal::NoHostSessions => {
            grant(state, &world.device.1, &[ClientPermission::PerformWork]).await?
        }
        Refusal::NoPerformWork => {
            grant(state, &world.device.1, &[ClientPermission::HostSessions]).await?
        }
        Refusal::ZeroDuration => body["max_duration"] = json!(0),
        Refusal::PastExpiry => body["expires_at"] = json!("2020-01-01T00:00:00Z"),
        Refusal::RsaKey => {
            body["ssh_public_key"] = json!("ssh-rsa AAAAB3NzaC1yc2EAAAADAQABAAABAQ me")
        }
        Refusal::NoUsableKey => {
            // The account keeps only a browser key, and signs with it.
            signer = add_browser_key(state, &world.user).await?;
            state
                .user_store
                .delete_user_key(&world.user.1, &world.user.2)
                .await?;
        }
        Refusal::LockedCampaign | Refusal::ArchivedCampaign => {
            let read = session_campaign(state, &signer.1).await?;
            let campaign = Campaign {
                state: if matches!(refusal, Refusal::LockedCampaign) {
                    CampaignState::Locked
                } else {
                    CampaignState::Archived
                },
                ..read.clone()
            };
            anyhow::ensure!(
                state
                    .campaign_store
                    .replace_campaign(&read, &campaign)
                    .await?
            );
            let uri = format!("/api/v1/clients/{}", world.device.1);
            let response = signed_empty(state, &signer, "GET", &uri).await?;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(body_json(response).await?["may_open_session"], false);
        }
    }
    if matches!(refusal, Refusal::NoDevice) {
        // A device id that no record holds: the pending device's, deleted.
        let client_id: ClientId = json_str(&body, "client_id")?.parse()?;
        state.client_store.delete_client(&client_id).await?;
    }

    // The fixture has at most one campaign and starts with no plans.
    let campaigns = state
        .campaign_store
        .list_campaigns(None, NonZeroUsize::MIN)
        .await?;
    let (answered, answer) = open(&world, &signer, &body).await?;
    assert_eq!(answered, status, "{answer}");
    let message = json_str(&answer, "error")?;
    assert!(message.contains(reason), "{message}");
    // A second row, if the request unexpectedly created one, must be visible.
    let after = state
        .campaign_store
        .list_campaigns(None, NonZeroUsize::new(2).context("two campaign rows")?)
        .await?;
    assert_eq!(after.items, campaigns.items);
    assert!(after.unreadable.is_empty());
    let plans = state
        .plan_store
        .list_plans(None, None, NonZeroUsize::MIN)
        .await?;
    assert!(plans.items.is_empty());
    assert!(plans.unreadable.is_empty());
    Ok(())
}

/// What each case changes from a reader who may open a session on the device.
#[derive(Debug, Clone, Copy)]
enum Offer {
    OwnOrg,
    OtherOrg,
    AnyDevice,
    PendingDevice,
    NoHostSessions,
    NoPerformWork,
    NoPermission,
    NoOrg,
    Disabled,
}

/// The device read reports the request form's eligibility flag.
#[rstest]
#[case::own_org(Offer::OwnOrg, true)]
#[case::other_org(Offer::OtherOrg, false)]
#[case::any_device(Offer::AnyDevice, true)]
#[case::pending_device(Offer::PendingDevice, false)]
#[case::no_host_sessions(Offer::NoHostSessions, false)]
#[case::no_perform_work(Offer::NoPerformWork, false)]
#[case::no_permission(Offer::NoPermission, false)]
#[case::no_org(Offer::NoOrg, false)]
#[case::disabled(Offer::Disabled, false)]
#[tokio::test]
async fn the_device_read_offers_a_session_when_the_route_would_file_one(
    #[case] offer: Offer,
    #[case] offered: bool,
) -> anyhow::Result<()> {
    let limit = (!matches!(offer, Offer::Disabled)).then_some(LIMIT);
    let session_permission = match offer {
        Offer::NoPermission => None,
        Offer::AnyDevice => Some(UserPermission::OpenAnySessions),
        Offer::OwnOrg
        | Offer::OtherOrg
        | Offer::PendingDevice
        | Offer::NoHostSessions
        | Offer::NoPerformWork
        | Offer::NoOrg
        | Offer::Disabled => Some(UserPermission::OpenSessions),
    };
    let permissions: Vec<UserPermission> = [Some(UserPermission::ReadClients), session_permission]
        .into_iter()
        .flatten()
        .collect();
    let world = world(limit, &permissions).await?;
    let state = &world.state;
    let mut client_id = world.device.1.clone();
    match offer {
        Offer::OwnOrg | Offer::NoPermission | Offer::Disabled => {}
        Offer::OtherOrg | Offer::AnyDevice => {
            let other = seed_org(state, "other").await?;
            own_client_by_org(state, &client_id, &other.org_id).await?;
        }
        Offer::PendingDevice => {
            let (_, pending) = register_pending(state).await?;
            grant(
                state,
                &pending,
                &[
                    ClientPermission::HostSessions,
                    ClientPermission::PerformWork,
                ],
            )
            .await?;
            own_client_by_org(state, &pending, &org_of(state, &world.user.1).await?).await?;
            client_id = pending;
        }
        Offer::NoHostSessions => grant(state, &client_id, &[ClientPermission::PerformWork]).await?,
        Offer::NoPerformWork => grant(state, &client_id, &[ClientPermission::HostSessions]).await?,
        Offer::NoOrg => set_user_org(state, &world.user.1, None).await?,
    }

    let uri = format!("/api/v1/clients/{client_id}");
    let resp = signed_empty(state, &world.user, "GET", &uri).await?;
    let status = resp.status();
    let record = body_json(resp).await?;
    assert_eq!(status, StatusCode::OK, "{record}");
    assert_eq!(record["may_open_session"], json!(offered), "{record}");
    crate::api_schema::assert_conforms("ClientDetail", &record)?;
    if matches!(offer, Offer::OwnOrg) {
        let org_id = org_of(state, &world.user.1).await?;
        assert!(
            state
                .campaign_store
                .find_session_campaign(&world.user.1, &org_id)
                .await?
                .is_none()
        );
    }
    Ok(())
}

/// A host key in OpenSSH form, with the comment a `.pub` file carries.
const HOST_KEY: &str =
    "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIN/FMml96KDuI1caEtzsD5DZFUh8YIpNjnxAmJPuqnic root@lab-1";

fn ready_body() -> Value {
    json!({
        "address": "lab-1.tail1234.ts.net",
        "port": 42022,
        "login": "session",
        "host_key": HOST_KEY,
    })
}

async fn report_ready(
    state: &AppState,
    device: &(SigningKey, ClientId),
    job_id: &JobId,
    body: &Value,
) -> anyhow::Result<StatusCode> {
    let uri = format!("/plans/{job_id}/ready");
    let headers = auth_headers(&device.0, &device.1, "PUT", &uri)?;
    Ok(json_request(state, "PUT", &uri, &headers, body)
        .await?
        .status())
}

async fn read_session(
    state: &AppState,
    signer: &UserSigner,
    plan_id: &PlanId,
) -> anyhow::Result<(StatusCode, Value)> {
    let uri = format!("/api/v1/sessions/{plan_id}");
    let resp = signed_empty(state, signer, "GET", &uri).await?;
    let status = resp.status();
    Ok((status, body_json(resp).await?))
}

async fn cancel(state: &AppState, signer: &UserSigner, uri: &str) -> anyhow::Result<StatusCode> {
    Ok(signed_empty(state, signer, "POST", uri).await?.status())
}

/// A session of `world.user`, queued for its device: its plan and its job.
async fn filed_session(world: &World) -> anyhow::Result<(PlanId, JobId)> {
    let (status, filed) = open(world, &world.user, &json!({"client_id": world.device.1})).await?;
    anyhow::ensure!(status == StatusCode::CREATED, "{filed}");
    crate::api_schema::assert_conforms("SessionFiled", &filed)?;
    let plan_id: PlanId = json_str(&filed, "plan_id")?.parse()?;
    let (job_id, _) = job_of(&world.state, &plan_id).await?;
    run_qm(&world.state).await?;
    Ok((plan_id, job_id))
}

async fn claim_session(world: &World, job_id: &JobId) -> anyhow::Result<()> {
    let (key, client_id) = &world.device;
    let resp = authed_post(&world.state, key, client_id, "/plans/claim", &json!({})).await?;
    anyhow::ensure!(resp.status() == StatusCode::OK, "{:?}", resp.status());
    anyhow::ensure!(body_json(resp).await?.get("job_id") == Some(&json!(job_id)));
    Ok(())
}

async fn colleague(world: &World, permissions: &[UserPermission]) -> anyhow::Result<UserSigner> {
    let signer = registered_user(&world.state, permissions).await?;
    let org = org_of(&world.state, &world.user.1).await?;
    set_user_org(&world.state, &signer.1, Some(org)).await?;
    Ok(signer)
}

#[tokio::test]
async fn a_session_reads_waiting_then_ready_then_ended() -> anyhow::Result<()> {
    let world = world(Some(LIMIT), &[UserPermission::OpenSessions]).await?;
    let (plan_id, job_id) = filed_session(&world).await?;

    let (status, view) = read_session(&world.state, &world.user, &plan_id).await?;
    assert_eq!(status, StatusCode::OK, "{view}");
    assert_eq!(view["state"], "waiting");
    assert_eq!(view["end_cause"], Value::Null);
    crate::api_schema::assert_conforms("SessionView", &view)?;
    assert_eq!(view["client_id"], json!(world.device.1));
    assert_eq!(view["max_duration"], json!(LIMIT));
    assert_eq!(view["remaining_secs"], Value::Null);
    assert_eq!(view["ready"], Value::Null);

    claim_session(&world, &job_id).await?;
    let (_, view) = read_session(&world.state, &world.user, &plan_id).await?;
    assert_eq!(
        view["state"], "waiting",
        "the device holds the session: {view}"
    );
    let remaining = view["remaining_secs"]
        .as_u64()
        .context("the hard limit runs from the lease")?;
    assert!((LIMIT - 60..=LIMIT).contains(&remaining), "{remaining}");

    let status = report_ready(&world.state, &world.device, &job_id, &ready_body()).await?;
    assert_eq!(status, StatusCode::OK);
    let (_, view) = read_session(&world.state, &world.user, &plan_id).await?;
    assert_eq!(view["state"], "ready", "{view}");
    crate::api_schema::assert_conforms("SessionView", &view)?;
    assert_eq!(
        view["ready"],
        json!({
            "address": "lab-1.tail1234.ts.net",
            "port": 42022,
            "login": "session",
            "host_key": HOST_KEY.trim_end_matches(" root@lab-1"),
        })
    );

    let uri = format!("/api/v1/sessions/{plan_id}/cancel");
    assert_eq!(
        cancel(&world.state, &world.user, &uri).await?,
        StatusCode::ACCEPTED
    );
    run_qm(&world.state).await?;
    let (_, view) = read_session(&world.state, &world.user, &plan_id).await?;
    assert_eq!(view["state"], "ended", "{view}");
    crate::api_schema::assert_conforms("SessionView", &view)?;
    assert_eq!(view["remaining_secs"], Value::Null);
    assert_eq!(view["ready"], Value::Null);
    assert!(
        matches!(
            view["plan_status"].as_str(),
            Some("cancelling" | "cancelled")
        ),
        "{view}"
    );
    Ok(())
}

/// Only the device that holds the delivered lease stores a report, and only a
/// valid one.
#[tokio::test]
async fn only_the_lease_holder_reports_ready() -> anyhow::Result<()> {
    let world = world(Some(LIMIT), &[UserPermission::OpenSessions]).await?;
    let (_, job_id) = filed_session(&world).await?;
    let other = register_approve_and_grant(
        &world.state,
        &[
            ClientPermission::HostSessions,
            ClientPermission::PerformWork,
        ],
    )
    .await?;
    let body = ready_body();

    let status = report_ready(&world.state, &world.device, &job_id, &body).await?;
    assert_eq!(status, StatusCode::NOT_FOUND, "before the claim");
    claim_session(&world, &job_id).await?;
    let status = report_ready(&world.state, &other, &job_id, &body).await?;
    assert_eq!(status, StatusCode::CONFLICT, "another device");
    let mut invalid_body = body.clone();
    invalid_body["login"] = json!("Not A Login");
    let status = report_ready(&world.state, &world.device, &job_id, &invalid_body).await?;
    assert_eq!(status, StatusCode::BAD_REQUEST, "an invalid login");
    let mut invalid_body = body.clone();
    invalid_body["host_key"] = json!("ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AA==");
    let status = report_ready(&world.state, &world.device, &job_id, &invalid_body).await?;
    assert_eq!(status, StatusCode::BAD_REQUEST, "a truncated host key");
    let status = report_ready(&world.state, &world.device, &job_id, &body).await?;
    assert_eq!(status, StatusCode::OK, "the holder");
    Ok(())
}

/// Who reads a session of `world.user`.
#[derive(Debug, Clone, Copy)]
enum Reader {
    Filer,
    PlanReaderInTheOrg,
    SessionUserInTheOrg,
    PlanReaderElsewhere,
    EveryPlan,
    EverySessionCanceller,
    EverySessionCancellerWithRead,
}

#[rstest]
#[case::filer(Reader::Filer, StatusCode::OK)]
#[case::plan_reader_in_the_org(Reader::PlanReaderInTheOrg, StatusCode::OK)]
#[case::any_plan_reader(Reader::EveryPlan, StatusCode::OK)]
#[case::another_session_user(Reader::SessionUserInTheOrg, StatusCode::NOT_FOUND)]
#[case::plan_reader_elsewhere(Reader::PlanReaderElsewhere, StatusCode::NOT_FOUND)]
#[case::cancel_any_sessions_alone(Reader::EverySessionCanceller, StatusCode::FORBIDDEN)]
#[case::cancel_any_sessions_with_read(Reader::EverySessionCancellerWithRead, StatusCode::OK)]
#[tokio::test]
async fn who_reads_a_session(
    #[case] reader: Reader,
    #[case] expected: StatusCode,
) -> anyhow::Result<()> {
    let world = world(Some(LIMIT), &[UserPermission::OpenSessions]).await?;
    let (plan_id, _) = filed_session(&world).await?;
    let signer = match reader {
        Reader::Filer => world.user.clone(),
        Reader::PlanReaderInTheOrg => colleague(&world, &[UserPermission::ReadPlans]).await?,
        Reader::SessionUserInTheOrg => colleague(&world, &[UserPermission::OpenSessions]).await?,
        Reader::PlanReaderElsewhere => {
            registered_user(&world.state, &[UserPermission::ReadPlans]).await?
        }
        Reader::EveryPlan => registered_user(&world.state, &[UserPermission::ReadAnyPlans]).await?,
        Reader::EverySessionCanceller => {
            registered_user(&world.state, &[UserPermission::CancelAnySessions]).await?
        }
        Reader::EverySessionCancellerWithRead => {
            registered_user(
                &world.state,
                &[
                    UserPermission::CancelAnySessions,
                    UserPermission::ReadAnyPlans,
                ],
            )
            .await?
        }
    };
    let (status, view) = read_session(&world.state, &signer, &plan_id).await?;
    assert_eq!(status, expected, "{view}");
    if status == StatusCode::OK {
        let may_cancel = matches!(
            reader,
            Reader::Filer | Reader::EverySessionCancellerWithRead
        );
        assert_eq!(view["may_cancel"], may_cancel, "{view}");
    }
    Ok(())
}

/// A plan that is not a session reads as no session, also for a reader of
/// every plan.
#[tokio::test]
async fn a_plan_that_is_not_a_session_is_not_found() -> anyhow::Result<()> {
    let world = world(Some(LIMIT), &[UserPermission::SubmitPlans]).await?;
    let reader = registered_user(
        &world.state,
        &[
            UserPermission::ReadAnyPlans,
            UserPermission::CancelAnySessions,
        ],
    )
    .await?;
    let plan_id = submit_plan_as(
        &world.state,
        &world.user.0,
        &world.user.1,
        &world.user.2,
        &world.device.1,
        "benchmark plan",
        1,
    )
    .await?;
    let (status, _) = read_session(&world.state, &reader, &plan_id).await?;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let uri = format!("/api/v1/sessions/{plan_id}/cancel");
    assert_eq!(
        cancel(&world.state, &reader, &uri).await?,
        StatusCode::NOT_FOUND
    );
    Ok(())
}

#[tokio::test]
async fn session_cancellation_does_not_need_a_job_source() -> anyhow::Result<()> {
    let world = world(Some(LIMIT), &[UserPermission::OpenSessions]).await?;
    let (plan_id, _) = filed_session(&world).await?;
    let mut manifest = world
        .state
        .plan_store
        .get_plan(&plan_id)
        .await?
        .context("filed session")?;
    manifest.status = PlanStatus::Creating;
    manifest.job_ids = vec![JobId::try_new("unstaged-session-job")?];
    world.state.plan_store.put_plan(&manifest).await?;

    let uri = format!("/api/v1/sessions/{plan_id}/cancel");
    assert_eq!(
        cancel(&world.state, &world.user, &uri).await?,
        StatusCode::ACCEPTED
    );
    assert!(world.state.plan_store.has_cancel_marker(&plan_id).await?);
    Ok(())
}

#[tokio::test]
async fn the_plan_jobs_page_does_not_offer_generic_session_cancellation() -> anyhow::Result<()> {
    let world = world(Some(LIMIT), &[UserPermission::OpenSessions]).await?;
    let (plan_id, _) = filed_session(&world).await?;
    let reader = registered_user(
        &world.state,
        &[UserPermission::ReadAnyPlans, UserPermission::CancelAnyPlans],
    )
    .await?;
    let uri = format!("/api/v1/plans/{plan_id}/jobs?results=true");
    let resp = signed_empty(&world.state, &reader, "GET", &uri).await?;
    assert_eq!(resp.status(), StatusCode::OK);
    let named = body_json(resp).await?;
    assert_eq!(named["may_cancel"], false, "{named}");
    assert!(named.get("cancel_permission").is_none(), "{named}");
    Ok(())
}

/// Who cancels a session of `world.user`, and through which route.
#[derive(Debug, Clone, Copy)]
enum Canceller {
    Filer,
    SessionUserInTheOrg,
    EverySession,
    PlanCancellerInTheOrg,
    AnyPlanCancellerThroughThePlanRoute,
}

#[rstest]
#[case::filer(Canceller::Filer, StatusCode::ACCEPTED)]
#[case::cancel_any_sessions(Canceller::EverySession, StatusCode::ACCEPTED)]
#[case::another_session_user(Canceller::SessionUserInTheOrg, StatusCode::NOT_FOUND)]
#[case::plan_canceller(Canceller::PlanCancellerInTheOrg, StatusCode::FORBIDDEN)]
#[case::the_plan_route(Canceller::AnyPlanCancellerThroughThePlanRoute, StatusCode::CONFLICT)]
#[tokio::test]
async fn who_cancels_a_session(
    #[case] canceller: Canceller,
    #[case] expected: StatusCode,
) -> anyhow::Result<()> {
    let world = world(Some(LIMIT), &[UserPermission::OpenSessions]).await?;
    let (plan_id, _) = filed_session(&world).await?;
    let session_route = format!("/api/v1/sessions/{plan_id}/cancel");
    let (signer, uri) = match canceller {
        Canceller::Filer => (world.user.clone(), session_route),
        Canceller::SessionUserInTheOrg => (
            colleague(&world, &[UserPermission::OpenSessions]).await?,
            session_route,
        ),
        Canceller::EverySession => (
            registered_user(&world.state, &[UserPermission::CancelAnySessions]).await?,
            session_route,
        ),
        Canceller::PlanCancellerInTheOrg => (
            colleague(&world, &[UserPermission::CancelPlans]).await?,
            session_route,
        ),
        Canceller::AnyPlanCancellerThroughThePlanRoute => (
            registered_user(&world.state, &[UserPermission::CancelAnyPlans]).await?,
            format!("/api/v1/plans/{plan_id}/cancel"),
        ),
    };
    assert_eq!(cancel(&world.state, &signer, &uri).await?, expected);
    let requested = world.state.plan_store.has_cancel_marker(&plan_id).await?;
    assert_eq!(requested, expected == StatusCode::ACCEPTED);
    Ok(())
}
