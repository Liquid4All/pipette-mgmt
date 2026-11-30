//! Session filing, refusal and ready report logs. Log capture needs a separate
//! test target.

#![expect(
    clippy::disallowed_macros,
    clippy::disallowed_methods,
    reason = "tests use json! to build requests a client sends"
)]

use std::num::NonZeroU64;

use anyhow::Context;
use axum::http::StatusCode;
use serde_json::json;

use pipette_plan_types::{CampaignState, ClientPermission, UserPermission};
use pipette_web_testkit::{
    auth_headers, authed_post, body_json, capture_logs_at_level, json_request, json_str,
    make_state_from_config, org_of, own_client_by_org, register_approve_and_grant, registered_user,
    run_qm, setup_benchmarks, signed_json, test_config,
};

#[test]
fn session_logs_name_the_filed_records_and_the_refusal() -> anyhow::Result<()> {
    let (result, logs) = capture_logs_at_level(tracing::Level::INFO, |runtime| {
        runtime.block_on(async {
            let dir = tempfile::tempdir()?;
            setup_benchmarks(dir.path())?;
            let state = make_state_from_config(pipette_core::config::Config {
                session_max_duration_secs: NonZeroU64::new(3600),
                ..test_config(dir.path())
            })
            .await?;
            let user = registered_user(&state, &[UserPermission::OpenSessions]).await?;
            let (_, client_id) = register_approve_and_grant(
                &state,
                &[
                    ClientPermission::HostSessions,
                    ClientPermission::PerformWork,
                ],
            )
            .await?;
            own_client_by_org(&state, &client_id, &org_of(&state, &user.1).await?).await?;
            let body = json!({"client_id": client_id});

            let filed = signed_json(&state, &user, "POST", "/api/v1/sessions", &body).await?;
            assert_eq!(filed.status(), StatusCode::CREATED);
            let filed = body_json(filed).await?;
            let plan_id = json_str(&filed, "plan_id")?.to_owned();
            let campaign_id = json_str(&filed, "campaign_id")?.parse()?;
            let campaign = state
                .campaign_store
                .get_campaign(&campaign_id)
                .await?
                .context("the session campaign was filed")?;
            let mut locked = campaign.clone();
            locked.state = CampaignState::Locked;
            anyhow::ensure!(
                state
                    .campaign_store
                    .replace_campaign(&campaign, &locked)
                    .await?
            );

            let refused = signed_json(&state, &user, "POST", "/api/v1/sessions", &body).await?;
            assert_eq!(refused.status(), StatusCode::CONFLICT);
            anyhow::Ok((client_id, plan_id, campaign_id))
        })
    })?;
    let (client_id, plan_id, campaign_id) = result?;
    let filed = logs
        .lines()
        .find(|line| line.contains("session filed"))
        .context("missing session filing log")?;
    assert!(filed.contains("INFO") && filed.contains(client_id.as_str()));
    assert!(filed.contains(&plan_id));
    let refused = logs
        .lines()
        .find(|line| line.contains("session refused: the session campaign is locked"))
        .context("missing locked campaign warning")?;
    assert!(refused.contains("WARN") && refused.contains(campaign_id.as_str()));
    Ok(())
}

#[test]
fn the_ready_report_logs_the_device_and_the_job_but_no_key() -> anyhow::Result<()> {
    const KEY_BASE64: &str = "AAAAC3NzaC1lZDI1NTE5AAAAIN/FMml96KDuI1caEtzsD5DZFUh8YIpNjnxAmJPuqnic";
    let (result, logs) = capture_logs_at_level(tracing::Level::INFO, |runtime| {
        runtime.block_on(async {
            let dir = tempfile::tempdir()?;
            setup_benchmarks(dir.path())?;
            let state = make_state_from_config(pipette_core::config::Config {
                session_max_duration_secs: NonZeroU64::new(3600),
                ..test_config(dir.path())
            })
            .await?;
            let user = registered_user(&state, &[UserPermission::OpenSessions]).await?;
            let (key, client_id) = register_approve_and_grant(
                &state,
                &[
                    ClientPermission::HostSessions,
                    ClientPermission::PerformWork,
                ],
            )
            .await?;
            own_client_by_org(&state, &client_id, &org_of(&state, &user.1).await?).await?;
            let filed = signed_json(
                &state,
                &user,
                "POST",
                "/api/v1/sessions",
                &json!({"client_id": client_id}),
            )
            .await?;
            assert_eq!(filed.status(), StatusCode::CREATED);
            run_qm(&state).await?;
            let claimed = authed_post(&state, &key, &client_id, "/plans/claim", &json!({})).await?;
            assert_eq!(claimed.status(), StatusCode::OK);
            let job_id = json_str(&body_json(claimed).await?, "job_id")?.to_owned();

            let uri = format!("/plans/{job_id}/ready");
            let headers = auth_headers(&key, &client_id, "PUT", &uri)?;
            let body = json!({
                "address": "lab-1.tail1234.ts.net",
                "port": 42022,
                "login": "session",
                "host_key": format!("ssh-ed25519 {KEY_BASE64}"),
            });
            let reported = json_request(&state, "PUT", &uri, &headers, &body).await?;
            assert_eq!(reported.status(), StatusCode::OK);
            anyhow::Ok((client_id, job_id))
        })
    })?;
    let (client_id, job_id) = result?;
    let stored = logs
        .lines()
        .find(|line| line.contains("session ready report stored"))
        .context("missing ready report log")?;
    assert!(stored.contains("INFO"), "{stored}");
    assert!(stored.contains(client_id.as_str()), "{stored}");
    assert!(stored.contains(&job_id), "{stored}");
    assert!(!logs.contains(KEY_BASE64), "a log line holds the host key");
    Ok(())
}
