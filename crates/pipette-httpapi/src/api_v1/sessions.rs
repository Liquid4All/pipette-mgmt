//! `/api/v1/sessions`: file, read and cancel an interactive session, a plan of
//! one session job on one device in the session campaign of an account, and
//! list the sessions of the fleet from their audit entries.

use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use jiff::{SignedDuration, Timestamp};

use pipette_core::audit::new_event;
use pipette_core::benchmark::SESSION_BENCHMARK_ID;
use pipette_core::campaign::Campaign;
use pipette_core::client::{Client, ClientStatus};
use pipette_core::plan::PlanManifest;
use pipette_pipeline::audit::NEEDS_DATABASE;
use pipette_pipeline::campaign_admin;
use pipette_pipeline::client_admin;
use pipette_pipeline::org;
use pipette_pipeline::plan_ingestion::CampaignMembership;
use pipette_pipeline::session_audit;
use pipette_plan_types::{
    AuditAction, AuditActor, AuditEventId, AuditOutcome, BenchmarkId, ClientId, ClientPermission,
    JobId, ListPage, OpenSessionRequest, OrgId, PlanId, PlanStatus, PublicKeyHex, SessionFiled,
    SessionHistoryRow, SessionJob, SessionListQuery, SessionReadyReport, SessionSpec, SessionState,
    SessionView, UserId, UserPermission,
};
use pipette_store::{SessionFilter, SessionQueueState};

use crate::api_v1::campaigns::run_to_completion;
use crate::api_v1::plans::reads::{readable, record_cancel};
use crate::api_v1::plans::stage_session_job;
use crate::audit::Audit;
use crate::auth::{ActiveUser, Caller, ClientRights, HumanUser, user_org};
use crate::error::AppError;
use crate::extract::{ApiJson, ApiPath, ApiQuery, Parsed};
use crate::list::{list_cursor, list_limit, page_filtered};
use crate::state::AppState;

/// How long a session waits for its device when the request names no
/// `expires_at`.
const DEFAULT_WAIT: SignedDuration = SignedDuration::from_hours(24);

const SSH_ED25519: &str = "ssh-ed25519";
const SSH_KEY_OFFSET: usize = 8 + SSH_ED25519.len();
#[expect(
    clippy::cast_possible_truncation,
    reason = "an Ed25519 public key is 32 bytes"
)]
const SSH_KEY_LENGTH: u32 = PublicKeyHex::BYTE_LEN as u32;

pub async fn open_session(
    State(state): State<AppState>,
    caller: HumanUser,
    audit: Audit,
    ApiJson(body): ApiJson<OpenSessionRequest>,
) -> Result<impl IntoResponse, AppError> {
    let HumanUser {
        user,
        key_id,
        rights,
    } = caller;
    let OpenSessionRequest {
        client_id,
        max_duration,
        expires_at,
        image,
        ssh_public_key,
    } = body;
    let user_id = &user.user_id;

    let Some(limit) = state.config.session_max_duration_secs else {
        tracing::warn!(%user_id, %client_id, "session refused: session filing is disabled");
        return Err(AppError::ServiceUnavailable(
            "session filing is disabled on this server: its config sets no \
             session_max_duration_secs"
                .into(),
        ));
    };
    let max_duration = max_duration.map_or(limit, |asked| asked.min(limit));
    let now = Timestamp::now();
    let expires_at = match expires_at {
        Some(at) if at <= now => {
            tracing::warn!(%user_id, %client_id, %at, "session refused: expires_at has passed");
            return Err(AppError::BadRequest(format!(
                "expires_at {at} has already passed"
            )));
        }
        Some(at) => at,
        None => now + DEFAULT_WAIT,
    };
    // The queue keeps whole seconds, so the answer names the deadline it keeps.
    let expires_at = Timestamp::from_second(expires_at.as_second())
        .map_err(|e| AppError::BadRequest(format!("expires_at is out of range: {e}")))?;

    let Some(org_id) = user_org(&state, user_id).await? else {
        tracing::warn!(%user_id, %client_id, "session refused: the account belongs to no organization");
        return Err(AppError::Forbidden(
            "your account belongs to no organization. The server files sessions in your \
             organization's session campaign"
                .into(),
        ));
    };
    let may_reach_any = rights.holds(UserPermission::OpenAnySessions);
    let client = session_host(&state, user_id, &org_id, may_reach_any, &client_id).await?;
    let authorized_keys = authorized_keys(&state, user_id, ssh_public_key.as_deref()).await?;

    let campaign =
        campaign_admin::session_campaign(state.campaign_store.as_ref(), user_id, &org_id).await?;
    require_open(&campaign)?;

    let authorized_key_count = authorized_keys.len();
    let job = SessionJob {
        clients: [client.client_id],
        merge_duplicates: false,
        expires_at,
        spec: SessionSpec {
            benchmark: BenchmarkId::try_new(SESSION_BENCHMARK_ID)
                .map_err(|e| AppError::internal(anyhow::Error::new(e)))?,
            max_duration,
            authorized_keys,
            image: image.clone(),
        },
    };

    let filer = user_id.clone();
    let filed_in = campaign.clone();
    let required_org = (!may_reach_any).then_some(org_id);
    let device = client_id.clone();
    let plan_id = run_to_completion(&audit, async move {
        let membership = CampaignMembership::of(&filed_in);
        let staged = stage_session_job(&state, &filer, membership, job).await?;
        let manifest = staged.manifest();
        let [job_id] = manifest.job_ids.as_slice() else {
            return Err(AppError::Internal(format!(
                "the staged session plan {} holds {} jobs, not one",
                manifest.plan_id,
                manifest.job_ids.len()
            )));
        };
        let requested = new_event(
            AuditActor::User {
                user_id: filer.clone(),
                key_id,
            },
            AuditAction::SessionRequested {
                plan_id: manifest.plan_id.clone(),
                job_id: job_id.clone(),
                user_id: filer,
                client_id: device,
                max_duration,
            },
            AuditOutcome::Succeeded,
        );
        campaign_admin::advance_session(
            state.campaign_store.as_ref(),
            state.plan_store.as_ref(),
            &filed_in,
            manifest,
            required_org.as_ref(),
            &requested,
        )
        .await
        .map_err(AppError::from)
        .inspect_err(|error| {
            if error.status() == StatusCode::CONFLICT {
                tracing::warn!(
                    campaign_id = %filed_in.campaign_id,
                    plan_id = %manifest.plan_id,
                    %error,
                    "session refused: the campaign could not advance"
                );
            }
        })?;
        Ok(staged.published().plan_id)
    })
    .await?;

    tracing::info!(
        %user_id,
        %client_id,
        %plan_id,
        campaign_id = %campaign.campaign_id,
        max_duration = max_duration.get(),
        %expires_at,
        "session filed"
    );
    Ok((
        StatusCode::CREATED,
        Json(SessionFiled {
            plan_id,
            campaign_id: campaign.campaign_id,
            client_id,
            max_duration,
            expires_at,
            image,
            authorized_key_count,
        }),
    ))
}

// GET /api/v1/sessions/{plan_id}
pub async fn get_session(
    State(state): State<AppState>,
    active: ActiveUser,
    ApiPath(Parsed(plan_id)): ApiPath<Parsed<PlanId>>,
) -> Result<Json<SessionView>, AppError> {
    let caller = active.caller();
    let session = session_plan(&state, &plan_id).await?;
    if !opened_by(caller, &session.manifest)
        && !readable(&state, caller, &[&session.manifest])
            .await?
            .first()
            .copied()
            .unwrap_or(false)
    {
        tracing::warn!(%plan_id, "session read refused: the session is outside the caller's reach");
        return Err(AppError::OutOfScope(SESSION_NOT_FOUND.into()));
    }

    let job = session_job(&state, &plan_id, &session.job_id).await?;
    let may_cancel = may_cancel_session(caller, &session.manifest)
        && campaign_admin::require_cancellable(&session.campaign, &plan_id).is_ok();
    let plan_status = session.manifest.status;
    let queue = match plan_status {
        PlanStatus::Creating => SessionQueueState::Waiting,
        PlanStatus::Cancelling | PlanStatus::Complete | PlanStatus::Cancelled => {
            SessionQueueState::Gone
        }
        PlanStatus::Active | PlanStatus::PendingClients => state
            .todo_store
            .session_queue_state(&session.job_id)
            .await
            .map_err(|e| AppError::internal(e.context("failed to read the session job")))?,
    };
    let max_duration = job.spec.max_duration;
    let (session_state, remaining_secs, ready) = match queue {
        SessionQueueState::Gone | SessionQueueState::Lapsed => (SessionState::Ended, None, None),
        SessionQueueState::Waiting => (SessionState::Waiting, None, None),
        SessionQueueState::Leased { leased_at, ready } => {
            let remaining = leased_at.map(|at| {
                // A lease start ahead of this clock counts as no time spent.
                let elapsed = u64::try_from(Timestamp::now().duration_since(at).as_secs());
                max_duration.get().saturating_sub(elapsed.unwrap_or(0))
            });
            let state = if ready.is_some() {
                SessionState::Ready
            } else {
                SessionState::Waiting
            };
            (state, remaining, ready)
        }
    };
    let end_cause = match state.audit_store.as_deref() {
        Some(log)
            if session_state == SessionState::Ended && plan_status != PlanStatus::Cancelling =>
        {
            log.session_updates(std::slice::from_ref(&session.job_id))
                .await
                .map_err(|e| AppError::internal(e.context("failed to read the session end cause")))?
                .into_iter()
                .find_map(|event| {
                    let AuditAction::SessionEnded {
                        plan_id: ended_plan,
                        cause,
                        ..
                    } = event.action
                    else {
                        return None;
                    };
                    (ended_plan == plan_id).then_some(cause)
                })
        }
        _ => None,
    };
    let [client_id] = job.clients;
    Ok(Json(SessionView {
        plan_id,
        plan_status,
        may_cancel,
        state: session_state,
        end_cause,
        client_id,
        max_duration,
        remaining_secs,
        ready,
    }))
}

// POST /api/v1/sessions/{plan_id}/cancel
pub async fn cancel_session(
    State(state): State<AppState>,
    active: ActiveUser,
    audit: Audit,
    ApiPath(Parsed(plan_id)): ApiPath<Parsed<PlanId>>,
) -> Result<Response, AppError> {
    let caller = active.caller();
    let session = session_plan(&state, &plan_id).await?;
    if !may_cancel_session(caller, &session.manifest) {
        tracing::warn!(%plan_id, "session cancel refused: the caller did not open the session");
        return Err(AppError::OutOfScope(SESSION_NOT_FOUND.into()));
    }
    campaign_admin::require_cancellable(&session.campaign, &plan_id)?;
    let (status, view) = record_cancel(&state, &caller.user.user_id, &session.manifest).await?;
    audit.changed(view.outcome == pipette_plan_types::CancelOutcome::Requested);
    Ok((status, Json(view)).into_response())
}

// GET /api/v1/sessions
/// List fleet sessions, newest request first. The caller needs `read_clients`,
/// which reaches every device.
pub async fn list_sessions(
    State(state): State<AppState>,
    _: ActiveUser,
    ApiQuery(query): ApiQuery<SessionListQuery>,
) -> Result<Json<ListPage<SessionHistoryRow>>, AppError> {
    let log = state
        .audit_store
        .as_deref()
        .ok_or_else(|| AppError::NotFound(NEEDS_DATABASE.into()))?;
    let filter = SessionFilter {
        user_id: query
            .user_id
            .map(|raw| {
                UserId::try_new(raw.as_str()).map_err(|_| {
                    AppError::BadRequest(format!(
                        "user_id must be a valid user ID. Received {raw:?}."
                    ))
                })
            })
            .transpose()?,
        client_id: query
            .client_id
            .map(|raw| {
                ClientId::try_new(raw.as_str()).map_err(|_| {
                    AppError::BadRequest(format!(
                        "client_id must be a valid device ID. Received {raw:?}."
                    ))
                })
            })
            .transpose()?,
    };
    let limit = list_limit(query.limit, &state.config)?;
    let before = list_cursor(query.cursor, AuditEventId::try_new)?;
    let filter = &filter;
    let page =
        page_filtered(
            limit,
            before,
            "sessions",
            |_| true,
            |before, limit| async move {
                session_audit::history(log, filter, before.as_ref(), limit).await
            },
        )
        .await?;
    Ok(Json(page))
}

const SESSION_NOT_FOUND: &str = "session not found";

/// A plan in a session campaign, and its one job.
struct SessionPlan {
    manifest: PlanManifest,
    campaign: Campaign,
    job_id: JobId,
}

/// Return `404` if the plan does not exist or does not contain a session.
async fn session_plan(state: &AppState, plan_id: &PlanId) -> Result<SessionPlan, AppError> {
    let not_found = || AppError::NotFound(SESSION_NOT_FOUND.into());
    let manifest = state
        .plan_store
        .get_plan(plan_id)
        .await
        .map_err(|e| AppError::internal(e.context("failed to read the plan manifest")))?
        .ok_or_else(not_found)?;
    let campaign_id = manifest.campaign_id.as_ref().ok_or_else(not_found)?;
    let campaign = state
        .campaign_store
        .get_campaign(campaign_id)
        .await
        .map_err(|e| AppError::internal(e.context("failed to read the plan's campaign")))?
        .filter(Campaign::is_session)
        .ok_or_else(not_found)?;
    let [job_id] = manifest.job_ids.as_slice() else {
        return Err(not_found());
    };
    Ok(SessionPlan {
        job_id: job_id.clone(),
        manifest,
        campaign,
    })
}

async fn session_job(
    state: &AppState,
    plan_id: &PlanId,
    job_id: &JobId,
) -> Result<SessionJob, AppError> {
    let source = state
        .plan_store
        .get_job_source(job_id)
        .await
        .map_err(|e| AppError::internal(e.context("failed to read the session job")))?
        .ok_or_else(|| {
            AppError::Internal(format!(
                "session job {job_id} of plan {plan_id} has no source"
            ))
        })?;
    serde_json::from_value(source).map_err(|e| {
        AppError::Internal(format!(
            "session job {job_id} of plan {plan_id} is not a session: {e}"
        ))
    })
}

/// Whether the caller opened this session and still holds `OpenSessions`.
fn opened_by(caller: Caller<'_>, manifest: &PlanManifest) -> bool {
    caller.rights.holds(UserPermission::OpenSessions)
        && manifest.submitted_by.as_ref() == Some(&caller.user.user_id)
}

fn may_cancel_session(caller: Caller<'_>, manifest: &PlanManifest) -> bool {
    opened_by(caller, manifest) || caller.rights.holds(UserPermission::CancelAnySessions)
}

/// The device `client_id`, if the caller may open a session on it and it can
/// host one. `may_reach_any` reaches a device outside `org_id`.
async fn session_host(
    state: &AppState,
    user_id: &UserId,
    org_id: &OrgId,
    may_reach_any: bool,
    client_id: &ClientId,
) -> Result<Client, AppError> {
    let client = client_admin::require(&*state.client_store, client_id)
        .await
        .inspect_err(|_| {
            tracing::warn!(%user_id, %client_id, "session refused: no such device");
        })?;
    let owning_org = org::owning_org(&*state.org_store, client_id)
        .await
        .map_err(|e| AppError::internal(e.context("failed to read the device's owner")))?;
    match host_reach_refusal(org_id, may_reach_any, owning_org.as_ref(), client.status) {
        Some(HostRefusal::OutsideOrg) => {
            tracing::warn!(%user_id, %client_id, "session refused: the device is outside the caller's organization");
            return Err(AppError::Forbidden(format!(
                "device {client_id} is outside your organization; a session on it needs \
                 open_any_sessions"
            )));
        }
        Some(HostRefusal::NotApproved) => {
            tracing::warn!(%user_id, %client_id, "session refused: the device is not approved");
            return Err(AppError::Conflict(format!(
                "device {client_id} is not approved, so it claims no session"
            )));
        }
        None => {}
    }
    let device_rights = ClientRights::load(state, client_id).await?;
    if let Some(missing) = missing_host_permission(|permission| device_rights.holds(permission)) {
        tracing::warn!(%user_id, %client_id, missing = %missing, "session refused: the device lacks a session permission");
        return Err(AppError::Conflict(format!(
            "device {client_id} cannot host a session: it lacks {missing}"
        )));
    }
    Ok(client)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HostRefusal {
    OutsideOrg,
    NotApproved,
}

/// Check the caller's reach and device approval before reading device permissions.
fn host_reach_refusal(
    caller_org: &OrgId,
    may_reach_any: bool,
    owning_org: Option<&OrgId>,
    status: ClientStatus,
) -> Option<HostRefusal> {
    if !may_reach_any && owning_org != Some(caller_org) {
        return Some(HostRefusal::OutsideOrg);
    }
    if status != ClientStatus::Approved {
        return Some(HostRefusal::NotApproved);
    }
    None
}

fn missing_host_permission(holds: impl Fn(ClientPermission) -> bool) -> Option<ClientPermission> {
    [
        ClientPermission::HostSessions,
        ClientPermission::PerformWork,
    ]
    .into_iter()
    .find(|permission| !holds(*permission))
}

/// Whether session filing is enabled and the caller and device pass the
/// authorization and host checks that control the request form.
pub(crate) async fn may_open_session(
    state: &AppState,
    caller: Caller<'_>,
    owning_org: Option<&OrgId>,
    status: ClientStatus,
    holds: impl Fn(ClientPermission) -> bool,
) -> Result<bool, AppError> {
    // `open_any_sessions` implies `open_sessions`, so one check covers both.
    if state.config.session_max_duration_secs.is_none()
        || !caller.rights.holds(UserPermission::OpenSessions)
    {
        return Ok(false);
    }
    let Some(caller_org) = user_org(state, &caller.user.user_id).await? else {
        return Ok(false);
    };
    let may_reach_any = caller.rights.holds(UserPermission::OpenAnySessions);
    if host_reach_refusal(&caller_org, may_reach_any, owning_org, status).is_some()
        || missing_host_permission(holds).is_some()
    {
        return Ok(false);
    }
    let campaign = state
        .campaign_store
        .find_session_campaign(&caller.user.user_id, &caller_org)
        .await
        .map_err(|e| AppError::internal(e.context("failed to read the session campaign")))?;
    Ok(campaign.is_none_or(|campaign| campaign.state.is_active()))
}

/// The OpenSSH lines that may log in to the session: each machine key of the
/// account, then `requested`. A key with an `expires_at` signs in one browser,
/// which keeps its private key, so SSH cannot use it.
async fn authorized_keys(
    state: &AppState,
    user_id: &UserId,
    requested: Option<&str>,
) -> Result<Vec<String>, AppError> {
    let requested = requested
        .map(|text| {
            parse_ed25519(text).ok_or_else(|| {
                tracing::warn!(%user_id, "session refused: the ssh_public_key is not an ssh-ed25519 key");
                AppError::BadRequest(
                    "ssh_public_key must be one ssh-ed25519 public key in OpenSSH form, \
                     `ssh-ed25519 <base64> [comment]`"
                        .into(),
                )
            })
        })
        .transpose()?;
    let keys = state
        .user_store
        .list_user_keys(user_id)
        .await
        .map_err(|e| AppError::Internal(format!("failed to list the user's keys: {e:#}")))?;
    let mut blobs: Vec<(Vec<u8>, String)> = keys
        .into_iter()
        .filter(|key| key.expires_at.is_none())
        .map(|key| {
            (
                ed25519_blob(&key.public_key.to_bytes()),
                key.key_id.to_string(),
            )
        })
        .collect();
    if let Some(blob) = requested
        && blobs.iter().all(|(held, _)| *held != blob)
    {
        blobs.push((blob, "requested".to_owned()));
    }
    if blobs.is_empty() {
        tracing::warn!(%user_id, "session refused: no SSH key can log in");
        return Err(AppError::BadRequest(
            "no SSH key can log in to the session: your account has no machine key, so \
             send an ssh_public_key"
                .into(),
        ));
    }
    Ok(blobs
        .into_iter()
        .map(|(blob, comment)| format!("{SSH_ED25519} {} {comment}", STANDARD.encode(blob)))
        .collect())
}

/// The OpenSSH wire form of the Ed25519 public key `key`.
fn ed25519_blob(key: &[u8]) -> Vec<u8> {
    let mut blob = Vec::with_capacity(SSH_KEY_OFFSET + PublicKeyHex::BYTE_LEN);
    blob.extend_from_slice(&[0, 0, 0, 11]);
    blob.extend_from_slice(SSH_ED25519.as_bytes());
    blob.extend_from_slice(&SSH_KEY_LENGTH.to_be_bytes());
    blob.extend_from_slice(key);
    blob
}

/// The wire form of the one `ssh-ed25519` key in `text`. Discards the comment.
fn parse_ed25519(text: &str) -> Option<Vec<u8>> {
    let text = text.trim_ascii();
    if text.contains(['\r', '\n']) {
        return None;
    }
    let mut words = text.split_ascii_whitespace();
    if words.next() != Some(SSH_ED25519) {
        return None;
    }
    let encoded = words.next()?;
    if Some(encoded.len()) != base64::encoded_len(SSH_KEY_OFFSET + PublicKeyHex::BYTE_LEN, true) {
        return None;
    }
    let blob = STANDARD.decode(encoded).ok()?;
    let key = blob
        .get(SSH_KEY_OFFSET..)
        .filter(|key| key.len() == PublicKeyHex::BYTE_LEN)?;
    (ed25519_blob(key) == blob).then_some(blob)
}

/// The longest DNS name.
const MAX_ADDRESS_LEN: usize = 253;
/// `report` with its host key reduced to `ssh-ed25519 <base64>`, or why the server
/// refuses it.
pub(crate) fn checked_ready_report(
    report: SessionReadyReport,
) -> Result<SessionReadyReport, &'static str> {
    if !valid_address(&report.address) {
        return Err("address must be a DNS name or an IP address");
    }
    if !valid_login(&report.login) {
        return Err(
            "login must be 1 to 32 characters: a lowercase letter or `_`, then lowercase \
             letters, digits, `_` or `-`",
        );
    }
    let blob = parse_ed25519(&report.host_key).ok_or(
        "host_key must be one OpenSSH Ed25519 public key line, `ssh-ed25519 <base64> [comment]`",
    )?;
    let host_key = format!("{SSH_ED25519} {}", STANDARD.encode(blob));
    Ok(SessionReadyReport { host_key, ..report })
}

fn valid_address(address: &str) -> bool {
    address.parse::<std::net::IpAddr>().is_ok()
        || (address.len() <= MAX_ADDRESS_LEN
            && address.split('.').all(|label| {
                (1..=63).contains(&label.len())
                    && !label.starts_with('-')
                    && !label.ends_with('-')
                    && label
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            }))
}

fn valid_login(login: &str) -> bool {
    let mut bytes = login.bytes();
    login.len() <= 32
        && bytes
            .next()
            .is_some_and(|b| b.is_ascii_lowercase() || b == b'_')
        && bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
}

fn require_open(campaign: &Campaign) -> Result<(), AppError> {
    campaign_admin::require_unlocked(campaign).inspect_err(|_| {
        tracing::warn!(campaign_id = %campaign.campaign_id, "session refused: the session campaign is locked");
    })?;
    if !campaign.state.is_active() {
        tracing::warn!(campaign_id = %campaign.campaign_id, "session refused: the session campaign is archived");
        return Err(
            campaign_admin::CampaignAdminError::Archived(campaign.campaign_id.clone()).into(),
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &str =
        "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIN/FMml96KDuI1caEtzsD5DZFUh8YIpNjnxAmJPuqnic";

    #[rstest::rstest]
    #[case::bare(KEY, Some(KEY))]
    #[case::commented(&format!("{KEY} me@laptop"), Some(KEY))]
    #[case::surrounding_whitespace(&format!(" {KEY}\r\n"), Some(KEY))]
    #[case::multiline(&format!("{KEY}\n{KEY}"), None)]
    #[case::options_first(
        "command=\"sh\" ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIN/FMml96KDuI1caEtzsD5DZFUh8YIpNjnxAmJPuqnic",
        None
    )]
    #[case::rsa("ssh-rsa AAAAB3NzaC1yc2EAAAADAQABAAABAQ", None)]
    #[case::type_mismatch("ssh-ed25519 AAAAB3NzaC1yc2EAAAADAQABAAABAQ", None)]
    #[case::short_key(
        "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIN/FMml96KDuI1caEtzsD5DZFUh8",
        None
    )]
    #[case::not_base64("ssh-ed25519 !!!", None)]
    #[case::no_key("ssh-ed25519", None)]
    fn parse_ed25519_takes_one_ed25519_key(
        #[case] text: &str,
        #[case] expected: Option<&str>,
    ) -> anyhow::Result<()> {
        let parsed =
            parse_ed25519(text).map(|blob| format!("{SSH_ED25519} {}", STANDARD.encode(blob)));
        anyhow::ensure!(parsed.as_deref() == expected, "{text}: {parsed:?}");
        Ok(())
    }

    fn report(address: &str, login: &str, host_key: &str) -> SessionReadyReport {
        SessionReadyReport {
            address: address.into(),
            port: std::num::NonZeroU16::MIN,
            login: login.into(),
            host_key: host_key.into(),
        }
    }

    const ECDSA: &str = "ecdsa-sha2-nistp256 AAAAE2VjZHNhLXNoYTItbmlzdHAyNTYAAAAIbmlzdHAyNTYAAABBBEmKSENjQEezOmxkZMy7opKgwFB9nkt5YRrYMjNuG5N87uRgg6CLrbo5wAdT/y6v0mKV0U2w0WZ2YB/++Tpockg=";

    #[rstest::rstest]
    #[case::tailscale_name("lab-1.tail1234.ts.net", "session", KEY, Some(KEY))]
    #[case::ipv4("100.64.0.7", "session", KEY, Some(KEY))]
    #[case::ipv6("fd7a:115c:a1e0::7", "session", KEY, Some(KEY))]
    #[case::host_key_comment("lab-1", "_svc-1", &format!("{KEY} root@lab-1"), Some(KEY))]
    #[case::ecdsa("lab-1", "session", ECDSA, None)]
    #[case::empty_address("", "session", KEY, None)]
    #[case::address_with_port("lab-1:22", "session", KEY, None)]
    #[case::address_label_dash("-lab", "session", KEY, None)]
    #[case::empty_login("lab-1", "", KEY, None)]
    #[case::uppercase_login("lab-1", "Session", KEY, None)]
    #[case::long_login("lab-1", &"a".repeat(33), KEY, None)]
    #[case::login_with_space("lab-1", "a b", KEY, None)]
    #[case::two_host_keys("lab-1", "session", &format!("{KEY}\n{KEY}"), None)]
    #[case::type_mismatch(
        "lab-1",
        "session",
        "ssh-rsa AAAAC3NzaC1lZDI1NTE5AAAAIN/FMml96KDuI1caEtzsD5DZFUh8YIpNjnxAmJPuqnic",
        None
    )]
    #[case::type_only("lab-1", "session", "AAAAC3NzaC1lZDI1NTE5", None)]
    #[case::no_key_after_type("lab-1", "session", "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5", None)]
    #[case::truncated_host_key("lab-1", "session", "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AA==", None)]
    #[case::not_base64("lab-1", "session", "ssh-ed25519 !!!", None)]
    fn a_ready_report_takes_an_address_a_login_and_one_host_key(
        #[case] address: &str,
        #[case] login: &str,
        #[case] host_key: &str,
        #[case] expected: Option<&str>,
    ) -> anyhow::Result<()> {
        let checked = checked_ready_report(report(address, login, host_key));
        let kept = checked.as_ref().ok().map(|report| report.host_key.as_str());
        anyhow::ensure!(
            kept == expected,
            "{address} {login} {host_key}: {checked:?}"
        );
        Ok(())
    }
}
