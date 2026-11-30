//! `/api/v1/sessions`: interactive sessions, each a plan of one session job on
//! one device.

use std::num::{NonZeroU16, NonZeroU64};

use jiff::Timestamp;
use serde::{Deserialize, Serialize};

use crate::{
    BenchmarkId, CampaignId, ClientId, NonEmptyTrimmedString, PlanId, PlanStatus, SessionExit,
    UserId,
};

/// `POST /api/v1/sessions` request body. The server rejects unknown request fields.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct OpenSessionRequest {
    /// The device of the session.
    #[serde(deserialize_with = "crate::parsed")]
    pub client_id: ClientId,
    /// The requested session duration in seconds. The server uses
    /// `session_max_duration_secs` if the request omits the duration or exceeds
    /// that limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_duration: Option<NonZeroU64>,
    /// How long the session waits for its device. The default is 24 hours
    /// after the request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schemars", schemars(with = "Option<String>", extend("format" = "date-time")))]
    pub expires_at: Option<Timestamp>,
    /// The container image of the session. The device uses its default image
    /// if the request omits the image.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<NonEmptyTrimmedString>,
    /// An `ssh-ed25519` public key in OpenSSH form, added to the machine keys
    /// of the account.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ssh_public_key: Option<String>,
}

/// The job body of a session. The queue reads `spec.max_duration` to rank the
/// job as a session and to apply its hard limit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionJob {
    /// The one device of the session.
    pub clients: [ClientId; 1],
    /// Always `false`, so two sessions never share one job.
    pub merge_duplicates: bool,
    /// How long the session waits for its device.
    pub expires_at: Timestamp,
    pub spec: SessionSpec,
}

impl SessionJob {
    /// The body as the JSON value that ingestion takes.
    pub fn to_body(&self) -> serde_json::Result<serde_json::Value> {
        serde_json::to_value(self)
    }
}

/// The `spec` of a session job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionSpec {
    /// The catalog entry of type `session`.
    pub benchmark: BenchmarkId,
    /// The hard limit of the session, in seconds.
    pub max_duration: NonZeroU64,
    /// The OpenSSH lines of the keys that may log in.
    pub authorized_keys: Vec<String>,
    /// The container image of the session. The device uses its default image
    /// if the job omits the image.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<NonEmptyTrimmedString>,
}

/// The `POST /api/v1/sessions` answer: the plan that holds the session, and the
/// values that apply to it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct SessionFiled {
    pub plan_id: PlanId,
    /// The session campaign of the account.
    pub campaign_id: CampaignId,
    pub client_id: ClientId,
    /// The hard limit of the session, in seconds.
    pub max_duration: NonZeroU64,
    #[cfg_attr(feature = "schemars", schemars(with = "String", extend("format" = "date-time")))]
    pub expires_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<NonEmptyTrimmedString>,
    /// How many SSH keys may log in.
    pub authorized_key_count: usize,
}

/// `PUT /plans/{job_id}/ready` request body: how the session user logs in to
/// the session. The server rejects unknown request fields.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SessionReadyReport {
    /// The Tailscale name or the IP address of the session host.
    pub address: String,
    /// The SSH port of the session.
    pub port: NonZeroU16,
    /// The name that the session user logs in as.
    pub login: String,
    /// The session's Ed25519 host key in OpenSSH form. The request may include
    /// a comment. The response contains only `ssh-ed25519 <base64>`.
    pub host_key: String,
}

/// The state of a session, from the view of the session user.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum SessionState {
    /// The device has not reported that the session accepts a login.
    Waiting,
    /// The session accepts a login. `ready` tells how.
    Ready,
    /// The session ended, or it will not start.
    Ended,
}

/// The `GET /api/v1/sessions/{plan_id}` answer: one session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct SessionView {
    pub plan_id: PlanId,
    /// The status of the plan that holds the session.
    pub plan_status: PlanStatus,
    /// The caller may request cancellation and the campaign allows it.
    pub may_cancel: bool,
    pub state: SessionState,
    /// The recorded cause, if the session has ended and the audit entry exists.
    pub end_cause: Option<SessionEndCause>,
    /// The device of the session.
    pub client_id: ClientId,
    /// The hard limit of the session, in seconds.
    pub max_duration: NonZeroU64,
    /// The seconds that remain before the hard limit. `null` before the device
    /// takes the session and after the session ends.
    pub remaining_secs: Option<u64>,
    /// The ready report of the device. `null` unless `state` is `ready`.
    pub ready: Option<SessionReadyReport>,
}

/// How a session ended, as its Ended audit entry records it.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    strum::AsRefStr,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum SessionEndCause {
    /// The session user ended the session from inside.
    Exited,
    /// The device ended the session at its hard limit.
    HardLimit,
    /// A cancel ended the session.
    Cancelled,
    /// The device lost its lease. A release, a profile change and an
    /// administrator's action on the device also end a session this way.
    LeaseLost,
    /// The session failed: the device reported a failure, or the server found
    /// that no device can take the session.
    Failed,
    /// No device took the session before its `expires_at`.
    Expired,
}

impl From<SessionExit> for SessionEndCause {
    fn from(exit: SessionExit) -> Self {
        match exit {
            SessionExit::Exited => Self::Exited,
            SessionExit::HardLimit => Self::HardLimit,
        }
    }
}

/// `GET /api/v1/sessions` query parameters. The route returns the newest
/// request first.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SessionListQuery {
    /// Rows per page. The server returns 50 by default, at most 200
    /// (`list_default_limit` and `list_max_limit`). It returns `400` if the
    /// limit is zero or exceeds `list_max_limit`.
    #[cfg_attr(feature = "schemars", schemars(range(min = 1)))]
    #[serde(
        default,
        deserialize_with = "crate::empty_as_none",
        skip_serializing_if = "Option::is_none"
    )]
    pub limit: Option<usize>,
    /// The `next_cursor` of the page before: sessions requested before it.
    #[serde(
        default,
        deserialize_with = "crate::empty_as_none",
        skip_serializing_if = "Option::is_none"
    )]
    pub cursor: Option<String>,
    /// Only the sessions of this session user.
    #[serde(
        default,
        deserialize_with = "crate::empty_as_none",
        skip_serializing_if = "Option::is_none"
    )]
    pub user_id: Option<String>,
    /// Only the sessions on this device.
    #[serde(
        default,
        deserialize_with = "crate::empty_as_none",
        skip_serializing_if = "Option::is_none"
    )]
    pub client_id: Option<String>,
}

/// One session in `GET /api/v1/sessions`, from its audit entries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct SessionHistoryRow {
    pub plan_id: PlanId,
    /// The session user.
    pub user_id: UserId,
    /// The device of the session.
    pub client_id: ClientId,
    /// The hard limit of the session, in seconds.
    pub max_duration: NonZeroU64,
    /// When the session user filed the session.
    #[cfg_attr(feature = "schemars", schemars(with = "String", extend("format" = "date-time")))]
    pub requested_at: Timestamp,
    /// When the device took the session. `null` before the start, and for a
    /// session that never started.
    #[cfg_attr(feature = "schemars", schemars(with = "Option<String>", extend("format" = "date-time")))]
    pub started_at: Option<Timestamp>,
    /// How the session ended. `null` while the session waits or runs.
    pub end_cause: Option<SessionEndCause>,
    /// The seconds from the start to the end. `null` until the session ends,
    /// and for a session that never started.
    pub duration_secs: Option<u64>,
}
