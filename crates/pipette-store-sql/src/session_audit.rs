//! Session events written by the SQL transitions that they describe.

use std::num::NonZeroU64;

use jiff::Timestamp;
use serde::Deserialize;
use serde_json::Value;
use sqlx::{Postgres, Transaction};

use pipette_core::audit::{host_actor, new_event};
use pipette_plan_types::{
    AuditAction, AuditActor, AuditEvent, AuditOutcome, AuditTarget, ClientId, FailureSource, JobId,
    OrgId, PlanId, SessionEndCause, SessionExit, UserId,
};

use crate::audit::{append_in_transaction, read_row};

struct Requested {
    plan_id: PlanId,
    user_id: UserId,
    client_id: ClientId,
    max_duration: NonZeroU64,
}

async fn append(
    tx: &mut Transaction<'_, Postgres>,
    mut event: AuditEvent,
    job_id: &JobId,
    plan_id: &PlanId,
    user_id: &UserId,
    client_id: &ClientId,
) -> Result<(), sqlx::Error> {
    event.targets = [
        AuditTarget::Plan {
            plan_id: plan_id.clone(),
        },
        AuditTarget::Job {
            job_id: job_id.clone(),
        },
        AuditTarget::User {
            user_id: user_id.clone(),
        },
        AuditTarget::Client {
            client_id: client_id.clone(),
        },
    ]
    .into();
    let orgs = sqlx::query_scalar::<_, String>(
        "SELECT org_id FROM user_orgs WHERE user_id = $1
         UNION SELECT owner_id FROM client_owners WHERE client_id = $2 AND owner_type = 'org'
         UNION SELECT c.session_org_id FROM plans p JOIN campaigns c USING (campaign_id)
           WHERE p.plan_id = $3 AND c.session_org_id IS NOT NULL",
    )
    .bind(user_id.as_str())
    .bind(client_id.as_str())
    .bind(plan_id.as_str())
    .fetch_all(&mut **tx)
    .await?;
    for org in orgs {
        event
            .org_ids
            .insert(OrgId::try_new(org.as_str()).map_err(|e| sqlx::Error::Decode(Box::new(e)))?);
    }
    append_in_transaction(tx, &event).await
}

pub(crate) async fn append_requested(
    tx: &mut Transaction<'_, Postgres>,
    event: &AuditEvent,
) -> Result<(), sqlx::Error> {
    let AuditAction::SessionRequested {
        plan_id,
        job_id,
        user_id,
        client_id,
        ..
    } = &event.action
    else {
        return Err(sqlx::Error::Protocol(
            "expected a session request event".into(),
        ));
    };
    append(tx, event.clone(), job_id, plan_id, user_id, client_id).await
}

async fn lifecycle_event(
    tx: &mut Transaction<'_, Postgres>,
    job_id: &JobId,
    kind: &str,
) -> Result<Option<AuditAction>, sqlx::Error> {
    let row = sqlx::query_as(
        "SELECT event_id, body FROM audit_events WHERE session_job_id = $1 AND action_type = $2",
    )
    .bind(job_id.as_str())
    .bind(kind)
    .fetch_optional(&mut **tx)
    .await?;
    row.map(read_row)
        .transpose()
        .map(|event| event.map(|event| event.action))
        .map_err(|e| sqlx::Error::Decode(Box::new(e)))
}

async fn requested(
    tx: &mut Transaction<'_, Postgres>,
    job_id: &JobId,
) -> Result<Option<Requested>, sqlx::Error> {
    Ok(
        match lifecycle_event(tx, job_id, "session_requested").await? {
            Some(AuditAction::SessionRequested {
                plan_id,
                user_id,
                client_id,
                max_duration,
                ..
            }) => Some(Requested {
                plan_id,
                user_id,
                client_id,
                max_duration,
            }),
            _ => None,
        },
    )
}

pub(crate) async fn append_started(
    tx: &mut Transaction<'_, Postgres>,
    job_id: &JobId,
    client_id: &ClientId,
    leased_at: Timestamp,
) -> Result<(), sqlx::Error> {
    let Some(session) = requested(tx, job_id).await? else {
        return Ok(());
    };
    let event = new_event(
        AuditActor::Client {
            client_id: client_id.clone(),
        },
        AuditAction::SessionStarted {
            plan_id: session.plan_id.clone(),
            job_id: job_id.clone(),
            leased_at,
        },
        AuditOutcome::Succeeded,
    );
    append(
        tx,
        event,
        job_id,
        &session.plan_id,
        &session.user_id,
        &session.client_id,
    )
    .await
}

#[derive(Debug, Deserialize)]
pub(crate) struct SessionSubmission {
    pub(crate) submitted_at: Timestamp,
    client_id: ClientId,
    message_type: String,
    session_end: Option<SessionExit>,
    pub(crate) failure_source: Option<FailureSource>,
}

impl SessionSubmission {
    pub(crate) fn of(body: &Value) -> Result<Option<Self>, serde_json::Error> {
        if body.get("benchmark_type").and_then(Value::as_str) != Some("session") {
            return Ok(None);
        }
        Self::deserialize(body).map(Some)
    }

    pub(crate) async fn append_ended(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        job_id: &JobId,
        lease_expiry: Option<Timestamp>,
    ) -> Result<(), sqlx::Error> {
        let (actor, ending, ended_at) = if self.message_type == "success" {
            (
                AuditActor::Client {
                    client_id: self.client_id.clone(),
                },
                Ending::Result(self.session_end),
                self.submitted_at,
            )
        } else {
            let (actor, cause, at) = match self.failure_source {
                Some(FailureSource::LeaseLost) => (
                    host_actor(),
                    SessionEndCause::LeaseLost,
                    lease_expiry.unwrap_or(self.submitted_at),
                ),
                Some(FailureSource::Expired) => {
                    (host_actor(), SessionEndCause::Expired, self.submitted_at)
                }
                Some(FailureSource::Client) | None => (
                    AuditActor::Client {
                        client_id: self.client_id.clone(),
                    },
                    SessionEndCause::Failed,
                    self.submitted_at,
                ),
                _ => (host_actor(), SessionEndCause::Failed, self.submitted_at),
            };
            (actor, Ending::Cause(cause), at)
        };
        append_ended(tx, job_id, actor, ending, ended_at).await
    }
}

enum Ending {
    Cause(SessionEndCause),
    Result(Option<SessionExit>),
}

pub(crate) async fn append_cancelled(
    tx: &mut Transaction<'_, Postgres>,
    job_id: &JobId,
    ended_at: Timestamp,
) -> Result<(), sqlx::Error> {
    append_ended(
        tx,
        job_id,
        host_actor(),
        Ending::Cause(SessionEndCause::Cancelled),
        ended_at,
    )
    .await
}

async fn append_ended(
    tx: &mut Transaction<'_, Postgres>,
    job_id: &JobId,
    actor: AuditActor,
    ending: Ending,
    ended_at: Timestamp,
) -> Result<(), sqlx::Error> {
    let Some(session) = requested(tx, job_id).await? else {
        return Ok(());
    };
    if lifecycle_event(tx, job_id, "session_ended")
        .await?
        .is_some()
    {
        return Ok(());
    }
    let duration_secs = match lifecycle_event(tx, job_id, "session_started").await? {
        Some(AuditAction::SessionStarted { leased_at, .. }) => {
            Some(u64::try_from(ended_at.duration_since(leased_at).as_secs()).unwrap_or(0))
        }
        _ => None,
    };
    let cause = match ending {
        Ending::Cause(cause) => cause,
        Ending::Result(Some(exit)) => exit.into(),
        Ending::Result(None) => {
            let at_limit = duration_secs.is_some_and(|secs| secs >= session.max_duration.get());
            tracing::warn!(%job_id, at_limit, "session result omitted session_end");
            if at_limit {
                SessionEndCause::HardLimit
            } else {
                SessionEndCause::Exited
            }
        }
    };
    let event = new_event(
        actor,
        AuditAction::SessionEnded {
            plan_id: session.plan_id.clone(),
            job_id: job_id.clone(),
            cause,
            duration_secs,
        },
        AuditOutcome::Succeeded,
    );
    append(
        tx,
        event,
        job_id,
        &session.plan_id,
        &session.user_id,
        &session.client_id,
    )
    .await?;
    tracing::info!(plan_id = %session.plan_id, %job_id, client_id = %session.client_id, cause = cause.as_ref(), duration_secs, "session ended");
    Ok(())
}

pub(crate) async fn pending_submission(
    tx: &mut Transaction<'_, Postgres>,
    job_id: &JobId,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT EXISTS (
             SELECT 1 FROM submission_outcome_repairs WHERE job_id = $1 AND pending
         )",
    )
    .bind(job_id.as_str())
    .fetch_one(&mut **tx)
    .await
}

pub(crate) async fn lock_submission(
    tx: &mut Transaction<'_, Postgres>,
    job_id: &JobId,
    submission: &SessionSubmission,
) -> Result<Option<jiff_sqlx::Timestamp>, sqlx::Error> {
    // Sessions already in progress before the audit migration keep their
    // original submission path.
    if requested(tx, job_id).await?.is_none() {
        return Ok(None);
    }
    let client_result = matches!(
        submission.failure_source,
        None | Some(FailureSource::Client)
    );
    let lost = submission.failure_source == Some(FailureSource::LeaseLost);
    let locked: Option<(Option<jiff_sqlx::Timestamp>,)> = sqlx::query_as(
        "UPDATE queue_jobs SET revision = revision + 1
         WHERE job_id = $1 AND session_max_duration IS NOT NULL
           AND CASE
               WHEN $2 THEN leased_by = $3 AND NOT session_grant_pending
               WHEN $4 THEN leased_by IS NOT NULL AND NOT session_grant_pending
               ELSE leased_by IS NULL
           END
         RETURNING lease_expiry",
    )
    .bind(job_id.as_str())
    .bind(client_result)
    .bind(submission.client_id.as_str())
    .bind(lost)
    .fetch_optional(&mut **tx)
    .await?;
    let Some((lease_expiry,)) = locked else {
        return Err(sqlx::Error::Protocol(format!(
            "session {job_id} no longer has the expected queue entry"
        )));
    };
    if pending_submission(tx, job_id).await? {
        return Err(sqlx::Error::Protocol(format!(
            "session {job_id} already has a pending submission"
        )));
    }
    if lifecycle_event(tx, job_id, "session_ended")
        .await?
        .is_some()
    {
        return Err(sqlx::Error::Protocol(format!(
            "session {job_id} already ended"
        )));
    }
    Ok(lease_expiry)
}
