//! Read session history from its lifecycle audit entries.

use std::collections::HashMap;
use std::num::NonZeroUsize;

use pipette_plan_types::{AuditAction, AuditEventId, JobId, SessionHistoryRow};
use pipette_store::{AuditStore, Page, SessionFilter};

/// A page of the session history, the newest request first: each session
/// that `filter` keeps, with its start and its end.
pub async fn history(
    log: &dyn AuditStore,
    filter: &SessionFilter,
    before: Option<&AuditEventId>,
    limit: NonZeroUsize,
) -> anyhow::Result<Page<SessionHistoryRow, AuditEventId>> {
    let requests = log.list_session_requests(filter, before, limit).await?;
    let (job_ids, mut items): (Vec<JobId>, Vec<SessionHistoryRow>) = requests
        .items
        .into_iter()
        .filter_map(|event| {
            let AuditAction::SessionRequested {
                plan_id,
                job_id,
                user_id,
                client_id,
                max_duration,
            } = event.action
            else {
                return None;
            };
            Some((
                job_id,
                SessionHistoryRow {
                    plan_id,
                    user_id,
                    client_id,
                    max_duration,
                    requested_at: event.created_at,
                    started_at: None,
                    end_cause: None,
                    duration_secs: None,
                },
            ))
        })
        .unzip();
    let updates = log.session_updates(&job_ids).await?;
    let mut rows_by_job: HashMap<_, _> = job_ids.iter().zip(&mut items).collect();
    for update in updates {
        match update.action {
            AuditAction::SessionStarted {
                job_id, leased_at, ..
            } => {
                if let Some(row) = rows_by_job.get_mut(&job_id) {
                    row.started_at = Some(leased_at);
                }
            }
            AuditAction::SessionEnded {
                job_id,
                cause,
                duration_secs,
                ..
            } => {
                if let Some(row) = rows_by_job.get_mut(&job_id) {
                    row.end_cause = Some(cause);
                    row.duration_secs = duration_secs;
                }
            }
            AuditAction::SessionRequested { .. }
            | AuditAction::Http { .. }
            | AuditAction::Cli { .. }
            | AuditAction::CatalogRename { .. }
            | AuditAction::CatalogMerge { .. }
            | AuditAction::CatalogRemoveMember { .. }
            | AuditAction::CatalogSetFamily { .. }
            | AuditAction::CatalogSetFamilyLogo { .. }
            | AuditAction::CatalogMoveToGlobal { .. }
            | AuditAction::FirstClerkSignIn { .. }
            | AuditAction::GroupPolicy { .. } => {}
        }
    }
    Ok(Page {
        items,
        unreadable: requests.unreadable,
        resume_after: requests.resume_after,
    })
}
