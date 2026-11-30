//! An audit event: who changed what, when, and which organizations' logs list
//! it. Written once and never edited; only the retention prune removes one.

use std::collections::BTreeSet;

use jiff::Timestamp;

use pipette_plan_types::{AuditAction, AuditActor, AuditEvent, AuditEventId, AuditOutcome};

use crate::types::Mint;

/// How long an event is kept before `audit prune` removes it.
pub const RETENTION_DAYS: u32 = 730;

/// A new event with a fresh id, dated now. Its targets and organizations are
/// not yet known.
pub fn new_event(actor: AuditActor, action: AuditAction, outcome: AuditOutcome) -> AuditEvent {
    AuditEvent {
        event_id: AuditEventId::mint(),
        created_at: Timestamp::now(),
        actor,
        action,
        outcome,
        targets: BTreeSet::new(),
        org_ids: BTreeSet::new(),
        summary: None,
    }
}

/// The operator of this process and the host name. The operator is the `sudo`
/// caller, else the account that runs the process. The host name is
/// `$HOSTNAME` if set, else the node name from the kernel.
pub fn host_actor() -> AuditActor {
    let os_user = ["SUDO_USER", "USER", "LOGNAME"]
        .iter()
        .find_map(|name| std::env::var(name).ok().filter(|value| !value.is_empty()));
    let hostname = std::env::var("HOSTNAME")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .or_else(|| {
            rustix::system::uname()
                .nodename()
                .to_str()
                .ok()
                .map(str::to_owned)
        });
    let known = |value: Option<String>| {
        value
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| "unknown".to_owned())
    };
    AuditActor::Host {
        os_user: known(os_user),
        hostname: known(hostname),
    }
}

pub fn outcome_of_status(status: u16) -> AuditOutcome {
    match status {
        200..=399 => AuditOutcome::Succeeded,
        401 | 403 => AuditOutcome::Refused,
        _ => AuditOutcome::Failed,
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case(200, AuditOutcome::Succeeded)]
    #[case(204, AuditOutcome::Succeeded)]
    #[case(304, AuditOutcome::Succeeded)]
    #[case(401, AuditOutcome::Refused)]
    #[case(403, AuditOutcome::Refused)]
    #[case(400, AuditOutcome::Failed)]
    #[case(404, AuditOutcome::Failed)]
    #[case(500, AuditOutcome::Failed)]
    fn a_status_reads_as_an_outcome(#[case] status: u16, #[case] outcome: AuditOutcome) {
        assert_eq!(outcome_of_status(status), outcome);
    }

    /// Minted ids sort in the order the events were made, which paging relies on.
    #[test]
    fn events_sort_by_their_ids() {
        let actor = AuditActor::Unverified { claimed_id: None };
        let action = AuditAction::Cli {
            command: "audit prune".into(),
            args: vec![],
        };
        let first = new_event(actor.clone(), action.clone(), AuditOutcome::Succeeded);
        let second = new_event(actor, action, AuditOutcome::Succeeded);
        assert!(first.event_id < second.event_id);
    }
}
