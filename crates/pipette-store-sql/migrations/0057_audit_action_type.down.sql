DROP INDEX audit_events_session_requested;
DROP INDEX audit_events_session_job_action;
ALTER TABLE audit_events DROP COLUMN action_type, DROP COLUMN session_job_id;
ALTER TABLE submission_outcome_repairs DROP COLUMN session_lease_expiry;
