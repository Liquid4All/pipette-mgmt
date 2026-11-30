-- The action type and job key that session history uses.
ALTER TABLE audit_events
    ADD COLUMN action_type text,
    ADD COLUMN session_job_id text;

-- A rollback drops the lookup columns and keeps the event bodies. Recover the
-- first event of each lifecycle kind per job before enforcing uniqueness.
WITH retained AS (
    SELECT event_id,
           CASE WHEN pg_input_is_valid(body, 'jsonb') THEN body::jsonb -> 'action' END AS action
    FROM audit_events
), lifecycle AS (
    SELECT DISTINCT ON (action ->> 'job_id', action ->> 'type')
           event_id, action ->> 'job_id' AS job_id, action ->> 'type' AS action_type
    FROM retained
    WHERE action ->> 'type' IN ('session_requested', 'session_started', 'session_ended')
      AND jsonb_typeof(action -> 'job_id') = 'string'
      AND action ->> 'job_id' <> ''
    ORDER BY action ->> 'job_id', action ->> 'type', event_id
)
UPDATE audit_events AS event
SET action_type = lifecycle.action_type, session_job_id = lifecycle.job_id
FROM lifecycle
WHERE event.event_id = lifecycle.event_id;

-- History pages by event ID among Requested entries.
CREATE INDEX audit_events_session_requested
    ON audit_events (event_id) WHERE action_type = 'session_requested';

-- Each job has at most one event of each lifecycle kind, including on retry.
CREATE UNIQUE INDEX audit_events_session_job_action
    ON audit_events (session_job_id, action_type) WHERE session_job_id IS NOT NULL;

-- Keep the lease deadline across an object-store write and SQL outcome repair.
-- The queue row may have been removed when the repair reads the submission.
ALTER TABLE submission_outcome_repairs ADD COLUMN session_lease_expiry timestamptz;
