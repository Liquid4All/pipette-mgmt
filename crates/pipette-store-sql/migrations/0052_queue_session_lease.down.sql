DROP TRIGGER queue_clear_lease_start ON queue_jobs;
DROP FUNCTION queue_clear_lease_start();
ALTER TABLE queue_jobs DROP COLUMN session_max_duration, DROP COLUMN leased_at;
DROP FUNCTION queue_session_max_duration(text);
DROP FUNCTION queue_session_json_fields(text, text[]);
