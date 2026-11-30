DROP TRIGGER queue_clear_session_ready ON queue_jobs;
DROP FUNCTION queue_clear_session_ready();
ALTER TABLE queue_jobs DROP COLUMN session_ready;
