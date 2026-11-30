-- A session scoped by open_sessions can be delivered only while the device
-- belongs to the organization that filed it. Cross-organization sessions
-- and jobs filed before the restriction have no organization binding.
ALTER TABLE queue_jobs ADD COLUMN session_org_id text;
