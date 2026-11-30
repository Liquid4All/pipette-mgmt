-- A claim reserves a session before its HTTP checks run. A lease becomes
-- deliverable only when the handler clears this flag. Older leases count as
-- delivered because their handlers did not distinguish these steps.
ALTER TABLE queue_jobs ADD COLUMN session_grant_pending boolean NOT NULL DEFAULT false;
