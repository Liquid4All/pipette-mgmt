-- The ready report of a delivered session: the address, the port, the login
-- name and the SSH host key that the device reports. It belongs to one lease,
-- so it is NULL for every other job and before the report.
ALTER TABLE queue_jobs ADD COLUMN session_ready jsonb;

-- A change of the holder or of the lease start ends the reported lease. Older
-- writers change the holder without knowing this column.
CREATE FUNCTION queue_clear_session_ready() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    NEW.session_ready := NULL;
    RETURN NEW;
END;
$$;

CREATE TRIGGER queue_clear_session_ready
    BEFORE UPDATE OF leased_by, leased_at ON queue_jobs
    FOR EACH ROW
    WHEN (NEW.session_ready IS NOT NULL
        AND (NEW.leased_by IS DISTINCT FROM OLD.leased_by
            OR NEW.leased_at IS DISTINCT FROM OLD.leased_at))
    EXECUTE FUNCTION queue_clear_session_ready();
