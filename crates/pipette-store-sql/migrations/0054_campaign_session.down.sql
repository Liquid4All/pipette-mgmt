-- Remove the session markers. The store reads all rows as regular campaigns.
DROP INDEX campaigns_session_account;
ALTER TABLE campaigns
    DROP CONSTRAINT campaigns_session_both_or_neither,
    DROP COLUMN session_org_id,
    DROP COLUMN session_user_id;
