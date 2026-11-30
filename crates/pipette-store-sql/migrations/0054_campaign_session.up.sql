-- A session campaign holds the sessions of one account in one organization.
-- `session_user_id` is the account, and `session_org_id` is the owner. Both
-- are NULL on regular campaigns. An older binary can replace `body` without
-- removing the session marker. The unique index permits one session campaign
-- per account and organization. Regular campaigns can share NULL keys.
ALTER TABLE campaigns
    ADD COLUMN session_user_id text,
    ADD COLUMN session_org_id text,
    ADD CONSTRAINT campaigns_session_both_or_neither
        CHECK ((session_user_id IS NULL) = (session_org_id IS NULL));

CREATE UNIQUE INDEX campaigns_session_account
    ON campaigns (session_user_id, session_org_id);
