//! [`CampaignStore`] on SQL: one row per campaign, the object stores' JSON body
//! minus `labels`, `state` and `session_of`, which are columns. A session
//! campaign also keeps its owner's organization in `session_org_id`, for the
//! index that holds one session campaign for each account and organization.
//! No other typed column: one would round `created_at` to microseconds or drop
//! a field this build does not know.

use std::num::NonZeroUsize;

use anyhow::Context;
use async_trait::async_trait;

use pipette_core::campaign::Campaign;
use pipette_core::plan::PlanManifest;
use pipette_plan_types::{
    AuditAction, AuditEvent, CampaignId, CampaignState, Labels, OrgId, PlanStatus, UserId,
};
use pipette_store::{CampaignPage, CampaignStore};

use crate::db::SqlDatabase;
use crate::listing::{self, Keyspace, Rows};
use crate::retry::retry;

const CAMPAIGNS: Keyspace = Keyspace {
    table: "campaigns",
    id_column: "campaign_id",
    report_prefix: "campaigns/",
};

enum SessionPublication {
    Overtaken,
    JobUnavailable,
    PlanUnavailable,
    Published,
}

/// A put is a whole-row upsert, last writer wins; a replace updates the row only
/// while it still holds what the caller read.
#[derive(Clone)]
pub(crate) struct SqlCampaignStore {
    db: SqlDatabase,
}

impl SqlCampaignStore {
    pub(crate) fn new(db: SqlDatabase) -> Self {
        Self { db }
    }

    async fn replace_snapshot(
        &self,
        read: &Campaign,
    ) -> anyhow::Result<Option<CampaignReplaceRow>> {
        let id = read.campaign_id.as_str();
        let row: Option<CampaignReplaceRow> = self
            .db
            .fetch_optional("replace_campaign_read", || {
                sqlx::query_as(
                    "SELECT body, labels::text, state, session_user_id, session_org_id
                     FROM campaigns WHERE campaign_id = $1",
                )
                .bind(id)
            })
            .await?;
        let Some((body, labels, state, stored_user, stored_org)) = row else {
            return Ok(None);
        };
        let row = (body, labels, state, stored_user);
        if read_campaign(&row).with_context(|| CAMPAIGNS.report_key(id))? != *read {
            return Ok(None);
        }
        let (body, labels, state, stored_user) = row;
        Ok(Some((body, labels, state, stored_user, stored_org)))
    }
}

#[async_trait]
impl CampaignStore for SqlCampaignStore {
    async fn get_campaign(&self, campaign_id: &CampaignId) -> anyhow::Result<Option<Campaign>> {
        let id = campaign_id.as_str();
        let row: Option<CampaignRow> = self
            .db
            .fetch_optional("get_campaign", || {
                sqlx::query_as(
                    "SELECT body, labels::text, state, session_user_id
                     FROM campaigns WHERE campaign_id = $1",
                )
                .bind(id)
            })
            .await?;
        row.map(|row| read_campaign(&row).with_context(|| CAMPAIGNS.report_key(id)))
            .transpose()
    }

    async fn put_campaign(&self, campaign: &Campaign) -> anyhow::Result<()> {
        let (body, labels, state) = campaign_row(campaign)?;
        let (session_user_id, session_org_id) = session_columns(campaign);
        self.db
            .execute("put_campaign", || {
                sqlx::query(
                    "INSERT INTO campaigns
                         (campaign_id, body, labels, state, session_user_id, session_org_id)
                     VALUES ($1, $2, $3::jsonb, $4, $5, $6)
                     ON CONFLICT (campaign_id) DO UPDATE
                     SET body = EXCLUDED.body, labels = EXCLUDED.labels, state = EXCLUDED.state,
                         session_user_id = EXCLUDED.session_user_id,
                         session_org_id = EXCLUDED.session_org_id",
                )
                .bind(campaign.campaign_id.as_str())
                .bind(body.as_str())
                .bind(labels.as_str())
                .bind(state)
                .bind(session_user_id)
                .bind(session_org_id)
            })
            .await?;
        Ok(())
    }

    /// The unique index permits one insert per account and organization.
    /// Concurrent callers then read the same row.
    async fn session_campaign(&self, candidate: &Campaign) -> anyhow::Result<Campaign> {
        let Some(user_id) = &candidate.session_of else {
            anyhow::bail!(
                "campaign {} is not a session campaign",
                candidate.campaign_id
            );
        };
        let org_id = candidate.owner.org_id();
        let (body, labels, state) = campaign_row(candidate)?;
        self.db
            .execute("insert_session_campaign", || {
                sqlx::query(
                    "INSERT INTO campaigns
                         (campaign_id, body, labels, state, session_user_id, session_org_id)
                     VALUES ($1, $2, $3::jsonb, $4, $5, $6)
                     ON CONFLICT DO NOTHING",
                )
                .bind(candidate.campaign_id.as_str())
                .bind(body.as_str())
                .bind(labels.as_str())
                .bind(state)
                .bind(user_id.as_str())
                .bind(org_id.as_str())
            })
            .await?;
        self.find_session_campaign(user_id, org_id)
            .await?
            .with_context(|| {
                format!("the session campaign of {user_id} in {org_id} is gone after its insert")
            })
    }

    async fn find_session_campaign(
        &self,
        user_id: &UserId,
        org_id: &OrgId,
    ) -> anyhow::Result<Option<Campaign>> {
        let row: Option<(String, String, String, String, Option<String>)> = self
            .db
            .fetch_optional("get_session_campaign", || {
                sqlx::query_as(
                    "SELECT campaign_id, body, labels::text, state, session_user_id
                     FROM campaigns WHERE session_user_id = $1 AND session_org_id = $2",
                )
                .bind(user_id.as_str())
                .bind(org_id.as_str())
            })
            .await?;
        row.map(|(id, body, labels, state, session)| {
            read_campaign(&(body, labels, state, session))
                .with_context(|| CAMPAIGNS.report_key(&id))
        })
        .transpose()
    }

    async fn replace_campaign(&self, read: &Campaign, updated: &Campaign) -> anyhow::Result<bool> {
        let Some(stored) = self.replace_snapshot(read).await? else {
            return Ok(false);
        };
        let changes = campaign_row(updated)?;
        let written = self
            .db
            .execute("replace_campaign", || {
                replace_query(&read.campaign_id, updated, &changes, &stored)
            })
            .await?;
        Ok(written == 1)
    }

    async fn publish_session(
        &self,
        read: &Campaign,
        updated: &Campaign,
        plan: &PlanManifest,
        required_org: Option<&OrgId>,
        requested: &AuditEvent,
    ) -> anyhow::Result<bool> {
        anyhow::ensure!(
            read.is_session()
                && read.state.is_active()
                && updated.current_plan_id.as_ref() == Some(&plan.plan_id)
                && plan.campaign_id.as_ref() == Some(&read.campaign_id)
                && matches!(plan.status, PlanStatus::Active | PlanStatus::PendingClients),
            "campaign {} and plan {} cannot be published as a session",
            read.campaign_id,
            plan.plan_id,
        );
        let Some(stored) = self.replace_snapshot(read).await? else {
            return Ok(false);
        };
        let [job_id] = plan.job_ids.as_slice() else {
            anyhow::bail!("session plan {} must contain one job", plan.plan_id);
        };
        anyhow::ensure!(
            matches!(&requested.action, AuditAction::SessionRequested {
                plan_id, job_id: requested_job, ..
            } if plan_id == &plan.plan_id && requested_job == job_id),
            "the session request event does not identify plan {} and job {job_id}",
            plan.plan_id,
        );
        let changes = campaign_row(updated)?;
        let final_plan = crate::plans::split(plan)?;
        let (stored, changes, final_plan) = (&stored, &changes, &final_plan);
        let written = retry("publish_session", || {
            Box::pin(async move {
                let mut tx = self.db.begin().await?;
                let replaced = replace_query(&read.campaign_id, updated, changes, stored)
                    .execute(&mut *tx)
                    .await?;
                if replaced.rows_affected() == 0 {
                    tx.rollback().await?;
                    return Ok(SessionPublication::Overtaken);
                }
                let scoped = sqlx::query(
                    "UPDATE queue_jobs SET session_org_id = $2
                     WHERE job_id = $1 AND leased_by IS NULL",
                )
                .bind(job_id.as_str())
                .bind(required_org.map(OrgId::as_str))
                .execute(&mut *tx)
                .await?;
                if scoped.rows_affected() != 1 {
                    tx.rollback().await?;
                    return Ok(SessionPublication::JobUnavailable);
                }
                // Staging already wrote the plan's job spans. Publication changes
                // only its status and warnings while it is still creating.
                let finalized = sqlx::query(
                    "UPDATE plans SET status = $3, body = $4
                     WHERE plan_id = $1 AND campaign_id = $2 AND status = 'creating'",
                )
                .bind(plan.plan_id.as_str())
                .bind(read.campaign_id.as_str())
                .bind(final_plan.status.as_str())
                .bind(final_plan.body.as_str())
                .execute(&mut *tx)
                .await?;
                if finalized.rows_affected() != 1 {
                    tx.rollback().await?;
                    return Ok(SessionPublication::PlanUnavailable);
                }
                crate::session_audit::append_requested(&mut tx, requested).await?;
                tx.commit().await?;
                Ok(SessionPublication::Published)
            })
        })
        .await?;
        match written {
            SessionPublication::Overtaken => Ok(false),
            SessionPublication::JobUnavailable => {
                anyhow::bail!("staged session job {job_id} is no longer available")
            }
            SessionPublication::PlanUnavailable => {
                anyhow::bail!("session plan {} is no longer creating", plan.plan_id)
            }
            SessionPublication::Published => Ok(true),
        }
    }

    async fn list_campaigns(
        &self,
        after: Option<&CampaignId>,
        limit: NonZeroUsize,
    ) -> anyhow::Result<CampaignPage> {
        // No filter: ownership is a caller's scope, not a store-side selection.
        listing::page_rows(
            self,
            CAMPAIGNS,
            after,
            limit,
            CampaignId::try_new,
            |_, row: CampaignRow| read_campaign(&row),
            |_| true,
        )
        .await
    }

    async fn delete_campaign(&self, campaign_id: &CampaignId) -> anyhow::Result<()> {
        // No row is success: a delete is idempotent.
        self.db
            .execute("delete_campaign", || {
                sqlx::query("DELETE FROM campaigns WHERE campaign_id = $1")
                    .bind(campaign_id.as_str())
            })
            .await?;
        Ok(())
    }
}

#[async_trait]
impl Rows for SqlCampaignStore {
    type Row = CampaignRow;

    async fn rows_after(
        &self,
        after: Option<&str>,
        limit: i64,
    ) -> anyhow::Result<Vec<(String, Self::Row)>> {
        let rows: Vec<(String, String, String, String, Option<String>)> = listing::fetch_after(
            &self.db,
            CAMPAIGNS,
            "campaign_id, body, labels::text, state, session_user_id",
            after,
            limit,
        )
        .await?;
        Ok(rows
            .into_iter()
            .map(|(id, body, labels, state, session)| (id, (body, labels, state, session)))
            .collect())
    }

    async fn ids_after(&self, after: Option<&str>, limit: i64) -> anyhow::Result<Vec<String>> {
        let ids: Vec<(String,)> =
            listing::fetch_after(&self.db, CAMPAIGNS, CAMPAIGNS.id_column, after, limit).await?;
        Ok(ids.into_iter().map(|(id,)| id).collect())
    }
}

type CampaignRow = (String, String, String, Option<String>);
type CampaignReplaceRow = (String, String, String, Option<String>, Option<String>);

fn replace_query(
    id: &CampaignId,
    updated: &Campaign,
    changes: &(String, String, &'static str),
    stored: &CampaignReplaceRow,
) -> sqlx::query::Query<'static, sqlx::Postgres, sqlx::postgres::PgArguments> {
    let (body, labels, state) = changes;
    let (stored, stored_labels, stored_state, stored_user, stored_org) = stored;
    let (session_user_id, session_org_id) = session_columns(updated);
    // Compare the raw stored body so unknown fields do not break the CAS.
    sqlx::query(
        "UPDATE campaigns SET body = $2, labels = $3::jsonb, state = $4,
             session_user_id = $8, session_org_id = $9
         WHERE campaign_id = $1 AND body = $5 AND labels = $6::jsonb AND state = $7
             AND session_user_id IS NOT DISTINCT FROM $10
             AND session_org_id IS NOT DISTINCT FROM $11",
    )
    .bind(id.as_str())
    .bind(body.as_str())
    .bind(labels.as_str())
    .bind(*state)
    .bind(stored.as_str())
    .bind(stored_labels.as_str())
    .bind(stored_state.as_str())
    .bind(session_user_id)
    .bind(session_org_id)
    .bind(stored_user.as_deref())
    .bind(stored_org.as_deref())
}

fn campaign_row(campaign: &Campaign) -> anyhow::Result<(String, String, &'static str)> {
    // An unlabelled, active record that is no session campaign serializes none
    // of the three keys.
    let bare = Campaign {
        labels: Labels::default(),
        state: CampaignState::Active,
        session_of: None,
        ..campaign.clone()
    };
    Ok((
        serde_json::to_string_pretty(&bare)?,
        serde_json::to_string(&campaign.labels)?,
        campaign.state.as_str(),
    ))
}

/// `session_user_id` and `session_org_id`: the account and the owner's
/// organization of a session campaign, and NULL for every other campaign.
fn session_columns(campaign: &Campaign) -> (Option<&str>, Option<&str>) {
    match &campaign.session_of {
        Some(user_id) => (
            Some(user_id.as_str()),
            Some(campaign.owner.org_id().as_str()),
        ),
        None => (None, None),
    }
}

fn read_campaign((body, labels, state, session): &CampaignRow) -> anyhow::Result<Campaign> {
    Ok(Campaign {
        labels: serde_json::from_str(labels)?,
        state: state.parse().map_err(anyhow::Error::msg)?,
        session_of: session.clone().map(UserId::try_new).transpose()?,
        ..serde_json::from_str(body)?
    })
}

#[cfg(test)]
mod tests {
    use jiff::Timestamp;

    use pipette_core::campaign::{CampaignOwner, NewCampaign};
    use pipette_core::types::Mint;
    use pipette_plan_types::{NonEmptyTrimmedString, OrgId, PlanId};
    use pipette_store::drain_campaigns;

    use super::*;

    fn a_campaign(name: &str) -> anyhow::Result<Campaign> {
        Ok(NewCampaign::new(
            NonEmptyTrimmedString::try_new(name)?,
            CampaignOwner::Org {
                org_id: OrgId::mint(),
            },
        )
        .around(PlanId::from_uuid(uuid::Uuid::now_v7()), Timestamp::now()))
    }

    async fn write_raw(db: &SqlDatabase, id: &str, body: &str) -> anyhow::Result<()> {
        sqlx::query("INSERT INTO campaigns (campaign_id, body) VALUES ($1, $2)")
            .bind(id)
            .bind(body)
            .execute(db.pool())
            .await?;
        Ok(())
    }

    async fn stored_body(db: &SqlDatabase, id: &CampaignId) -> anyhow::Result<Option<String>> {
        Ok(
            sqlx::query_scalar("SELECT body FROM campaigns WHERE campaign_id = $1")
                .bind(id.as_str())
                .fetch_optional(db.pool())
                .await?,
        )
    }

    #[tokio::test]
    async fn meets_the_shared_contract() -> anyhow::Result<()> {
        let test_db = crate::testing::test_db_or_skip!();
        pipette_store_testkit::assert_campaign_store_roundtrip(&SqlCampaignStore::new(
            test_db.db().clone(),
        ))
        .await
    }

    #[tokio::test]
    async fn keeps_one_session_campaign_per_account() -> anyhow::Result<()> {
        let test_db = crate::testing::test_db_or_skip!();
        pipette_store_testkit::assert_session_campaign_is_one_per_account(&SqlCampaignStore::new(
            test_db.db().clone(),
        ))
        .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn racing_first_session_campaigns_are_one() -> anyhow::Result<()> {
        let test_db = crate::testing::test_db_or_skip!();
        pipette_store_testkit::assert_racing_session_campaigns_are_one(std::sync::Arc::new(
            SqlCampaignStore::new(test_db.db().clone()),
        ))
        .await
    }

    #[tokio::test]
    async fn replace_is_conditional() -> anyhow::Result<()> {
        let test_db = crate::testing::test_db_or_skip!();
        pipette_store_testkit::assert_campaign_replace_is_conditional(&SqlCampaignStore::new(
            test_db.db().clone(),
        ))
        .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn racing_replaces_from_one_read_land_once() -> anyhow::Result<()> {
        let test_db = crate::testing::test_db_or_skip!();
        pipette_store_testkit::assert_racing_campaign_replaces_land_once(std::sync::Arc::new(
            SqlCampaignStore::new(test_db.db().clone()),
        ))
        .await
    }

    #[tokio::test]
    async fn the_body_is_the_object_stores_json() -> anyhow::Result<()> {
        let test_db = crate::testing::test_db_or_skip!();
        let store = SqlCampaignStore::new(test_db.db().clone());
        let campaign = a_campaign("Nightly")?;
        store.put_campaign(&campaign).await?;
        assert_eq!(
            stored_body(test_db.db(), &campaign.campaign_id).await?,
            Some(serde_json::to_string_pretty(&campaign)?)
        );
        Ok(())
    }

    /// The labels and the state are the columns' and not the body's, so a build
    /// older than the columns, which rewrites the body alone, keeps them.
    #[tokio::test]
    async fn labels_and_state_outlive_a_body_rewrite() -> anyhow::Result<()> {
        let test_db = crate::testing::test_db_or_skip!();
        let db = test_db.db();
        let store = SqlCampaignStore::new(db.clone());
        let mut campaign = a_campaign("Nightly")?;
        campaign.set_labels(
            serde_json::from_value(serde_json::json!({"study": "acmelm-text", "device": "s26"}))?,
            Timestamp::now(),
        );
        campaign.set_state(CampaignState::Archived, None, Timestamp::now());
        store.put_campaign(&campaign).await?;
        let body = stored_body(db, &campaign.campaign_id)
            .await?
            .context("the campaign is stored")?;
        assert!(!body.contains("labels"), "{body}");
        assert!(!body.contains("state"), "{body}");

        sqlx::query(
            "INSERT INTO campaigns (campaign_id, body) VALUES ($1, $2)
             ON CONFLICT (campaign_id) DO UPDATE SET body = EXCLUDED.body",
        )
        .bind(campaign.campaign_id.as_str())
        .bind(body.as_str())
        .execute(db.pool())
        .await?;
        assert_eq!(
            store.get_campaign(&campaign.campaign_id).await?,
            Some(campaign.clone())
        );
        assert_eq!(drain_campaigns(&store).await?.items, vec![campaign]);
        Ok(())
    }

    /// A row whose id names no campaign is skipped without a report.
    #[tokio::test]
    async fn an_unreadable_row_is_reported_once_and_kept() -> anyhow::Result<()> {
        let test_db = crate::testing::test_db_or_skip!();
        let db = test_db.db();
        let store = SqlCampaignStore::new(db.clone());
        let first = a_campaign("first")?;
        let broken = CampaignId::mint();
        let unknown_owner = CampaignId::mint();
        let last = a_campaign("last")?;
        store.put_campaign(&first).await?;
        store.put_campaign(&last).await?;
        write_raw(db, broken.as_str(), "{not json").await?;
        // An owner kind a later build might add.
        let future = serde_json::to_value(a_campaign("future")?)?;
        let mut future = future
            .as_object()
            .context("a campaign is an object")?
            .clone();
        future.insert("campaign_id".into(), unknown_owner.as_str().into());
        future.insert(
            "owner".into(),
            serde_json::json!({"type": "team", "team_id": "team_1"}),
        );
        let future = serde_json::to_string_pretty(&future)?;
        write_raw(db, unknown_owner.as_str(), &future).await?;
        // Sorts first, so it is examined on the first page.
        write_raw(db, "bogus", "{}").await?;

        let read = store.get_campaign(&broken).await;
        assert!(
            read.as_ref()
                .is_err_and(|e| e.root_cause().is::<serde_json::Error>()),
            "{read:?}"
        );
        assert!(store.get_campaign(&unknown_owner).await.is_err());

        let listing = drain_campaigns(&store).await?;
        assert_eq!(
            listing
                .items
                .iter()
                .map(|c| &c.campaign_id)
                .collect::<Vec<_>>(),
            vec![&first.campaign_id, &last.campaign_id]
        );
        let reported: Vec<&str> = listing.unreadable.iter().map(|r| r.key.as_str()).collect();
        assert_eq!(
            reported,
            vec![
                format!("campaigns/{broken}.json"),
                format!("campaigns/{unknown_owner}.json"),
            ]
        );

        // Paged one row at a time, the reports ride on the page that passed
        // them, and the last full page still ends the drain.
        let page = store.list_campaigns(None, NonZeroUsize::MIN).await?;
        assert!(page.unreadable.is_empty());
        assert_eq!(page.resume_after, Some(first.campaign_id.clone()));
        let next = store
            .list_campaigns(page.resume_after.as_ref(), NonZeroUsize::MIN)
            .await?;
        assert_eq!(next.unreadable.len(), 2);
        assert_eq!(next.resume_after, None);

        assert_eq!(
            stored_body(db, &unknown_owner).await?,
            Some(future),
            "an unreadable row is never rewritten"
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn racing_writes_are_last_writer_wins() -> anyhow::Result<()> {
        let test_db = crate::testing::test_db_or_skip!();
        let store = SqlCampaignStore::new(test_db.db().clone());
        let base = a_campaign("race")?;
        crate::testing::assert_racing_writes_are_last_writer_wins(
            |n| {
                Ok(Campaign {
                    name: NonEmptyTrimmedString::try_new(format!("writer {n}"))?,
                    ..base.clone()
                })
            },
            |campaign: Campaign| {
                let store = store.clone();
                async move { store.put_campaign(&campaign).await }
            },
            || store.get_campaign(&base.campaign_id),
        )
        .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn racing_deletes_are_idempotent() -> anyhow::Result<()> {
        let test_db = crate::testing::test_db_or_skip!();
        let store = SqlCampaignStore::new(test_db.db().clone());
        let campaign = a_campaign("doomed")?;
        crate::testing::assert_racing_deletes_are_idempotent(
            campaign.clone(),
            |campaign: Campaign| {
                let store = store.clone();
                async move { store.put_campaign(&campaign).await }
            },
            |campaign: Campaign| {
                let store = store.clone();
                async move { store.delete_campaign(&campaign.campaign_id).await }
            },
            || store.get_campaign(&campaign.campaign_id),
        )
        .await
    }
}
