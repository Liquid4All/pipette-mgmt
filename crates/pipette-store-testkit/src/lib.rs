//! Store contract assertions both backends run, and their fixtures. The
//! `*Unimplemented` fakes fill unused [`pipette_store::Stores`] fields and
//! error on any call; [`UnexpectedCalls`] records calls code may swallow.

mod observed_todo;
mod queue;
pub use observed_todo::ObservedTodoStore;

pub use queue::{seed_avail, seed_leased, seed_leased_until, todo_job_body};

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::num::{NonZeroU64, NonZeroUsize};
use std::time::Duration;

use anyhow::Context;
use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt};
use jiff::Timestamp;
use sha2::Digest;

use pipette_core::audit::{RETENTION_DAYS, new_event};
use pipette_core::benchmark::Benchmark;
use pipette_core::campaign::{Campaign, CampaignOwner, NewCampaign};
use pipette_core::client::{Client, MigrationRecord};
use pipette_core::client_preauth::{ClientPreauthConsumeOutcome, ClientPreauthSecret};
use pipette_core::dataset::{DatasetArtifact, ProbeState, ProbeVerdict};
use pipette_core::denial::DenialRecord;
use pipette_core::key_index::{KeyClaim, KeyHolderPrincipalId};
use pipette_core::model_params::ModelParams;
use pipette_core::plan::{PlanHeader, PlanManifest, PlanSource, SettledOutcome, sample_manifest};
use pipette_core::todo_filename::Lease;
use pipette_core::types::Mint;
use pipette_core::user::UserKey;
use pipette_core::user_preauth::UserPreauthSecret;
use pipette_core::vault::{FoundBlob, VaultImport, VaultObjectKey, VaultOwner, VaultResource};
use pipette_plan_types::{
    AuditAction, AuditActor, AuditActorKind, AuditEvent, AuditEventId, AuditOutcome, AuditTarget,
    BatchSize, BenchmarkDefinition, BenchmarkId, CachedArtifacts, CampaignId, ClientId,
    ClientPreauthKeyId, ExpiresAt, FailureCode, FirstClerkSignIn, JobId, ModelKey,
    NonEmptyTrimmedString, NonNegativeCount, OrgId, PlanId, PlanStatus, PositiveCount,
    PrefillThroughputBenchmark, PublicKeyHex, RuntimeOutput, Sha256, Tag, UserId, UserKeyId,
    VaultArtifact, VaultOrigin, VaultResourceId, VaultUploadFile,
};
use pipette_store::{
    ArtifactBody, AuditFilter, AuditPage, AuditStore, AvailEntry, BlobBody, BlobWrite,
    CampaignBacklog, CampaignPage, CampaignStore, CatalogStore, CellResult, CellScope,
    ClaimOutcome, ClaimResult, ClientListing, ClientPage, ClientStore, ContentKeyCas,
    ContentKeyClaim, ContentKeyRecord, ContentKeyVersion, CreateOutcome, DatasetCacheStore,
    EmailClaim, EvalPackageStore, JobHolder, JobPlanMarker, JobState, KeyIndexStore, LeaseRenewal,
    ModelParamsPage, ModelParamsStore, OrgStore, PendingSourceMarker, PlanFilter, PlanListing,
    PlanPage, PlanReach, PlanStore, ReclaimOutcome, RecordedRun, RecycleResult, RedateResult,
    ReindexBatch, RenewLeaseResult, ScoreQueueStage, SessionFilingUnsupportedError, SessionFilter,
    SlugClaim, StagedWrite, SubmissionStore, TagStore, TodoStore, UnreadableObjectError, UserStore,
    VaultResourcePage, VaultStore, drain_campaigns, drain_clients, drain_matching_plans,
    drain_model_params, drain_vault_resources,
};

/// A `NonZeroUsize` from a literal, without the `unwrap` the lint policy bans.
/// A zero would be a bug in the caller, so it reads as one rather than panicking.
const fn nonzero_usize(value: usize) -> NonZeroUsize {
    match NonZeroUsize::new(value) {
        Some(n) => n,
        None => NonZeroUsize::MIN,
    }
}

/// The calls a test double received that its test did not script: an error
/// alone is lost when the code under test logs it and moves on.
#[derive(Debug, Default)]
pub struct UnexpectedCalls(std::sync::Mutex<Vec<&'static str>>);

impl UnexpectedCalls {
    /// Record `method` and return the error the double answers with.
    pub fn record(&self, method: &'static str) -> anyhow::Error {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(method);
        anyhow::anyhow!("{method}: not scripted by this test double")
    }

    /// Fail if any call was recorded.
    pub fn none(&self) -> anyhow::Result<()> {
        let calls = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        anyhow::ensure!(calls.is_empty(), "unexpected calls: {calls:?}");
        Ok(())
    }
}

pub struct TodoStoreUnimplemented;

/// The queue of a test that touches no queue: every call fails.
pub fn no_queue() -> std::sync::Arc<dyn TodoStore> {
    std::sync::Arc::new(TodoStoreUnimplemented)
}

#[async_trait]
impl TodoStore for TodoStoreUnimplemented {
    async fn list_avail_entries(&self) -> anyhow::Result<Vec<AvailEntry>> {
        anyhow::bail!("list_avail_entries: not implemented by this fake")
    }
    async fn get_avail(
        &self,
        _job_id: &JobId,
        _expires_at: ExpiresAt,
    ) -> anyhow::Result<Option<serde_json::Value>> {
        anyhow::bail!("get_avail: not implemented by this fake")
    }
    async fn delete_avail(&self, _job_id: &JobId, _expires_at: ExpiresAt) -> anyhow::Result<()> {
        anyhow::bail!("delete_avail: not implemented by this fake")
    }
    async fn delete_avail_by_job(&self, _job_id: &JobId) -> anyhow::Result<()> {
        anyhow::bail!("delete_avail_by_job: not implemented by this fake")
    }
    async fn get_avail_by_job(&self, _job_id: &JobId) -> anyhow::Result<Option<serde_json::Value>> {
        anyhow::bail!("get_avail_by_job: not implemented by this fake")
    }
    async fn redate_avail(
        &self,
        _job_id: &JobId,
        _from: ExpiresAt,
        _to: ExpiresAt,
    ) -> anyhow::Result<RedateResult> {
        anyhow::bail!("redate_avail: not implemented by this fake")
    }
    async fn restamp_avail_deadlines(&self, _now: Timestamp) -> anyhow::Result<u64> {
        anyhow::bail!("restamp_avail_deadlines: not implemented by this fake")
    }
    async fn list_leases(&self) -> anyhow::Result<Vec<Lease>> {
        anyhow::bail!("list_leases: not implemented by this fake")
    }
    async fn get_leased(
        &self,
        _job_id: &JobId,
        _expires_at: ExpiresAt,
        _client_id: &ClientId,
        _lease_expiry: Timestamp,
    ) -> anyhow::Result<Option<serde_json::Value>> {
        anyhow::bail!("get_leased: not implemented by this fake")
    }
    async fn renew_lease(
        &self,
        _job_id: &JobId,
        _client_id: &ClientId,
        _new_expiry: Timestamp,
        _renewal: LeaseRenewal,
    ) -> anyhow::Result<RenewLeaseResult> {
        anyhow::bail!("renew_lease: not implemented by this fake")
    }
    async fn delete_lease(
        &self,
        _job_id: &JobId,
        _expires_at: ExpiresAt,
        _client_id: &ClientId,
        _expiry: Timestamp,
    ) -> anyhow::Result<()> {
        anyhow::bail!("delete_lease: not implemented by this fake")
    }
    async fn claim_job(
        &self,
        _job_id: &JobId,
        _expires_at: ExpiresAt,
        _client_id: &ClientId,
        _lease_expiry: Timestamp,
    ) -> anyhow::Result<ClaimResult> {
        anyhow::bail!("claim_job: not implemented by this fake")
    }
    async fn recycle_lease(
        &self,
        _job_id: &JobId,
        _expires_at: ExpiresAt,
        _client_id: &ClientId,
        _lease_expiry: Timestamp,
    ) -> anyhow::Result<RecycleResult> {
        anyhow::bail!("recycle_lease: not implemented by this fake")
    }
    async fn write_denied(
        &self,
        _job_id: &JobId,
        _client_id: &ClientId,
        _record: &DenialRecord,
    ) -> anyhow::Result<()> {
        anyhow::bail!("write_denied: not implemented by this fake")
    }
    async fn get_denied(
        &self,
        _job_id: &JobId,
        _client_id: &ClientId,
    ) -> anyhow::Result<Option<DenialRecord>> {
        anyhow::bail!("get_denied: not implemented by this fake")
    }
    async fn is_denied(&self, _job_id: &JobId, _client_id: &ClientId) -> anyhow::Result<bool> {
        anyhow::bail!("is_denied: not implemented by this fake")
    }
    async fn delete_denied_for_job(&self, _job_id: &JobId) -> anyhow::Result<()> {
        anyhow::bail!("delete_denied_for_job: not implemented by this fake")
    }
    async fn delete_denied(&self, _job_id: &JobId, _client_id: &ClientId) -> anyhow::Result<()> {
        anyhow::bail!("delete_denied: not implemented by this fake")
    }
    async fn list_all_denied(&self) -> anyhow::Result<Vec<(JobId, ClientId)>> {
        anyhow::bail!("list_all_denied: not implemented by this fake")
    }
    async fn list_eligible_for_client(
        &self,
        _client_id: &ClientId,
    ) -> anyhow::Result<Vec<(JobId, ExpiresAt)>> {
        anyhow::bail!("list_eligible_for_client: not implemented by this fake")
    }
    async fn write_eligible(
        &self,
        _client_id: &ClientId,
        _job_id: &JobId,
        _expires_at: ExpiresAt,
    ) -> anyhow::Result<()> {
        anyhow::bail!("write_eligible: not implemented by this fake")
    }
    async fn delete_eligible_for_client(&self, _client_id: &ClientId) -> anyhow::Result<()> {
        anyhow::bail!("delete_eligible_for_client: not implemented by this fake")
    }
    async fn delete_eligible(
        &self,
        _client_id: &ClientId,
        _job_id: &JobId,
        _expires_at: ExpiresAt,
    ) -> anyhow::Result<()> {
        anyhow::bail!("delete_eligible: not implemented by this fake")
    }
    async fn list_all_eligible(&self) -> anyhow::Result<Vec<(ClientId, JobId, ExpiresAt)>> {
        anyhow::bail!("list_all_eligible: not implemented by this fake")
    }
    async fn write_pending_reindex(&self, _client_id: &ClientId) -> anyhow::Result<()> {
        anyhow::bail!("write_pending_reindex: not implemented by this fake")
    }
    async fn list_pending_reindex(&self) -> anyhow::Result<Vec<pipette_store::ReindexRequest>> {
        anyhow::bail!("list_pending_reindex: not implemented by this fake")
    }
    async fn delete_pending_reindex(
        &self,
        _request: &pipette_store::ReindexRequest,
    ) -> anyhow::Result<()> {
        anyhow::bail!("delete_pending_reindex: not implemented by this fake")
    }
    async fn has_pending_reindex(&self, _client_id: &ClientId) -> anyhow::Result<bool> {
        anyhow::bail!("has_pending_reindex: not implemented by this fake")
    }
    async fn write_lost_lease(
        &self,
        _job_id: &JobId,
        _client_id: &ClientId,
        _lease_expiry: Timestamp,
    ) -> anyhow::Result<()> {
        anyhow::bail!("write_lost_lease: not implemented by this fake")
    }
    async fn list_lost_leases(
        &self,
        _job_id: &JobId,
    ) -> anyhow::Result<Vec<(ClientId, Timestamp)>> {
        anyhow::bail!("list_lost_leases: not implemented by this fake")
    }
    async fn delete_lost_leases_for_job(&self, _job_id: &JobId) -> anyhow::Result<()> {
        anyhow::bail!("delete_lost_leases_for_job: not implemented by this fake")
    }
    async fn list_lost_lease_jobs(&self) -> anyhow::Result<Vec<JobId>> {
        anyhow::bail!("list_lost_lease_jobs: not implemented by this fake")
    }
    async fn write_tmp(&self, _job_id: &JobId, _body: &serde_json::Value) -> anyhow::Result<()> {
        anyhow::bail!("write_tmp: not implemented by this fake")
    }
    async fn promote_avail(
        &self,
        _job_id: &JobId,
        _expires_at: ExpiresAt,
        _family: Option<(&str, &[i64])>,
    ) -> anyhow::Result<()> {
        anyhow::bail!("promote_avail: not implemented by this fake")
    }
    async fn delete_stale_tmp(&self, _age: Duration) -> anyhow::Result<u64> {
        anyhow::bail!("delete_stale_tmp: not implemented by this fake")
    }
    async fn stamp_liveness(&self, _client_id: &ClientId) -> anyhow::Result<()> {
        anyhow::bail!("stamp_liveness: not implemented by this fake")
    }
    async fn read_liveness(&self, _client_id: &ClientId) -> anyhow::Result<Option<Timestamp>> {
        anyhow::bail!("read_liveness: not implemented by this fake")
    }
    async fn list_liveness(&self) -> anyhow::Result<Vec<(ClientId, Timestamp)>> {
        anyhow::bail!("list_liveness: not implemented by this fake")
    }
    async fn delete_liveness(&self, _client_id: &ClientId) -> anyhow::Result<()> {
        anyhow::bail!("delete_liveness: not implemented by this fake")
    }
    async fn avail_for_jobs(&self, _jobs: &[JobId]) -> anyhow::Result<Vec<AvailEntry>> {
        anyhow::bail!("avail_for_jobs: not implemented by this fake")
    }
    async fn leases_for_client(&self, _client: &ClientId) -> anyhow::Result<Vec<Lease>> {
        anyhow::bail!("leases_for_client: not implemented by this fake")
    }
    async fn leases_for_jobs(&self, _jobs: &[JobId]) -> anyhow::Result<Vec<Lease>> {
        anyhow::bail!("leases_for_jobs: not implemented by this fake")
    }
    async fn denials_for_jobs(&self, _jobs: &[JobId]) -> anyhow::Result<Vec<(JobId, ClientId)>> {
        anyhow::bail!("denials_for_jobs: not implemented by this fake")
    }
    async fn claim_for_client(
        &self,
        _client_id: &ClientId,
        _lease_expiry: Timestamp,
        _lost_lease_limit: usize,
        _passed_over: &[JobId],
        _checked_lease: Option<&Lease>,
        _cached: Option<&CachedArtifacts>,
        _now: Timestamp,
    ) -> anyhow::Result<ClaimOutcome> {
        anyhow::bail!("claim_for_client: not implemented by this fake")
    }
    async fn reclaim_for_client(
        &self,
        _job_id: &JobId,
        _client_id: &ClientId,
        _lease_expiry: Timestamp,
        _lost_lease_limit: usize,
        _now: Timestamp,
    ) -> anyhow::Result<ReclaimOutcome> {
        anyhow::bail!("reclaim_for_client: not implemented by this fake")
    }
    async fn forget_last_grant(
        &self,
        _job_id: &JobId,
        _client_id: &ClientId,
    ) -> anyhow::Result<()> {
        anyhow::bail!("forget_last_grant: not implemented by this fake")
    }
    async fn jobs_needing_reindex(&self, _jobs: &[JobId]) -> anyhow::Result<ReindexBatch> {
        anyhow::bail!("jobs_needing_reindex: not implemented by this fake")
    }
    async fn avail_clause_groups(
        &self,
        _jobs: &[JobId],
    ) -> anyhow::Result<Vec<(serde_json::Value, Vec<JobId>)>> {
        anyhow::bail!("avail_clause_groups: not implemented by this fake")
    }
    async fn write_eligible_rows(&self, _client: &ClientId, _jobs: &[JobId]) -> anyhow::Result<()> {
        anyhow::bail!("write_eligible_rows: not implemented by this fake")
    }
    async fn replace_eligibility(
        &self,
        _job_id: &JobId,
        _revision: i64,
        _clients: &[ClientId],
    ) -> anyhow::Result<bool> {
        anyhow::bail!("replace_eligibility: not implemented by this fake")
    }
    async fn flag_for_reindex(&self, _jobs: &[JobId]) -> anyhow::Result<()> {
        anyhow::bail!("flag_for_reindex: not implemented by this fake")
    }
    async fn jobs_awaiting_index(&self, _jobs: &[JobId]) -> anyhow::Result<HashSet<JobId>> {
        anyhow::bail!("jobs_awaiting_index: not implemented by this fake")
    }
    async fn read_workers(&self) -> anyhow::Result<HashSet<ClientId>> {
        anyhow::bail!("read_workers: not implemented by this fake")
    }
    async fn write_workers(&self, _workers: &HashSet<ClientId>) -> anyhow::Result<()> {
        anyhow::bail!("write_workers: not implemented by this fake")
    }
    async fn delete_worker(&self, _client_id: &ClientId) -> anyhow::Result<()> {
        anyhow::bail!("delete_worker: not implemented by this fake")
    }
    async fn backlog(&self) -> anyhow::Result<BTreeMap<ClientId, u64>> {
        anyhow::bail!("backlog: not implemented by this fake")
    }
    async fn campaign_backlog(
        &self,
        _client_id: &ClientId,
        _creating_before: Timestamp,
    ) -> anyhow::Result<CampaignBacklog> {
        anyhow::bail!("campaign_backlog: not implemented by this fake")
    }
}

pub struct CampaignStoreUnimplemented;

#[async_trait]
impl CampaignStore for CampaignStoreUnimplemented {
    async fn get_campaign(&self, _campaign_id: &CampaignId) -> anyhow::Result<Option<Campaign>> {
        anyhow::bail!("get_campaign: not implemented by this fake")
    }
    async fn put_campaign(&self, _campaign: &Campaign) -> anyhow::Result<()> {
        anyhow::bail!("put_campaign: not implemented by this fake")
    }
    async fn list_campaigns(
        &self,
        _after: Option<&CampaignId>,
        _limit: NonZeroUsize,
    ) -> anyhow::Result<CampaignPage> {
        anyhow::bail!("list_campaigns: not implemented by this fake")
    }
    async fn delete_campaign(&self, _campaign_id: &CampaignId) -> anyhow::Result<()> {
        anyhow::bail!("delete_campaign: not implemented by this fake")
    }
}

pub struct ModelParamsStoreUnimplemented;

#[async_trait]
impl ModelParamsStore for ModelParamsStoreUnimplemented {
    async fn get_model_params(&self, _key: &ModelKey) -> anyhow::Result<Option<ModelParams>> {
        anyhow::bail!("get_model_params: not implemented by this fake")
    }
    async fn put_model_params(&self, _params: &ModelParams) -> anyhow::Result<()> {
        anyhow::bail!("put_model_params: not implemented by this fake")
    }
    async fn list_model_params(
        &self,
        _after: Option<&ModelKey>,
        _limit: NonZeroUsize,
    ) -> anyhow::Result<ModelParamsPage> {
        anyhow::bail!("list_model_params: not implemented by this fake")
    }
    async fn delete_model_params(&self, _key: &ModelKey) -> anyhow::Result<()> {
        anyhow::bail!("delete_model_params: not implemented by this fake")
    }
}

pub struct VaultStoreUnimplemented;

#[async_trait]
impl VaultStore for VaultStoreUnimplemented {
    async fn get_resource(
        &self,
        _resource_id: &VaultResourceId,
    ) -> anyhow::Result<Option<VaultResource>> {
        anyhow::bail!("get_resource: not implemented by this fake")
    }
    async fn put_resource(&self, _resource: &VaultResource) -> anyhow::Result<()> {
        anyhow::bail!("put_resource: not implemented by this fake")
    }
    async fn list_resources(
        &self,
        _after: Option<&VaultResourceId>,
        _limit: NonZeroUsize,
    ) -> anyhow::Result<VaultResourcePage> {
        anyhow::bail!("list_resources: not implemented by this fake")
    }
    async fn delete_resource(&self, _resource_id: &VaultResourceId) -> anyhow::Result<()> {
        anyhow::bail!("delete_resource: not implemented by this fake")
    }
    async fn stat_blob(&self, _key: &VaultObjectKey) -> anyhow::Result<Option<u64>> {
        anyhow::bail!("stat_blob: not implemented by this fake")
    }
    async fn delete_blob(&self, _key: &VaultObjectKey) -> anyhow::Result<()> {
        anyhow::bail!("delete_blob: not implemented by this fake")
    }
    async fn put_blob(
        &self,
        _key: &VaultObjectKey,
        _sha256: &Sha256,
        _body: BlobBody,
    ) -> anyhow::Result<BlobWrite> {
        anyhow::bail!("put_blob: not implemented by this fake")
    }
    async fn open_blob(
        &self,
        _key: &VaultObjectKey,
        _from: u64,
    ) -> anyhow::Result<Option<ArtifactBody>> {
        anyhow::bail!("open_blob: not implemented by this fake")
    }
    async fn put_staged_blob(
        &self,
        _owner: &VaultOwner,
        _body: BlobBody,
        _limit: NonZeroU64,
    ) -> anyhow::Result<StagedWrite> {
        anyhow::bail!("put_staged_blob: not implemented by this fake")
    }
    async fn get_import(
        &self,
        _owner: &VaultOwner,
        _import: &Sha256,
    ) -> anyhow::Result<Option<VaultImport>> {
        anyhow::bail!("get_import: not implemented by this fake")
    }
    async fn put_import(
        &self,
        _owner: &VaultOwner,
        _import: &Sha256,
        _entry: &VaultImport,
    ) -> anyhow::Result<()> {
        anyhow::bail!("put_import: not implemented by this fake")
    }
}

/// Errors on every call, so a test stands it in for a tag read that fails.
pub struct TagStoreUnimplemented;

#[async_trait]
impl TagStore for TagStoreUnimplemented {
    async fn add_client_tag(&self, _client_id: &ClientId, _tag: &Tag) -> anyhow::Result<()> {
        anyhow::bail!("add_client_tag: not implemented by this fake")
    }
    async fn remove_client_tag(&self, _client_id: &ClientId, _tag: &Tag) -> anyhow::Result<()> {
        anyhow::bail!("remove_client_tag: not implemented by this fake")
    }
    async fn delete_client_tags(&self, _client_id: &ClientId) -> anyhow::Result<()> {
        anyhow::bail!("delete_client_tags: not implemented by this fake")
    }
    async fn get_client_tags(&self, _client_id: &ClientId) -> anyhow::Result<BTreeSet<Tag>> {
        anyhow::bail!("get_client_tags: not implemented by this fake")
    }
    async fn list_client_ids_by_tag(&self, _tag: &Tag) -> anyhow::Result<Vec<ClientId>> {
        anyhow::bail!("list_client_ids_by_tag: not implemented by this fake")
    }
    async fn list_forward_tag_markers(&self) -> anyhow::Result<Vec<(ClientId, Tag)>> {
        anyhow::bail!("list_forward_tag_markers: not implemented by this fake")
    }
    async fn list_reverse_tag_markers(&self) -> anyhow::Result<Vec<(ClientId, Tag)>> {
        anyhow::bail!("list_reverse_tag_markers: not implemented by this fake")
    }
}

/// An [`AuditStore`] that keeps each appended event in memory, for a test
/// about what is recorded and when.
#[derive(Default)]
pub struct CapturingAuditStore(std::sync::Mutex<Vec<AuditEvent>>);

impl CapturingAuditStore {
    /// The events appended so far, oldest first.
    pub fn events(&self) -> Vec<AuditEvent> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn session_entries(&self, job_ids: &[JobId], actions: &[&str]) -> Vec<AuditEvent> {
        self.events()
            .into_iter()
            .filter(|event| {
                actions.contains(&event.action.kind())
                    && job_ids.iter().any(|job_id| {
                        event.targets.contains(&AuditTarget::Job {
                            job_id: job_id.clone(),
                        })
                    })
            })
            .collect()
    }
}

#[async_trait]
impl AuditStore for CapturingAuditStore {
    async fn append(&self, event: &AuditEvent) -> anyhow::Result<()> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(event.clone());
        Ok(())
    }

    async fn list_events(
        &self,
        _: &AuditFilter,
        _: Option<&AuditEventId>,
        _: NonZeroUsize,
    ) -> anyhow::Result<AuditPage> {
        anyhow::bail!("list_events: not implemented by this fake")
    }

    async fn prune_before(&self, _: Timestamp) -> anyhow::Result<u64> {
        anyhow::bail!("prune_before: not implemented by this fake")
    }

    async fn count_before(&self, _: Timestamp) -> anyhow::Result<u64> {
        anyhow::bail!("count_before: not implemented by this fake")
    }

    async fn list_session_requests(
        &self,
        filter: &pipette_store::SessionFilter,
        before: Option<&AuditEventId>,
        limit: NonZeroUsize,
    ) -> anyhow::Result<AuditPage> {
        let mut kept: Vec<AuditEvent> = self
            .events()
            .into_iter()
            .rev()
            .filter(|event| filter.admits(event))
            .filter(|event| before.is_none_or(|before| event.event_id < *before))
            .collect();
        let more = kept.len() > limit.get();
        kept.truncate(limit.get());
        Ok(AuditPage {
            resume_after: kept
                .last()
                .filter(|_| more)
                .map(|event| event.event_id.clone()),
            items: kept,
            unreadable: Vec::new(),
        })
    }

    async fn session_events(
        &self,
        job_ids: &[pipette_plan_types::JobId],
    ) -> anyhow::Result<Vec<AuditEvent>> {
        Ok(self.session_entries(job_ids, &pipette_store::SESSION_ACTIONS))
    }

    async fn session_updates(&self, job_ids: &[JobId]) -> anyhow::Result<Vec<AuditEvent>> {
        Ok(self.session_entries(job_ids, &pipette_store::SESSION_UPDATE_ACTIONS))
    }
}

pub struct PlanStoreUnimplemented;

#[async_trait]
impl PlanStore for PlanStoreUnimplemented {
    async fn end_membership(
        &self,
        _job_id: &pipette_plan_types::JobId,
        _plan_id: &pipette_plan_types::PlanId,
    ) -> anyhow::Result<pipette_store::MembershipEnd> {
        anyhow::bail!("end_membership: not implemented by this fake")
    }
    async fn join_job(
        &self,
        _job_id: &pipette_plan_types::JobId,
        _plan_id: &pipette_plan_types::PlanId,
        _expires_at: pipette_plan_types::ExpiresAt,
    ) -> anyhow::Result<pipette_store::JobJoin> {
        anyhow::bail!("join_job: not implemented by this fake")
    }
    async fn read_gc_candidates(&self) -> anyhow::Result<std::collections::HashSet<String>> {
        anyhow::bail!("read_gc_candidates: not implemented by this fake")
    }
    async fn write_gc_candidates(
        &self,
        _candidates: &std::collections::HashSet<String>,
    ) -> anyhow::Result<()> {
        anyhow::bail!("write_gc_candidates: not implemented by this fake")
    }

    async fn put_plan(&self, _manifest: &PlanManifest) -> anyhow::Result<()> {
        anyhow::bail!("put_plan: not implemented by this fake")
    }
    async fn get_plan(&self, _plan_id: &PlanId) -> anyhow::Result<Option<PlanManifest>> {
        anyhow::bail!("get_plan: not implemented by this fake")
    }
    async fn list_matching_plans(
        &self,
        _filter: &PlanFilter,
        _after: Option<&PlanId>,
        _limit: NonZeroUsize,
    ) -> anyhow::Result<PlanPage> {
        anyhow::bail!("list_matching_plans: not implemented by this fake")
    }
    async fn write_cancel_marker(&self, _plan_id: &PlanId) -> anyhow::Result<()> {
        anyhow::bail!("write_cancel_marker: not implemented by this fake")
    }
    async fn has_cancel_marker(&self, _plan_id: &PlanId) -> anyhow::Result<bool> {
        anyhow::bail!("has_cancel_marker: not implemented by this fake")
    }
    async fn list_cancel_markers(&self) -> anyhow::Result<Vec<PlanId>> {
        anyhow::bail!("list_cancel_markers: not implemented by this fake")
    }
    async fn delete_cancel_marker(&self, _plan_id: &PlanId) -> anyhow::Result<()> {
        anyhow::bail!("delete_cancel_marker: not implemented by this fake")
    }
    async fn get_content_key(
        &self,
        _digest: &str,
    ) -> anyhow::Result<Option<(ContentKeyRecord, ContentKeyVersion)>> {
        anyhow::bail!("get_content_key: not implemented by this fake")
    }
    async fn create_content_key(
        &self,
        _digest: &str,
        _record: &ContentKeyRecord,
    ) -> anyhow::Result<ContentKeyClaim> {
        anyhow::bail!("create_content_key: not implemented by this fake")
    }
    async fn replace_content_key(
        &self,
        _digest: &str,
        _version: &ContentKeyVersion,
        _record: &ContentKeyRecord,
    ) -> anyhow::Result<ContentKeyCas> {
        anyhow::bail!("replace_content_key: not implemented by this fake")
    }
    async fn delete_content_key(
        &self,
        _digest: &str,
        _version: &ContentKeyVersion,
    ) -> anyhow::Result<ContentKeyCas> {
        anyhow::bail!("delete_content_key: not implemented by this fake")
    }
    async fn list_content_keys(
        &self,
    ) -> anyhow::Result<Vec<(String, ContentKeyRecord, ContentKeyVersion)>> {
        anyhow::bail!("list_content_keys: not implemented by this fake")
    }
    async fn write_job_plan_marker(
        &self,
        _job_id: &JobId,
        _plan_id: &PlanId,
        _expires_at: ExpiresAt,
    ) -> anyhow::Result<()> {
        anyhow::bail!("write_job_plan_marker: not implemented by this fake")
    }
    async fn list_job_plan_markers(
        &self,
        _job_id: &JobId,
    ) -> anyhow::Result<Vec<(PlanId, ExpiresAt)>> {
        anyhow::bail!("list_job_plan_markers: not implemented by this fake")
    }
    async fn list_all_job_plan_markers(&self) -> anyhow::Result<Vec<JobPlanMarker>> {
        anyhow::bail!("list_all_job_plan_markers: not implemented by this fake")
    }
    async fn delete_job_plan_marker(
        &self,
        _job_id: &JobId,
        _plan_id: &PlanId,
        _expires_at: ExpiresAt,
    ) -> anyhow::Result<()> {
        anyhow::bail!("delete_job_plan_marker: not implemented by this fake")
    }
    async fn put_plan_source(
        &self,
        _plan_id: &PlanId,
        _source: &PlanSource,
    ) -> anyhow::Result<CreateOutcome> {
        anyhow::bail!("put_plan_source: not implemented by this fake")
    }
    async fn get_plan_source(&self, _plan_id: &PlanId) -> anyhow::Result<Option<PlanSource>> {
        anyhow::bail!("get_plan_source: not implemented by this fake")
    }
    async fn delete_plan_source(&self, _plan_id: &PlanId) -> anyhow::Result<()> {
        anyhow::bail!("delete_plan_source: not implemented by this fake")
    }
    async fn write_pending_source_marker(&self, _plan_id: &PlanId) -> anyhow::Result<()> {
        anyhow::bail!("write_pending_source_marker: not implemented by this fake")
    }
    async fn list_pending_source_markers(&self) -> anyhow::Result<Vec<PendingSourceMarker>> {
        anyhow::bail!("list_pending_source_markers: not implemented by this fake")
    }
    async fn delete_pending_source_marker(&self, _plan_id: &PlanId) -> anyhow::Result<()> {
        anyhow::bail!("delete_pending_source_marker: not implemented by this fake")
    }
    async fn put_job_source(
        &self,
        _job_id: &JobId,
        _body: &serde_json::Value,
    ) -> anyhow::Result<CreateOutcome> {
        anyhow::bail!("put_job_source: not implemented by this fake")
    }
    async fn get_job_source(&self, _job_id: &JobId) -> anyhow::Result<Option<serde_json::Value>> {
        anyhow::bail!("get_job_source: not implemented by this fake")
    }
    async fn put_job_plan_link(
        &self,
        _job_id: &JobId,
        _plan_id: &PlanId,
    ) -> anyhow::Result<CreateOutcome> {
        anyhow::bail!("put_job_plan_link: not implemented by this fake")
    }
    async fn list_job_plan_links(&self, _job_id: &JobId) -> anyhow::Result<Vec<PlanId>> {
        anyhow::bail!("list_job_plan_links: not implemented by this fake")
    }
    async fn put_job_cell(
        &self,
        _job_id: &JobId,
        _cell_digest: &str,
        _scope: &CellScope,
    ) -> anyhow::Result<()> {
        anyhow::bail!("put_job_cell: not implemented by this fake")
    }
    async fn find_cell_results(
        &self,
        _cell_digests: &[String],
        _scope: &CellScope,
    ) -> anyhow::Result<Vec<CellResult>> {
        anyhow::bail!("find_cell_results: not implemented by this fake")
    }
}

/// Large enough to return any test fixture's full backlog in one page.
pub const TEST_LIST_LIMIT: std::num::NonZeroUsize = std::num::NonZeroUsize::new(100).unwrap();

/// The signature-migration marker keeps the *first* `v1` sighting, so the
/// operator view reports the migration, not the client's last request.
/// `write_under_root` writes a key relative to the auth root.
pub async fn assert_signature_migration_keeps_first_sighting<F, Fut>(
    store: &dyn ClientStore,
    write_under_root: F,
) -> anyhow::Result<()>
where
    F: Fn(String, Vec<u8>) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<()>>,
{
    let client_id = ClientId::try_new("ev1_migrating")?;
    let first = Timestamp::now();
    let later = first + jiff::SignedDuration::from_secs(60);

    assert!(!store.has_signature_migration(&client_id).await?);
    assert_eq!(
        store.record_signature_migration(&client_id, first).await?,
        MigrationRecord::First
    );
    assert_eq!(
        store.record_signature_migration(&client_id, later).await?,
        MigrationRecord::Existing,
        "a second record must not present as a fresh migration"
    );
    assert!(store.has_signature_migration(&client_id).await?);

    let listed = store.list_signature_migrations().await?;
    let (_, record) = listed.first().context("expected one migration")?;
    write_under_root(
        format!("signature-migration/ {client_id}.json"),
        serde_json::to_vec(record)?,
    )
    .await?;
    let listed = store.list_signature_migrations().await?;
    assert_eq!(listed.len(), 1, "a padded key is not a second migration");
    let (listed_id, listed_record) = listed.first().context("expected one migration")?;
    assert_eq!(*listed_id, client_id);
    assert_eq!(listed_record.first_seen, first);
    Ok(())
}

/// The `UserStore` invite surface. Takes a `ClientStore` view of the *same*
/// store: a client key and an invite minted with the same id must not see
/// each other.
pub async fn assert_user_preauth_store_contract(
    users: &dyn UserStore,
    clients: &dyn ClientStore,
) -> anyhow::Result<()> {
    use pipette_core::user_preauth::{
        UserPreauthConsumeOutcome, UserPreauthParams, UserPreauthRejectionError,
    };
    use pipette_plan_types::UserId;
    use pipette_plan_types::UserPreauthUsage;

    let account = UserId::mint();
    let minted = pipette_core::user_preauth::mint(
        UserPreauthParams {
            user_id: account.clone(),
            usage: UserPreauthUsage::SingleUse,
            expires_at: None,
            note: None,
        },
        Timestamp::now(),
    )?;
    let key_id = minted.key.key_id.clone();
    let (_, secret) = minted
        .token
        .parse_parts()
        .ok_or_else(|| anyhow::anyhow!("a minted token must parse"))?;

    // An invite that was never persisted is unknown, not an error.
    assert!(matches!(
        users.consume_user_preauth_key(&key_id, &secret).await?,
        UserPreauthConsumeOutcome::Rejected(UserPreauthRejectionError::NotFound)
    ));

    users.put_user_preauth_key(&minted.key).await?;
    let listed = users.list_user_preauth_keys().await?;
    assert_eq!(listed.len(), 1);
    let invite = listed.first().context("expected one invite")?;
    assert_eq!(invite.user_id, account, "the invite names its account");

    assert!(
        clients.list_client_preauth_keys().await?.is_empty(),
        "an invite must not appear in the client key listing"
    );
    // Only the listing is checked: the id types differ, so a cross-surface
    // consume does not compile; the keyspaces must be disjoint on disk too.

    // A wrong secret is `BadSecret`; the invite survives it.
    assert!(matches!(
        users
            .consume_user_preauth_key(&key_id, &UserPreauthSecret::new("wrong"))
            .await?,
        UserPreauthConsumeOutcome::Rejected(UserPreauthRejectionError::BadSecret)
    ));
    assert_eq!(users.list_user_preauth_keys().await?.len(), 1);

    let UserPreauthConsumeOutcome::Granted(grant) =
        users.consume_user_preauth_key(&key_id, &secret).await?
    else {
        anyhow::bail!("a valid single-use invite must grant");
    };
    assert_eq!(grant.user_id, account);

    // Single-use: spent, so the record is gone and a replay is unknown.
    assert!(users.list_user_preauth_keys().await?.is_empty());
    assert_eq!(
        users.list_spent_user_preauth_markers().await?,
        vec![key_id.clone()]
    );
    assert!(matches!(
        users.consume_user_preauth_key(&key_id, &secret).await?,
        UserPreauthConsumeOutcome::Rejected(UserPreauthRejectionError::NotFound)
    ));

    // The spend marker is the user keyspace's alone.
    assert!(
        clients
            .list_spent_client_preauth_markers()
            .await?
            .is_empty(),
        "spending an invite must not mark a client key spent"
    );

    users.delete_spent_user_preauth_marker(&key_id).await?;
    assert!(users.list_spent_user_preauth_markers().await?.is_empty());
    // Idempotent.
    users.delete_spent_user_preauth_marker(&key_id).await?;
    users.delete_user_preauth_key(&key_id).await?;

    // Multi-use is where the kinds diverge: an invite attaches many keys to one
    // account, so it must survive a consume and never write a spend marker.
    let multi = pipette_core::user_preauth::mint(
        UserPreauthParams {
            user_id: account.clone(),
            usage: UserPreauthUsage::MultiUse,
            expires_at: None,
            note: None,
        },
        Timestamp::now(),
    )?;
    let multi_id = multi.key.key_id.clone();
    let (_, multi_secret) = multi
        .token
        .parse_parts()
        .ok_or_else(|| anyhow::anyhow!("a minted token must parse"))?;
    users.put_user_preauth_key(&multi.key).await?;

    for attempt in 1..=2 {
        let UserPreauthConsumeOutcome::Granted(grant) = users
            .consume_user_preauth_key(&multi_id, &multi_secret)
            .await?
        else {
            anyhow::bail!("consume {attempt} of a multi-use invite must grant");
        };
        assert_eq!(
            grant.user_id, account,
            "every consume names the same account"
        );
    }
    assert_eq!(
        users.list_user_preauth_keys().await?.len(),
        1,
        "consuming a multi-use invite must not delete it"
    );
    assert!(
        users.list_spent_user_preauth_markers().await?.is_empty(),
        "a multi-use invite writes no spend marker, so there is nothing to race on"
    );

    users.delete_user_preauth_key(&multi_id).await?;
    assert!(users.list_user_preauth_keys().await?.is_empty());
    Ok(())
}

/// The client-permission surface, for an existing `client_id` with no
/// permissions object: absent and cleared are two answers, a no-op mutation
/// writes nothing, and deleting the client takes the object with it.
/// `write_under_root` writes a key relative to the auth root.
pub async fn assert_client_permission_store_roundtrip<F, Fut>(
    store: &dyn ClientStore,
    client_id: &ClientId,
    write_under_root: F,
) -> anyhow::Result<()>
where
    F: Fn(String, Vec<u8>) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<()>>,
{
    use pipette_core::client_permission::ClientPermissionSet;
    use pipette_plan_types::ClientPermission;

    // No object at all grants nothing; an operator grants such a record by hand.
    assert!(store.get_client_permissions(client_id).await?.is_none());
    assert!(
        !store
            .list_client_permissions()
            .await?
            .iter()
            .any(|(id, _)| id == client_id),
        "a principal with no object is absent from the listing, not present with an empty set"
    );

    let granted = ClientPermissionSet::from_iter([
        ClientPermission::PerformWork,
        ClientPermission::SubmitResults,
    ]);
    store.put_client_permissions(client_id, &granted).await?;
    // A padded key would otherwise parse, by trimming, as a second `client_id`.
    write_under_root(
        format!("client-permissions/ {client_id}.json"),
        serde_json::to_vec(&serde_json::json!({ "permissions": granted }))?,
    )
    .await?;
    assert_eq!(
        store.get_client_permissions(client_id).await?,
        Some(granted.clone())
    );
    // The listing carries the keyed read's set, under the id it is stored at.
    let listed: Vec<_> = store
        .list_client_permissions()
        .await?
        .into_iter()
        .filter(|(id, _)| id == client_id)
        .collect();
    assert_eq!(listed.len(), 1, "one object, one entry");
    let (listed_id, listed_set) = listed.first().context("expected one entry")?;
    assert_eq!(*listed_set, granted);
    assert_eq!(listed_id, client_id);

    // A cleared set is an object holding `[]`, not an absent object.
    let cleared = ClientPermissionSet::default();
    store.put_client_permissions(client_id, &cleared).await?;
    let read = store
        .get_client_permissions(client_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("a cleared set must read as an object, not as absent"))?;
    assert!(read.is_empty());

    // A mutation that grants something reports the change and the resulting set.
    let mutation = store
        .mutate_client_permissions(client_id, &|set| {
            set.insert_all([ClientPermission::PerformWork])
        })
        .await?;
    assert!(mutation.changed);
    assert_eq!(
        mutation.resulting,
        ClientPermissionSet::from_iter([ClientPermission::PerformWork])
    );

    // Replaying it changes nothing, and the store is untouched: this is what
    // lets an idempotent `add` skip the write.
    let repeat = store
        .mutate_client_permissions(client_id, &|set| {
            set.insert_all([ClientPermission::PerformWork])
        })
        .await?;
    assert!(!repeat.changed);
    assert_eq!(repeat.resulting, mutation.resulting);
    assert_eq!(
        store.get_client_permissions(client_id).await?,
        Some(repeat.resulting)
    );

    // A mutation on an absent object starts from the empty set, not a default.
    store.delete_client_permissions(client_id).await?;
    assert!(store.get_client_permissions(client_id).await?.is_none());
    let from_absent = store
        .mutate_client_permissions(client_id, &|set| {
            set.insert_all([ClientPermission::PerformWork])
        })
        .await?;
    assert!(from_absent.changed);
    assert_eq!(
        from_absent.resulting,
        ClientPermissionSet::from_iter([ClientPermission::PerformWork])
    );

    // A no-op mutation on an absent object writes nothing, so no empty object
    // turns a record granted nothing into a cleared set.
    store.delete_client_permissions(client_id).await?;
    let noop = store
        .mutate_client_permissions(client_id, &|_| false)
        .await?;
    assert!(!noop.changed);
    assert!(store.get_client_permissions(client_id).await?.is_none());

    // Deleting the identity takes the set with it, so a re-registration of the
    // same public key does not inherit it.
    store.delete_client(client_id).await?;
    assert!(store.get_client_permissions(client_id).await?.is_none());

    // Deleting an absent object is a no-op rather than an error.
    store.delete_client_permissions(client_id).await?;
    Ok(())
}
/// [`assert_client_permission_store_roundtrip`]'s properties over the user
/// set, for a `user_id` with no permissions object: neither kind may invent a
/// grant for a principal that has none.
pub async fn assert_user_permission_store_roundtrip(
    store: &dyn UserStore,
    user_id: &UserId,
) -> anyhow::Result<()> {
    use pipette_core::user_permission::UserPermissionSet;
    use pipette_plan_types::UserPermission;

    // An account granted nothing has no object at all.
    assert!(store.get_user_permissions(user_id).await?.is_none());

    let granted =
        UserPermissionSet::from_iter([UserPermission::SubmitPlans, UserPermission::ReadAnyClients]);
    store.put_user_permissions(user_id, &granted).await?;
    assert_eq!(store.get_user_permissions(user_id).await?, Some(granted));

    // A cleared set is an object holding `[]`, not an absent object. The two
    // resolve alike for this kind today, so the store is what keeps them apart.
    let cleared = UserPermissionSet::default();
    store.put_user_permissions(user_id, &cleared).await?;
    let read = store
        .get_user_permissions(user_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("a cleared set must read as an object, not as absent"))?;
    assert!(read.is_empty());

    // A mutation that grants something reports the change and the resulting set.
    let mutation = store
        .mutate_user_permissions(user_id, &|set| {
            set.insert_all([UserPermission::CancelPlans])
        })
        .await?;
    assert!(mutation.changed);
    assert_eq!(
        mutation.resulting,
        UserPermissionSet::from_iter([UserPermission::CancelPlans])
    );

    // Replaying it changes nothing, and the store is untouched: this is what
    // lets an idempotent `add` skip the write.
    let repeat = store
        .mutate_user_permissions(user_id, &|set| {
            set.insert_all([UserPermission::CancelPlans])
        })
        .await?;
    assert!(!repeat.changed);
    assert_eq!(repeat.resulting, mutation.resulting);
    assert_eq!(
        store.get_user_permissions(user_id).await?,
        Some(repeat.resulting)
    );

    // A mutation on an absent object starts from the empty set, not a default.
    store.delete_user_permissions(user_id).await?;
    assert!(store.get_user_permissions(user_id).await?.is_none());
    let from_absent = store
        .mutate_user_permissions(user_id, &|set| {
            set.insert_all([UserPermission::CancelPlans])
        })
        .await?;
    assert!(from_absent.changed);
    assert_eq!(
        from_absent.resulting,
        UserPermissionSet::from_iter([UserPermission::CancelPlans])
    );

    // A no-op mutation on an absent object writes nothing, so no empty object
    // turns an account granted nothing into a cleared set.
    store.delete_user_permissions(user_id).await?;
    let noop = store.mutate_user_permissions(user_id, &|_| false).await?;
    assert!(!noop.changed);
    assert!(store.get_user_permissions(user_id).await?.is_none());

    // Deleting an absent object is a no-op rather than an error.
    store.delete_user_permissions(user_id).await?;
    Ok(())
}

pub async fn assert_user_key_store_roundtrip(
    store: &dyn UserStore,
    user_id: &UserId,
    other_id: &UserId,
) -> anyhow::Result<()> {
    use pipette_plan_types::NonEmptyTrimmedString;
    use pipette_plan_types::PublicKeyHex;

    let key = |byte: u8, details: &str| -> anyhow::Result<UserKey> {
        Ok(UserKey::new(
            PublicKeyHex::try_new(hex::encode([byte; PublicKeyHex::BYTE_LEN]))?,
            NonEmptyTrimmedString::try_new(details)?,
            jiff::Timestamp::now(),
        ))
    };

    // An account with no keys lists nothing rather than failing.
    assert!(store.list_user_keys(user_id).await?.is_empty());

    let laptop = key(0x11, "work laptop")?;
    store.put_user_key(user_id, &laptop).await?;
    assert_eq!(
        store.get_user_key(user_id, &laptop.key_id).await?,
        Some(laptop.clone())
    );

    // The binding check: the same key id under another account resolves to
    // nothing, so a forged principal fails structurally.
    assert!(
        store
            .get_user_key(other_id, &laptop.key_id)
            .await?
            .is_none()
    );

    // A second machine joins the account without disturbing the first.
    let desktop = key(0x22, "desktop")?;
    store.put_user_key(user_id, &desktop).await?;
    let listed = store.list_user_keys(user_id).await?;
    assert_eq!(listed.len(), 2);
    assert!(listed.contains(&laptop) && listed.contains(&desktop));

    // Re-registering a key already held rewrites it rather than adding a row.
    let renamed = UserKey::new(
        laptop.public_key.clone(),
        NonEmptyTrimmedString::try_new("the laptop, renamed")?,
        jiff::Timestamp::now(),
    );
    assert_eq!(renamed.key_id, laptop.key_id, "the id is the key's digest");
    store.put_user_key(user_id, &renamed).await?;
    assert_eq!(store.list_user_keys(user_id).await?.len(), 2);
    assert_eq!(
        store
            .get_user_key(user_id, &laptop.key_id)
            .await?
            .map(|k| k.key_details),
        Some(renamed.key_details)
    );

    // Revocation takes effect at once, and reaches only its own key.
    store.delete_user_key(user_id, &laptop.key_id).await?;
    assert!(store.get_user_key(user_id, &laptop.key_id).await?.is_none());
    assert_eq!(store.list_user_keys(user_id).await?, vec![desktop]);

    // Idempotent, so a revocation can be re-run to converge.
    store.delete_user_key(user_id, &laptop.key_id).await?;
    Ok(())
}

/// `public-key-index/`: a claim is won by exactly one caller, so a second
/// claim does not overwrite.
pub async fn assert_key_index_store_roundtrip(
    store: &dyn KeyIndexStore,
    client_id: &ClientId,
    user_id: &UserId,
) -> anyhow::Result<()> {
    use pipette_core::key_index::digest_of;
    use pipette_plan_types::PublicKeyHex;

    let digest = digest_of(&PublicKeyHex::try_new(hex::encode(
        [0x33; PublicKeyHex::BYTE_LEN],
    ))?);
    let device = KeyHolderPrincipalId::Client(client_id.clone());
    let account = KeyHolderPrincipalId::User(user_id.clone());

    // A free keypair is claimable, and the claim reports that it landed.
    assert_eq!(store.holder_of_public_key(&digest).await?, None);
    assert_eq!(
        store.claim_public_key(&digest, &device).await?,
        KeyClaim::Claimed
    );
    assert_eq!(
        store.holder_of_public_key(&digest).await?,
        Some(device.clone())
    );

    // A second principal's claim does not land, and names the holder: this
    // stops one keypair addressing a client record and a user at once.
    assert_eq!(
        store.claim_public_key(&digest, &account).await?,
        KeyClaim::Taken(device.clone())
    );

    // Re-claiming your own keypair reads as taken by yourself — the retry.
    let repeat = store.claim_public_key(&digest, &device).await?;
    assert_eq!(repeat, KeyClaim::Taken(device.clone()));
    assert!(repeat.is_held_by(&device));

    // Released, the keypair is free again: unread, and claimable by the
    // principal refused before. The release is idempotent.
    store.release_public_key(&digest).await?;
    store.release_public_key(&digest).await?;
    assert_eq!(store.holder_of_public_key(&digest).await?, None);
    assert_eq!(
        store.claim_public_key(&digest, &account).await?,
        KeyClaim::Claimed,
        "a released keypair is claimable by the principal refused before"
    );
    Ok(())
}

/// The two permission keyspaces hold one object per principal and never reach
/// into each other: a layout that dropped the keyspace parameter would read one
/// kind's grants as the other's. Assumes neither principal has an object and
/// both stores share a backend.
pub async fn assert_permission_objects_are_per_principal(
    clients: &dyn ClientStore,
    users: &dyn UserStore,
    client_id: &ClientId,
    user_id: &UserId,
) -> anyhow::Result<()> {
    use pipette_core::client_permission::ClientPermissionSet;
    use pipette_core::user_permission::UserPermissionSet;
    use pipette_plan_types::ClientPermission;
    use pipette_plan_types::UserPermission;

    let device = ClientPermissionSet::from_iter([ClientPermission::PerformWork]);
    let operator = UserPermissionSet::from_iter([UserPermission::SubmitPlans]);
    clients.put_client_permissions(client_id, &device).await?;
    users.put_user_permissions(user_id, &operator).await?;

    assert_eq!(
        clients.get_client_permissions(client_id).await?,
        Some(device.clone()),
        "a user's write must not land on the client's object"
    );
    // The fleet-wide listing reads one keyspace too: listing the shared parent
    // would hand the matcher a user's set under a client id.
    assert_eq!(
        clients.list_client_permissions().await?,
        vec![(client_id.clone(), device.clone())],
        "the fleet-wide listing must return this keyspace and nothing else"
    );
    assert_eq!(
        users.get_user_permissions(user_id).await?,
        Some(operator),
        "a client's write must not land on the user's object"
    );

    users.delete_user_permissions(user_id).await?;
    assert!(users.get_user_permissions(user_id).await?.is_none());
    assert_eq!(
        clients.get_client_permissions(client_id).await?,
        Some(device),
        "deleting one principal's object must leave the other's standing"
    );

    // The client listing reads one keyspace, so a user's object must not turn
    // up in it even though the two are the same shape one prefix apart.
    let listed = clients.list_client_permissions().await?;
    assert_eq!(
        listed.len(),
        1,
        "the client listing must return clients only, never a user's object"
    );
    assert_eq!(listed.first().context("expected one client")?.0, *client_id);
    Ok(())
}

/// The `UserStore` account surface, on a store with no accounts or address
/// claims: the address claim is exclusive and names its holder when refused.
pub async fn assert_user_account_store_roundtrip(store: &dyn UserStore) -> anyhow::Result<()> {
    use pipette_core::user::User;
    use pipette_plan_types::ContactEmail;
    use pipette_plan_types::UserAccountType;
    use pipette_plan_types::UserStatus;

    let email = ContactEmail::try_new("operator@example.com")?;
    let user = User::try_new(email.clone(), Timestamp::now())?;
    let user_id = user.user_id.clone();

    // An account that does not exist is `None`, not an error: the record is the
    // existence authority, and asking about a stranger is an ordinary question.
    assert!(store.get_user(&user_id).await?.is_none());
    assert!(store.list_users().await?.is_empty());
    assert!(store.lookup_user_by_email(email.as_str()).await?.is_none());

    // Claim, then write — the order every caller owes, so a record never exists
    // for an address the account does not hold.
    assert_eq!(
        store.claim_user_email(email.as_str(), &user_id).await?,
        EmailClaim::Claimed
    );
    assert_eq!(
        store.lookup_user_by_email(email.as_str()).await?,
        Some(user_id.clone())
    );
    store.put_user(&user).await?;

    assert_eq!(
        store.get_user(&user_id).await?,
        Some(user.clone()),
        "the record must survive the store whole"
    );
    assert_eq!(store.list_users().await?, vec![user.clone()]);

    // A second account cannot take the address, and is told which one has it.
    let other = User::try_new(email.clone(), Timestamp::now())?;
    assert_eq!(
        store
            .claim_user_email(email.as_str(), &other.user_id)
            .await?,
        EmailClaim::Taken(user_id.clone()),
        "an exclusive create must refuse the loser and name the winner"
    );
    assert_eq!(
        store.get_user(&other.user_id).await?,
        None,
        "losing the claim must leave no record behind"
    );

    // A disable is an ordinary whole-record write; the account keeps its claim.
    let disabled = User {
        status: UserStatus::Disabled,
        ..user.clone()
    };
    store.put_user(&disabled).await?;
    assert_eq!(store.get_user(&user_id).await?, Some(disabled));
    assert_eq!(
        store.lookup_user_by_email(email.as_str()).await?,
        Some(user_id.clone()),
        "a disabled account still holds its address"
    );

    // So is a retype, in both directions.
    let service = User {
        account_type: UserAccountType::Service,
        ..user.clone()
    };
    store.put_user(&service).await?;
    assert_eq!(store.get_user(&user_id).await?, Some(service.clone()));
    assert_eq!(store.list_users().await?, vec![service]);
    store.put_user(&user).await?;
    assert_eq!(store.get_user(&user_id).await?, Some(user.clone()));

    // Record first, then the claim: the order that makes every remaining key
    // inert in one write.
    store.delete_user(&user_id).await?;
    assert!(store.get_user(&user_id).await?.is_none());
    assert_eq!(
        store.lookup_user_by_email(email.as_str()).await?,
        Some(user_id),
        "the claim outlives the record until it is released"
    );
    store.release_user_email(email.as_str()).await?;
    assert!(store.lookup_user_by_email(email.as_str()).await?.is_none());
    assert!(store.list_users().await?.is_empty());

    // Both deletes are idempotent, which is what lets a partially failed
    // teardown be finished by running it again.
    store.delete_user(&other.user_id).await?;
    store.release_user_email(email.as_str()).await?;

    // The address is free again, so it can be re-claimed by a new account.
    assert_eq!(
        store
            .claim_user_email(email.as_str(), &other.user_id)
            .await?,
        EmailClaim::Claimed
    );
    Ok(())
}

/// The first sign-in mark every backend is held to: set, read back, cleared,
/// with the set and the clear idempotent and one account's mark no other's.
pub async fn assert_user_awaiting_sign_in_roundtrip(store: &dyn UserStore) -> anyhow::Result<()> {
    let (user_id, other) = (UserId::mint(), UserId::mint());
    assert!(
        !store.user_awaits_sign_in(&user_id).await?,
        "unmarked by default"
    );

    store.mark_user_awaiting_sign_in(&user_id).await?;
    store.mark_user_awaiting_sign_in(&user_id).await?;
    assert!(store.user_awaits_sign_in(&user_id).await?);
    assert!(
        !store.user_awaits_sign_in(&other).await?,
        "a mark names one account"
    );

    store.clear_user_awaiting_sign_in(&user_id).await?;
    store.clear_user_awaiting_sign_in(&user_id).await?;
    assert!(!store.user_awaits_sign_in(&user_id).await?);
    Ok(())
}

/// The first Clerk sign-in record every backend is held to: the first record
/// wins and a later one changes nothing, one account's is no other's, and the
/// delete is idempotent.
pub async fn assert_user_first_clerk_sign_in_roundtrip(
    store: &dyn UserStore,
) -> anyhow::Result<()> {
    let (user_id, other) = (UserId::mint(), UserId::mint());
    assert_eq!(store.get_user_first_clerk_sign_in(&user_id).await?, None);

    let at = jiff::Timestamp::from_second(1_800_000_000).context("a valid instant")?;
    let first = FirstClerkSignIn {
        at,
        prior_keys: vec![UserKeyId::try_new("userkey_0195c3e2a4f37b8c")?],
    };
    let later = FirstClerkSignIn {
        at: at + jiff::SignedDuration::from_hours(24),
        prior_keys: Vec::new(),
    };
    assert!(
        store
            .record_user_first_clerk_sign_in(&user_id, &first)
            .await?
    );
    assert!(
        !store
            .record_user_first_clerk_sign_in(&user_id, &later)
            .await?,
        "only the first sign-in records"
    );
    assert_eq!(
        store.get_user_first_clerk_sign_in(&user_id).await?,
        Some(first)
    );
    assert_eq!(
        store.get_user_first_clerk_sign_in(&other).await?,
        None,
        "a record names one account"
    );

    store.delete_user_first_clerk_sign_in(&user_id).await?;
    store.delete_user_first_clerk_sign_in(&user_id).await?;
    assert_eq!(store.get_user_first_clerk_sign_in(&user_id).await?, None);
    Ok(())
}

/// An account never appears in `list_clients`, the fleet the matcher narrows,
/// where it would be a job candidate. Assumes both stores share one backend.
pub async fn assert_users_are_not_clients(
    clients: &dyn ClientStore,
    users: &dyn UserStore,
    client: &Client,
) -> anyhow::Result<()> {
    use pipette_core::user::User;
    use pipette_plan_types::ContactEmail;

    let user = User::try_new(ContactEmail::try_new("op@example.com")?, Timestamp::now())?;
    users
        .claim_user_email(user.contact_email.as_str(), &user.user_id)
        .await?;
    users.put_user(&user).await?;
    clients.put_client(client).await?;

    let listed_clients = drain_clients(clients).await?.items;
    assert_eq!(
        listed_clients.len(),
        1,
        "an account must not join the fleet"
    );
    assert_eq!(
        listed_clients
            .first()
            .context("expected one client")?
            .client_id,
        client.client_id
    );
    assert_eq!(
        users.list_users().await?.len(),
        1,
        "a client must not appear in the account roster"
    );

    // Deleting one principal leaves the other standing.
    users.delete_user(&user.user_id).await?;
    assert_eq!(drain_clients(clients).await?.items.len(), 1);
    assert!(users.get_user(&user.user_id).await?.is_none());
    Ok(())
}

/// A stale `replace_client` neither revives a deleted record nor undoes an operator's edit.
pub async fn assert_client_replace_is_conditional(
    store: &dyn ClientStore,
    client: &Client,
) -> anyhow::Result<()> {
    use futures::StreamExt;

    use pipette_plan_types::NonEmptyTrimmedString;

    enum Between {
        Nothing,
        Deleted,
        Edited,
    }
    let with_details = |details: &str| -> anyhow::Result<Client> {
        Ok(Client {
            client_details: NonEmptyTrimmedString::try_new(details)?,
            ..client.clone()
        })
    };
    let updated = with_details("the device's edit")?;
    let edited = with_details("an operator's edit")?;
    let cases = [
        (Between::Nothing, true, Some(&updated)),
        (Between::Deleted, false, None),
        (Between::Edited, false, Some(&edited)),
    ];
    futures::stream::iter(cases)
        .map(anyhow::Ok)
        .try_for_each(|(between, replaced, stored)| {
            let updated = &updated;
            let edited = &edited;
            async move {
                store.put_client(client).await?;
                let read = store
                    .get_client(&client.client_id)
                    .await?
                    .context("the seeded record reads back")?;
                match between {
                    Between::Nothing => {}
                    Between::Deleted => store.delete_client(&client.client_id).await?,
                    Between::Edited => store.put_client(edited).await?,
                }
                anyhow::ensure!(store.replace_client(&read, updated).await? == replaced);
                anyhow::ensure!(store.get_client(&client.client_id).await?.as_ref() == stored);
                Ok(())
            }
        })
        .await
}

/// The `ClientStore` pre-auth surface, on a store with no keys or spent
/// markers: a rejection never spends the key, a single-use key grants exactly
/// once, and a multi-use consume mutates nothing.
pub async fn assert_client_preauth_store_roundtrip(store: &dyn ClientStore) -> anyhow::Result<()> {
    use pipette_core::client_permission::StoredClientPermission;
    use pipette_core::client_preauth::{ClientPreauthParams, ClientPreauthRejectionError, mint};
    use pipette_plan_types::ClientPermission;
    use pipette_plan_types::ClientPreauthUsage;
    use pipette_plan_types::NonEmptyTrimmedString;
    use pipette_plan_types::PermissionName;

    let now = Timestamp::now();
    let params = |usage, expires_at| ClientPreauthParams {
        usage,
        expires_at,
        default_tags: BTreeSet::new(),
        default_organization: None,
        default_owner: None,
        default_permissions: None,
        note: None,
    };

    // An unknown id is rejected before the spend, so it leaves nothing behind.
    let absent = ClientPreauthKeyId::try_new("deadbeefdeadbeef")?;
    assert_eq!(
        store
            .consume_client_preauth_key(&absent, &ClientPreauthSecret::new("nothing"))
            .await?,
        ClientPreauthConsumeOutcome::Rejected(ClientPreauthRejectionError::NotFound)
    );
    assert_eq!(store.get_client_preauth_key(&absent).await?, None);
    assert!(store.list_spent_client_preauth_markers().await?.is_empty());
    assert!(store.list_client_preauth_keys().await?.is_empty());

    // Every seedable field, plus a template name this binary does not define:
    // a backend that cannot read it back turns a valid registration into a 500.
    let mut minted = mint(
        ClientPreauthParams {
            default_tags: BTreeSet::from([Tag::try_new("lab-bench")?]),
            default_organization: Some(NonEmptyTrimmedString::try_new("seeded-org")?),
            default_owner: Some(pipette_plan_types::ClientOwner::Org {
                org_id: OrgId::mint(),
            }),
            default_permissions: Some(BTreeSet::from([ClientPermission::PerformWork])),
            note: Some(NonEmptyTrimmedString::try_new("shared contract")?),
            usage: ClientPreauthUsage::SingleUse,
            expires_at: Some(now + Duration::from_secs(3600)),
        },
        now,
    )?;
    minted
        .key
        .default_permissions
        .as_mut()
        .ok_or_else(|| anyhow::anyhow!("the template was minted with a set"))?
        .insert(StoredClientPermission::classify(PermissionName::try_new(
            "operate_centrifuge",
        )?));
    store.put_client_preauth_key(&minted.key).await?;

    let listed = store.list_client_preauth_keys().await?;
    let [read] = listed.as_slice() else {
        anyhow::bail!(
            "one minted key must list as one record, got {}",
            listed.len()
        );
    };
    // The whole record, so a later field and `created_at` (the `preauth list`
    // sort key) cannot go unasserted.
    assert_eq!(
        read, &minted.key,
        "a record must read back as minted, its unknown template name included"
    );

    let (key_id, secret) = minted
        .token
        .parse_parts()
        .ok_or_else(|| anyhow::anyhow!("the minted token must parse"))?;

    // A lookup reads the record back and spends nothing.
    assert_eq!(
        store.get_client_preauth_key(&key_id).await?.as_ref(),
        Some(&minted.key)
    );
    assert!(store.list_spent_client_preauth_markers().await?.is_empty());

    // A wrong secret does not spend the key: the marker is created only once
    // the secret verifies, so a non-holder cannot burn it.
    assert_eq!(
        store
            .consume_client_preauth_key(&key_id, &ClientPreauthSecret::new("wrong-secret"))
            .await?,
        ClientPreauthConsumeOutcome::Rejected(ClientPreauthRejectionError::BadSecret)
    );
    assert!(store.list_spent_client_preauth_markers().await?.is_empty());
    assert_eq!(store.list_client_preauth_keys().await?.len(), 1);

    // The grant is the record's, verbatim — this is what registration seeds.
    assert_eq!(
        store.consume_client_preauth_key(&key_id, &secret).await?,
        ClientPreauthConsumeOutcome::Granted(minted.key.grant())
    );

    // A spent key leaves the operator's listing, and the marker is what keeps
    // it spent.
    assert_eq!(
        store.list_spent_client_preauth_markers().await?,
        std::slice::from_ref(&key_id)
    );
    assert!(
        store.list_client_preauth_keys().await?.is_empty(),
        "a spent marker is not a key record"
    );
    assert_eq!(store.get_client_preauth_key(&key_id).await?, None);

    // Re-use reads as unknown: spent, revoked, and never-minted are one answer,
    // so the route is no enumeration oracle.
    assert_eq!(
        store.consume_client_preauth_key(&key_id, &secret).await?,
        ClientPreauthConsumeOutcome::Rejected(ClientPreauthRejectionError::NotFound)
    );

    // Consuming a multi-use key touches no storage — no marker, record intact —
    // which is why that path has no race to resolve.
    let multi = mint(params(ClientPreauthUsage::MultiUse, None), now)?;
    store.put_client_preauth_key(&multi.key).await?;
    let (multi_id, multi_secret) = multi
        .token
        .parse_parts()
        .ok_or_else(|| anyhow::anyhow!("the minted token must parse"))?;
    let granted = ClientPreauthConsumeOutcome::Granted(multi.key.grant());
    assert_eq!(
        store
            .consume_client_preauth_key(&multi_id, &multi_secret)
            .await?,
        granted
    );
    assert_eq!(
        store
            .consume_client_preauth_key(&multi_id, &multi_secret)
            .await?,
        granted,
        "a multi-use key must grant again"
    );
    assert_eq!(store.list_client_preauth_keys().await?.len(), 1);
    assert_eq!(
        store.list_spent_client_preauth_markers().await?,
        std::slice::from_ref(&key_id),
        "a multi-use consume must leave no marker"
    );

    // An expired key is rejected and not spent, so `prune` strands no marker
    // when it deletes the record.
    let expired = mint(
        params(
            ClientPreauthUsage::SingleUse,
            Some(now - Duration::from_secs(1)),
        ),
        now,
    )?;
    store.put_client_preauth_key(&expired.key).await?;
    let (expired_id, expired_secret) = expired
        .token
        .parse_parts()
        .ok_or_else(|| anyhow::anyhow!("the minted token must parse"))?;
    assert_eq!(
        store
            .consume_client_preauth_key(&expired_id, &expired_secret)
            .await?,
        ClientPreauthConsumeOutcome::Rejected(ClientPreauthRejectionError::Expired)
    );
    assert_eq!(
        store.list_spent_client_preauth_markers().await?,
        std::slice::from_ref(&key_id),
        "a rejected consume must leave no marker"
    );

    // Revoke is a delete and is idempotent, so `revoke` and `prune` may both
    // name one key. Only the key named goes.
    store.delete_client_preauth_key(&multi_id).await?;
    store.delete_client_preauth_key(&multi_id).await?;
    assert_eq!(
        store
            .list_client_preauth_keys()
            .await?
            .into_iter()
            .map(|key| key.key_id)
            .collect::<Vec<_>>(),
        [expired_id]
    );

    // So is dropping the marker a spend left, which `prune` does once the key
    // it spent has no record left to revive.
    store.delete_spent_client_preauth_marker(&key_id).await?;
    store.delete_spent_client_preauth_marker(&key_id).await?;
    assert!(store.list_spent_client_preauth_markers().await?.is_empty());
    Ok(())
}

/// [`TagStore`], for two distinct untagged clients with `a < b` (the reverse
/// lookup is sorted). `write_under_root` writes a key under the store root.
pub async fn assert_tag_store_roundtrip<F, Fut>(
    store: &dyn TagStore,
    a: &ClientId,
    b: &ClientId,
    write_under_root: F,
) -> anyhow::Result<()>
where
    F: Fn(String, Vec<u8>) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<()>>,
{
    let team = Tag::try_new("team-mobile")?;
    let east = Tag::try_new("us-east")?;

    store.add_client_tag(a, &team).await?;
    store.add_client_tag(a, &east).await?;
    store.add_client_tag(b, &team).await?;
    store.add_client_tag(a, &team).await?; // idempotent re-add
    // Padded strays would trim to `a`; the forward one names a tag `a` lacks,
    // which a reindex would grant.
    write_under_root(format!("tags-index/by-tag/{team}/ {a}"), Vec::new()).await?;
    write_under_root(format!("tags-index/by-client/ {a}/us-west"), Vec::new()).await?;
    write_under_root(format!("tags-index/by-tag/us-west/ {a}"), Vec::new()).await?;
    let mut forward = store.list_forward_tag_markers().await?;
    forward.sort();
    assert_eq!(
        forward,
        vec![
            (a.clone(), team.clone()),
            (a.clone(), east.clone()),
            (b.clone(), team.clone())
        ]
    );
    let mut reverse = store.list_reverse_tag_markers().await?;
    reverse.sort();
    assert_eq!(reverse, forward);

    // Reverse: tag -> clients (ascending by client_id).
    assert_eq!(
        store.list_client_ids_by_tag(&team).await?,
        vec![a.clone(), b.clone()]
    );
    assert_eq!(store.list_client_ids_by_tag(&east).await?, vec![a.clone()]);
    // Forward: client -> tags.
    assert_eq!(
        store.get_client_tags(a).await?,
        BTreeSet::from([team.clone(), east.clone()])
    );

    // Removing one membership drops it from both directions.
    store.remove_client_tag(a, &east).await?;
    assert!(store.list_client_ids_by_tag(&east).await?.is_empty());
    assert_eq!(
        store.get_client_tags(a).await?,
        BTreeSet::from([team.clone()])
    );

    // Deleting a client's tags clears it from both trees, and again is a no-op.
    store.delete_client_tags(b).await?;
    store.delete_client_tags(b).await?;
    assert_eq!(store.list_client_ids_by_tag(&team).await?, vec![a.clone()]);
    assert!(store.get_client_tags(b).await?.is_empty());

    // Unknown tag -> empty.
    assert!(
        store
            .list_client_ids_by_tag(&Tag::try_new("nope")?)
            .await?
            .is_empty()
    );
    Ok(())
}

/// The first write wins and a later one changes nothing: the synthetic-failure
/// path reads a refused write as proof a real submission owns the job. The
/// body is pinned too, since `AlreadyExists` after an overwrite would lose it.
pub async fn assert_exclusive_incoming_write(store: &dyn SubmissionStore) -> anyhow::Result<()> {
    let job_id = JobId::new_unchecked("job-exclusive");
    let first = serde_json::json!({ "job_id": "job-exclusive", "who": "first" });
    let second = serde_json::json!({ "job_id": "job-exclusive", "who": "second" });

    // A free key is created, and the body read back is the one written.
    assert_eq!(
        store.write_incoming_new(&job_id, &first).await?,
        CreateOutcome::Created
    );
    let record = store
        .get_submission(&job_id)
        .await?
        .context("expected the created body")?;
    assert_eq!(record.state, JobState::Incoming);
    assert_eq!(
        record.body.get("who").and_then(serde_json::Value::as_str),
        Some("first")
    );

    // A taken key is refused, twice, and the incumbent's body survives both.
    for _ in 0..2 {
        assert_eq!(
            store.write_incoming_new(&job_id, &second).await?,
            CreateOutcome::AlreadyExists
        );
        let record = store
            .get_submission(&job_id)
            .await?
            .context("expected the incumbent body")?;
        assert_eq!(
            record.body.get("who").and_then(serde_json::Value::as_str),
            Some("first")
        );
    }

    // The exclusion is per key, not global: a second job still creates. This is
    // what catches an impl that refuses whenever *any* body is in `incoming/`.
    let other = JobId::new_unchecked("job-exclusive-other");
    assert_eq!(
        store.write_incoming_new(&other, &first).await?,
        CreateOutcome::Created
    );

    // `write_incoming` keeps overwriting — the exclusion belongs to the new
    // method alone, and the client submission path depends on that.
    store.write_incoming(&job_id, &second).await?;
    let record = store
        .get_submission(&job_id)
        .await?
        .context("expected the overwritten body")?;
    assert_eq!(
        record.body.get("who").and_then(serde_json::Value::as_str),
        Some("second")
    );

    // Once the scorer archives the incumbent the key is free again, and a
    // queue-maintenance re-run must not mistake it for a live submitter.
    store.mark_processed(&job_id).await?;
    assert_eq!(
        store.write_incoming_new(&job_id, &first).await?,
        CreateOutcome::Created
    );

    Ok(())
}

/// A record in any of `find_job`'s four places is a record; a body only in
/// `unverified/` is not. The ids share a prefix, to catch prefix matching.
pub async fn assert_has_record_contract(store: &dyn SubmissionStore) -> anyhow::Result<()> {
    /// Where a case puts its job's body before the check.
    enum Place {
        Nowhere,
        Incoming,
        ToDo,
        Parked,
        ToFinalize,
        Processed,
        Unverified,
    }
    let body = |job_id: &JobId| serde_json::json!({ "job_id": job_id.as_str() });
    let cases = [
        ("job-has-record-none", Place::Nowhere, false),
        ("job-has-record-incoming", Place::Incoming, true),
        ("job-has-record-to-do", Place::ToDo, true),
        ("job-has-record-parked", Place::Parked, true),
        ("job-has-record-to-finalize", Place::ToFinalize, true),
        ("job-has-record-processed", Place::Processed, true),
        ("job-has-record-unverified", Place::Unverified, false),
    ];
    for (job_id, place, _) in &cases {
        let job_id = JobId::new_unchecked(*job_id);
        match place {
            Place::Nowhere => {}
            Place::Incoming => store.write_incoming(&job_id, &body(&job_id)).await?,
            Place::ToDo => {
                store
                    .enqueue(ScoreQueueStage::ToDo, &job_id, &body(&job_id))
                    .await?;
            }
            Place::Parked => {
                store
                    .enqueue(ScoreQueueStage::Parked, &job_id, &body(&job_id))
                    .await?;
            }
            Place::ToFinalize => {
                let payload = serde_json::json!({ "submission": body(&job_id), "score": {} });
                store
                    .enqueue(ScoreQueueStage::ToFinalize, &job_id, &payload)
                    .await?;
            }
            Place::Processed => store.write_processed(&job_id, &body(&job_id)).await?,
            Place::Unverified => {
                store
                    .write_unverified(&ClientId::try_new("ev1_held")?, &job_id, &body(&job_id))
                    .await?;
            }
        }
    }
    for (job_id, _, expected) in &cases {
        let found = store.has_record(&JobId::new_unchecked(*job_id)).await?;
        assert_eq!(found, *expected, "has_record({job_id})");
    }
    // `job-has-record` is a prefix of every key above, and has no record.
    assert!(
        !store
            .has_record(&JobId::new_unchecked("job-has-record"))
            .await?
    );
    Ok(())
}

/// One call reads every job's outcome from the top-level `message_type` (a
/// non-string reads as `Finished`; `processed/` wins over `incoming/`). Each
/// body nests a `failure` type and the ids share a prefix, to catch a backend
/// that reads past the top level or matches keys by prefix.
pub async fn assert_find_outcomes_contract(store: &dyn SubmissionStore) -> anyhow::Result<()> {
    /// Where a case puts its job's body before the read.
    enum Place {
        Nowhere,
        Incoming,
        ToDo,
        Parked,
        ToFinalize,
        Processed,
        Unverified,
    }
    let body = |job_id: &JobId, message_type: Option<serde_json::Value>| {
        let mut body = serde_json::json!({
            "job_id": job_id.as_str(),
            "transcript": [{ "message_type": "failure", "content": "a turn" }],
        });
        if let (Some(message_type), Some(fields)) = (message_type, body.as_object_mut()) {
            fields.insert("message_type".to_owned(), message_type);
        }
        body
    };
    let cases = [
        ("job-outcome-none", Place::Nowhere, None, None),
        (
            "job-outcome-incoming",
            Place::Incoming,
            Some("failure".into()),
            Some(SettledOutcome::Failed),
        ),
        (
            "job-outcome-to-do",
            Place::ToDo,
            Some("success".into()),
            Some(SettledOutcome::Finished),
        ),
        (
            "job-outcome-parked",
            Place::Parked,
            Some("success".into()),
            Some(SettledOutcome::Finished),
        ),
        (
            "job-outcome-to-finalize",
            Place::ToFinalize,
            Some("failure".into()),
            Some(SettledOutcome::Failed),
        ),
        (
            "job-outcome-processed",
            Place::Processed,
            Some("failure".into()),
            Some(SettledOutcome::Failed),
        ),
        (
            "job-outcome-processed-untagged",
            Place::Processed,
            None,
            Some(SettledOutcome::Finished),
        ),
        (
            "job-outcome-processed-numeric",
            Place::Processed,
            Some(serde_json::json!(1)),
            Some(SettledOutcome::Finished),
        ),
        (
            "job-outcome-unverified",
            Place::Unverified,
            Some("failure".into()),
            None,
        ),
    ];
    for (job_id, place, message_type, _) in &cases {
        let job_id = JobId::new_unchecked(*job_id);
        let body = body(&job_id, message_type.clone());
        match place {
            Place::Nowhere => {}
            Place::Incoming => store.write_incoming(&job_id, &body).await?,
            Place::ToDo => store.enqueue(ScoreQueueStage::ToDo, &job_id, &body).await?,
            Place::Parked => {
                store
                    .enqueue(ScoreQueueStage::Parked, &job_id, &body)
                    .await?;
            }
            Place::ToFinalize => {
                let payload = serde_json::json!({ "submission": body, "score": {} });
                store
                    .enqueue(ScoreQueueStage::ToFinalize, &job_id, &payload)
                    .await?;
            }
            Place::Processed => store.write_processed(&job_id, &body).await?,
            Place::Unverified => {
                store
                    .write_unverified(&ClientId::try_new("ev1_held")?, &job_id, &body)
                    .await?;
            }
        }
    }
    // `job-outcome` is a prefix of every key above, and has no record.
    let job_ids: Vec<JobId> = cases
        .iter()
        .map(|(job_id, ..)| JobId::new_unchecked(*job_id))
        .chain([JobId::new_unchecked("job-outcome")])
        .collect();
    let expected: HashMap<JobId, SettledOutcome> = cases
        .iter()
        .filter_map(|(job_id, _, _, outcome)| outcome.map(|o| (JobId::new_unchecked(*job_id), o)))
        .collect();
    assert_eq!(store.find_outcomes(&job_ids).await?, expected);
    assert!(store.find_outcomes(&[]).await?.is_empty());

    let twice = JobId::new_unchecked("job-outcome-twice");
    store
        .write_incoming(&twice, &body(&twice, Some("failure".into())))
        .await?;
    store
        .write_processed(&twice, &body(&twice, Some("success".into())))
        .await?;
    assert_eq!(
        store.find_outcomes(std::slice::from_ref(&twice)).await?,
        HashMap::from([(twice, SettledOutcome::Finished)]),
        "processed/ comes first"
    );

    let broken = JobId::new_unchecked("job-outcome-broken");
    store
        .enqueue(
            ScoreQueueStage::ToFinalize,
            &broken,
            &serde_json::json!({ "score": {} }),
        )
        .await?;
    let found = store.find_outcomes(&[broken]).await;
    assert!(found.is_err(), "{found:?}");
    Ok(())
}

/// One call reads every job's run: a finished one with the flags its device
/// held, a failed one with none. A resubmission in `incoming/` wins over the
/// older body in `processed/`. The ids share a prefix, to catch prefix matching.
pub async fn assert_find_runs_contract(store: &dyn SubmissionStore) -> anyhow::Result<()> {
    /// Where a case puts its job's body before the read.
    enum Place {
        Nowhere,
        Incoming,
        ToDo,
        Parked,
        ToFinalize,
        Processed,
        Unverified,
    }
    let success = |os: &str| {
        serde_json::json!({
            "message_type": "success",
            "device_os_name": os,
            "client_version": "2026.10.05-E925778",
        })
    };
    let failure = || {
        serde_json::json!({
            "message_type": "failure",
            "client_version": "2026.10.05-E925778",
        })
    };
    let finished = |os: &str| {
        RecordedRun::Finished(BTreeSet::from([
            "client_version:2026.10.05-e925778".to_owned(),
            format!("os:{os}"),
        ]))
    };
    let cases = [
        ("job-run-none", Place::Nowhere, success("Android"), None),
        (
            "job-run-incoming",
            Place::Incoming,
            failure(),
            Some(RecordedRun::Failed),
        ),
        (
            "job-run-to-do",
            Place::ToDo,
            success("Android"),
            Some(finished("android")),
        ),
        (
            "job-run-parked",
            Place::Parked,
            failure(),
            Some(RecordedRun::Failed),
        ),
        (
            "job-run-to-finalize",
            Place::ToFinalize,
            success("iOS"),
            Some(finished("ios")),
        ),
        (
            "job-run-processed",
            Place::Processed,
            success("Android"),
            Some(finished("android")),
        ),
        (
            "job-run-unverified",
            Place::Unverified,
            success("iOS"),
            None,
        ),
    ];
    for (job_id, place, body, _) in &cases {
        let job_id = JobId::new_unchecked(*job_id);
        match place {
            Place::Nowhere => {}
            Place::Incoming => store.write_incoming(&job_id, body).await?,
            Place::ToDo => store.enqueue(ScoreQueueStage::ToDo, &job_id, body).await?,
            Place::Parked => {
                store
                    .enqueue(ScoreQueueStage::Parked, &job_id, body)
                    .await?
            }
            Place::ToFinalize => {
                let payload = serde_json::json!({ "submission": body, "score": {} });
                store
                    .enqueue(ScoreQueueStage::ToFinalize, &job_id, &payload)
                    .await?;
            }
            Place::Processed => store.write_processed(&job_id, body).await?,
            Place::Unverified => {
                store
                    .write_unverified(&ClientId::try_new("ev1_held")?, &job_id, body)
                    .await?;
            }
        }
    }
    // `job-run` is a prefix of every key above, and has no record.
    let job_ids: Vec<JobId> = cases
        .iter()
        .map(|(job_id, ..)| JobId::new_unchecked(*job_id))
        .chain([JobId::new_unchecked("job-run")])
        .collect();
    let expected: HashMap<JobId, RecordedRun> = cases
        .iter()
        .filter_map(|(job_id, _, _, run)| Some((JobId::new_unchecked(*job_id), run.clone()?)))
        .collect();
    assert_eq!(store.find_runs(&job_ids).await?, expected);
    assert!(store.find_runs(&[]).await?.is_empty());

    let resubmitted = JobId::new_unchecked("job-run-resubmitted");
    store.write_processed(&resubmitted, &success("iOS")).await?;
    store.write_incoming(&resubmitted, &failure()).await?;
    assert_eq!(
        store.find_runs(std::slice::from_ref(&resubmitted)).await?,
        HashMap::from([(resubmitted, RecordedRun::Failed)]),
        "the resubmission in incoming/ wins"
    );
    Ok(())
}

/// One object per client per job, a rewrite replaces its own, and the ids share
/// a prefix to catch a backend listing by string prefix, not by directory.
pub async fn assert_runtime_output_roundtrip(store: &dyn SubmissionStore) -> anyhow::Result<()> {
    let job = JobId::new_unchecked("job-1");
    let other_job = JobId::new_unchecked("job-10");
    let a = ClientId::try_new("ev1_a")?;
    let b = ClientId::try_new("ev1_b")?;
    let output = |text: &str| RuntimeOutput {
        runtime_stderr: Some(text.to_owned()),
        ..RuntimeOutput::default()
    };
    let listed = |mut pairs: Vec<(ClientId, RuntimeOutput)>| {
        pairs.sort_by(|x, y| x.0.cmp(&y.0));
        pairs
    };

    assert!(store.list_runtime_output(&job).await?.is_empty());

    store
        .write_runtime_output(&job, &a, &output("a first"))
        .await?;
    store.write_runtime_output(&job, &b, &output("b")).await?;
    store
        .write_runtime_output(&other_job, &a, &output("other job"))
        .await?;
    assert_eq!(
        listed(store.list_runtime_output(&job).await?),
        vec![(a.clone(), output("a first")), (b.clone(), output("b"))]
    );

    store
        .write_runtime_output(&job, &a, &output("a again"))
        .await?;
    assert_eq!(
        listed(store.list_runtime_output(&job).await?),
        vec![(a.clone(), output("a again")), (b, output("b"))]
    );
    assert_eq!(
        store.list_runtime_output(&other_job).await?,
        vec![(a, output("other job"))]
    );
    Ok(())
}

/// `incoming/` and a queue stage page past their cursor, each id once in
/// ascending order, so a drain reaches the ids behind ones it cannot clear.
pub async fn assert_submission_listings_page(store: &dyn SubmissionStore) -> anyhow::Result<()> {
    let jobs: Vec<JobId> = (0..5)
        .map(|i| JobId::new_unchecked(format!("job-{i}")))
        .collect();
    let body = serde_json::json!({});
    futures::stream::iter(jobs.iter().map(anyhow::Ok))
        .try_for_each(|job| {
            let body = &body;
            async move {
                store.write_incoming(job, body).await?;
                store.enqueue(ScoreQueueStage::ToDo, job, body).await
            }
        })
        .await?;
    let page = NonZeroUsize::new(2).context("2 is non-zero")?;
    let drain = |stage: Option<ScoreQueueStage>| async move {
        let mut seen: Vec<JobId> = Vec::new();
        loop {
            let listed = match stage {
                Some(stage) => store.list_queue_after(stage, seen.last(), page).await?,
                None => store.list_incoming_after(seen.last(), page).await?,
            };
            let exhausted = listed.len() < page.get();
            seen.extend(listed);
            if exhausted {
                return anyhow::Ok(seen);
            }
        }
    };
    assert_eq!(drain(None).await?, jobs);
    assert_eq!(drain(Some(ScoreQueueStage::ToDo)).await?, jobs);
    Ok(())
}

/// A content key is claimed by exactly one caller, and every later write is
/// conditioned on the version read: a stale version changes nothing.
pub async fn assert_content_key_roundtrip(store: &dyn PlanStore) -> anyhow::Result<()> {
    let digest = "a".repeat(64);
    let other_digest = "b".repeat(64);
    let record = |n: u32| ContentKeyRecord {
        job_id: JobId::from_uuid(uuid::Uuid::from_u128(n.into())),
        plan_id: PlanId::from_uuid(uuid::Uuid::from_u128(n.into())),
        created_at: jiff::Timestamp::from_second(1_780_000_000 + i64::from(n))
            .unwrap_or_else(|_| jiff::Timestamp::now()),
    };

    // An unclaimed digest reads as absent, and lists as nothing.
    assert!(store.get_content_key(&digest).await?.is_none());
    assert!(store.list_content_keys().await?.is_empty());

    // The first claim wins; a second claim reads the winner's record back.
    assert!(matches!(
        store.create_content_key(&digest, &record(1)).await?,
        ContentKeyClaim::Created
    ));
    let ContentKeyClaim::AlreadyExists(incumbent, version) =
        store.create_content_key(&digest, &record(2)).await?
    else {
        anyhow::bail!("a second claim on one digest must not report Created");
    };
    assert_eq!(incumbent, record(1));

    // A read returns the same record, and a version a swap accepts.
    let (read, read_version) = store
        .get_content_key(&digest)
        .await?
        .ok_or_else(|| anyhow::anyhow!("claimed digest reads back"))?;
    assert_eq!(read, record(1));

    // The stale swap runs first, so the assertion below proves the record it
    // refused never reached the store.
    assert_eq!(
        store
            .replace_content_key(&other_digest, &read_version, &record(3))
            .await?,
        ContentKeyCas::Lost,
        "a swap against an absent record is lost"
    );
    assert_eq!(
        store
            .replace_content_key(&digest, &version, &record(4))
            .await?,
        ContentKeyCas::Applied
    );
    let (replaced, replaced_version) = store
        .get_content_key(&digest)
        .await?
        .ok_or_else(|| anyhow::anyhow!("replaced digest reads back"))?;
    assert_eq!(replaced, record(4));
    assert_eq!(
        store
            .replace_content_key(&digest, &read_version, &record(5))
            .await?,
        ContentKeyCas::Lost,
        "a swap presenting the superseded version must not land"
    );
    assert_eq!(
        store
            .get_content_key(&digest)
            .await?
            .map(|(record, _)| record),
        Some(record(4))
    );

    // The listing carries the digest, the record, and a usable version.
    let listed = store.list_content_keys().await?;
    assert_eq!(listed.len(), 1);
    let entry = listed.first().context("expected one content key")?;
    assert_eq!(entry.0, digest);
    assert_eq!(entry.1, record(4));

    // A delete is conditioned too: the superseded version is refused, the
    // current one collects the record, and a repeat delete finds nothing.
    assert_eq!(
        store.delete_content_key(&digest, &read_version).await?,
        ContentKeyCas::Lost
    );
    assert!(store.get_content_key(&digest).await?.is_some());
    assert_eq!(
        store.delete_content_key(&digest, &replaced_version).await?,
        ContentKeyCas::Applied
    );
    assert!(store.get_content_key(&digest).await?.is_none());
    assert_eq!(
        store.delete_content_key(&digest, &replaced_version).await?,
        ContentKeyCas::Lost
    );
    assert!(store.list_content_keys().await?.is_empty());

    // Concurrent claims resolve to one winner and every loser reads a
    // *complete* record: publishing the key before its bytes would fail a parse.
    let contested = "c".repeat(64);
    let claimants: Vec<ContentKeyRecord> = (10..18).map(record).collect();
    let outcomes = futures::future::join_all(
        claimants
            .iter()
            .map(|r| store.create_content_key(&contested, r)),
    )
    .await;
    let mut created = 0;
    for outcome in outcomes {
        match outcome? {
            ContentKeyClaim::Created => created += 1,
            ContentKeyClaim::AlreadyExists(seen, _) => assert!(
                claimants.contains(&seen),
                "a loser reads one claimant's complete record"
            ),
        }
    }
    assert_eq!(created, 1, "one digest admits one create");
    Ok(())
}

/// Membership reads both per job (teardown's last-member rule) and whole-tree
/// (one snapshot per maintenance run), and a marker's expiry suffix survives.
pub async fn assert_job_plan_marker_roundtrip(store: &dyn PlanStore) -> anyhow::Result<()> {
    let shared = JobId::from_uuid(uuid::Uuid::from_u128(1));
    let solo = JobId::from_uuid(uuid::Uuid::from_u128(2));
    let first = PlanId::from_uuid(uuid::Uuid::from_u128(10));
    let second = PlanId::from_uuid(uuid::Uuid::from_u128(11));
    let soon = ExpiresAt::At(jiff::Timestamp::from_second(1_780_000_000)?);

    // A job with no membership reads as empty rather than as an error.
    assert!(store.list_job_plan_markers(&shared).await?.is_empty());
    assert!(store.list_all_job_plan_markers().await?.is_empty());

    store.write_job_plan_marker(&shared, &first, soon).await?;
    // Each plan records its own expiry, so two members of one job can carry
    // different horizons.
    store
        .write_job_plan_marker(&shared, &second, ExpiresAt::Never)
        .await?;
    store
        .write_job_plan_marker(&solo, &first, ExpiresAt::Never)
        .await?;
    // Idempotent: re-writing a membership adds no second marker.
    store.write_job_plan_marker(&shared, &first, soon).await?;

    let mut members = store.list_job_plan_markers(&shared).await?;
    members.sort_by(|a, b| a.0.as_str().cmp(b.0.as_str()));
    assert_eq!(
        members,
        vec![(first.clone(), soon), (second.clone(), ExpiresAt::Never)]
    );
    assert_eq!(
        store.list_job_plan_markers(&solo).await?,
        vec![(first.clone(), ExpiresAt::Never)]
    );
    assert_eq!(store.list_all_job_plan_markers().await?.len(), 3);

    // Dropping one membership leaves the job's other members alone, and is
    // idempotent.
    store.delete_job_plan_marker(&shared, &first, soon).await?;
    store.delete_job_plan_marker(&shared, &first, soon).await?;
    assert_eq!(
        store.list_job_plan_markers(&shared).await?,
        vec![(second, ExpiresAt::Never)]
    );

    // The last membership going is what licenses teardown to retire a job.
    store
        .delete_job_plan_marker(&solo, &first, ExpiresAt::Never)
        .await?;
    assert!(store.list_job_plan_markers(&solo).await?.is_empty());
    assert_eq!(store.list_all_job_plan_markers().await?.len(), 1);
    Ok(())
}

/// A source reads back byte for byte and is write-once; one that names an
/// `auth_token` is refused and writes nothing.
pub async fn assert_plan_source_roundtrip(store: &dyn PlanStore) -> anyhow::Result<()> {
    let plan_id = PlanId::from_uuid(uuid::Uuid::from_u128(20));
    let other = PlanId::from_uuid(uuid::Uuid::from_u128(21));
    // Non-ASCII text and a comment: the stored bytes are the submitted ones,
    // not a re-serialization.
    let source = PlanSource::new(
        "# Ünïcode comment kept as written\nbenchmarks = [\"decode_throughput_512_100\"]\n"
            .to_string(),
    )?;
    let other_source = PlanSource::new("benchmarks = [\"other\"]\n".to_string())?;

    assert!(store.get_plan_source(&plan_id).await?.is_none());

    let gated = PlanSource::new(
        "models = [{ repo_name = \"r\", auth_token = \"hf_SECRET\" }]\n".to_string(),
    )?;
    let refused = store.put_plan_source(&plan_id, &gated).await;
    let message = format!(
        "{:#}",
        refused.err().context("a source with a token is refused")?
    );
    assert!(!message.contains("hf_SECRET"), "{message}");
    assert!(store.get_plan_source(&plan_id).await?.is_none());

    assert_eq!(
        store.put_plan_source(&plan_id, &source).await?,
        CreateOutcome::Created
    );
    assert_eq!(
        store.put_plan_source(&other, &other_source).await?,
        CreateOutcome::Created
    );
    let read = store
        .get_plan_source(&plan_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("the source reads back"))?;
    assert_eq!(read.text(), source.text());
    assert_eq!(read.sha256(), source.sha256());

    // A second put with different text is refused, and the first source stays.
    assert_eq!(
        store.put_plan_source(&plan_id, &other_source).await?,
        CreateOutcome::AlreadyExists
    );
    let read = store
        .get_plan_source(&plan_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("the first source reads back"))?;
    assert_eq!(read.text(), source.text());
    assert_eq!(read.sha256(), source.sha256());

    // A source lives beside `plans/`, never in it.
    let listed = store.list_plans(None, None, TEST_LIST_LIMIT).await?;
    assert!(listed.items.is_empty(), "a source listed as a manifest");
    assert!(
        listed.unreadable.is_empty(),
        "a source read as a bad manifest"
    );

    // Idempotent, and the other plan's source stays.
    store.delete_plan_source(&plan_id).await?;
    store.delete_plan_source(&plan_id).await?;
    assert!(store.get_plan_source(&plan_id).await?.is_none());
    assert_eq!(
        store
            .get_plan_source(&other)
            .await?
            .map(|s| s.sha256().clone()),
        Some(other_source.sha256().clone())
    );

    // A delete frees the key, so a put creates again.
    assert_eq!(
        store.put_plan_source(&plan_id, &other_source).await?,
        CreateOutcome::Created
    );
    Ok(())
}

/// A job source is write-once, reads back as the same JSON alone or in a batch,
/// and never appears as a manifest or a membership marker.
pub async fn assert_job_source_roundtrip(store: &dyn PlanStore) -> anyhow::Result<()> {
    let job_id = JobId::from_uuid(uuid::Uuid::from_u128(40));
    let other = JobId::from_uuid(uuid::Uuid::from_u128(41));
    let first = serde_json::json!({
        "job_id": job_id.as_str(),
        "expires_at": "20260801T000000Z",
        "spec": { "benchmark": "decode_throughput_512_100" },
    });
    let second = serde_json::json!({ "job_id": job_id.as_str(), "who": "second" });
    let other_body = serde_json::json!({ "job_id": other.as_str() });

    assert!(store.get_job_source(&job_id).await?.is_none());

    assert_eq!(
        store.put_job_source(&job_id, &first).await?,
        CreateOutcome::Created
    );
    assert_eq!(
        store.put_job_source(&other, &other_body).await?,
        CreateOutcome::Created
    );
    assert_eq!(store.get_job_source(&job_id).await?, Some(first.clone()));
    assert_eq!(
        store.get_job_source(&other).await?,
        Some(other_body.clone())
    );

    // Read together, each source comes back with its job, and an absent one has no entry.
    let absent = JobId::from_uuid(uuid::Uuid::from_u128(42));
    let mut both = store
        .get_job_sources(&[job_id.clone(), absent, other.clone()])
        .await?;
    both.items.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        both.items,
        vec![(job_id.clone(), first.clone()), (other.clone(), other_body)]
    );
    assert!(both.unreadable.is_empty());
    assert!(store.get_job_sources(&[]).await?.items.is_empty());

    // A second put with a different body is refused, and the first body stays.
    assert_eq!(
        store.put_job_source(&job_id, &second).await?,
        CreateOutcome::AlreadyExists
    );
    assert_eq!(store.get_job_source(&job_id).await?, Some(first));

    // A job source lives beside `plans/` and `job-plans/`, never in them.
    let listed = store.list_plans(None, None, TEST_LIST_LIMIT).await?;
    assert!(listed.items.is_empty(), "a job source listed as a manifest");
    assert!(
        listed.unreadable.is_empty(),
        "a job source read as a bad manifest"
    );
    assert!(store.list_all_job_plan_markers().await?.is_empty());
    Ok(())
}

/// A job's link listing names every plan that links it and only those; a link
/// is write-once and never appears as a manifest or a membership marker.
pub async fn assert_job_plan_link_roundtrip(store: &dyn PlanStore) -> anyhow::Result<()> {
    let shared = JobId::from_uuid(uuid::Uuid::from_u128(50));
    // A job id that `shared` prefixes, so a listing that drops the trailing
    // `/` names this job's links too.
    let prefixed = JobId::new_unchecked(format!("{shared}0"));
    let first = PlanId::from_uuid(uuid::Uuid::from_u128(60));
    let second = PlanId::from_uuid(uuid::Uuid::from_u128(61));

    // A job with no link reads as empty rather than as an error.
    assert!(store.list_job_plan_links(&shared).await?.is_empty());

    assert_eq!(
        store.put_job_plan_link(&shared, &first).await?,
        CreateOutcome::Created
    );
    assert_eq!(
        store.put_job_plan_link(&shared, &second).await?,
        CreateOutcome::Created
    );
    assert_eq!(
        store.put_job_plan_link(&prefixed, &first).await?,
        CreateOutcome::Created
    );
    // A retry adds no second link.
    assert_eq!(
        store.put_job_plan_link(&shared, &first).await?,
        CreateOutcome::AlreadyExists
    );

    let mut linked = store.list_job_plan_links(&shared).await?;
    linked.sort_by(|a, b| a.as_str().cmp(b.as_str()));
    assert_eq!(linked, vec![first.clone(), second.clone()]);
    assert_eq!(
        store.list_job_plan_links(&prefixed).await?,
        vec![first.clone()]
    );

    // Listed together, each job comes with its own plans, a repeated one once;
    // a job no plan links has no entry.
    let unlinked = JobId::from_uuid(uuid::Uuid::from_u128(51));
    let mut together = store
        .list_job_plan_links_of(&[shared.clone(), unlinked, prefixed.clone(), shared.clone()])
        .await?;
    together.sort_by(|a, b| a.0.as_str().cmp(b.0.as_str()));
    together
        .iter_mut()
        .for_each(|(_, plans)| plans.sort_by(|a, b| a.as_str().cmp(b.as_str())));
    assert_eq!(
        together,
        vec![
            (shared.clone(), vec![first.clone(), second.clone()]),
            (prefixed.clone(), vec![first.clone()]),
        ]
    );
    assert!(store.list_job_plan_links_of(&[]).await?.is_empty());

    // A link lives beside `plans/` and `job-plans/`, never in them.
    let listed = store.list_plans(None, None, TEST_LIST_LIMIT).await?;
    assert!(listed.items.is_empty(), "a link listed as a manifest");
    assert!(
        listed.unreadable.is_empty(),
        "a link read as a bad manifest"
    );
    assert!(store.list_all_job_plan_markers().await?.is_empty());
    Ok(())
}

/// Assert that each job in `job_ids` has a job source equal to its queued
/// `avail/` body, and a link to `plan_id` alone.
pub async fn assert_each_job_has_its_source_and_link(
    plans: &dyn PlanStore,
    todo: &dyn TodoStore,
    plan_id: &PlanId,
    job_ids: &[JobId],
) -> anyhow::Result<()> {
    for job_id in job_ids {
        let queued = todo
            .get_avail_by_job(job_id)
            .await?
            .with_context(|| format!("job {job_id} is queued"))?;
        assert_eq!(
            plans.get_job_source(job_id).await?,
            Some(queued),
            "the source of job {job_id} is its queued body"
        );
        assert_eq!(
            plans.list_job_plan_links(job_id).await?,
            vec![plan_id.clone()],
            "job {job_id} links its plan"
        );
    }
    Ok(())
}

/// How many job sources and job-to-plan links a `local_fs` `[storage]` root at
/// `data_dir` holds. A missing directory counts as empty.
pub fn local_fs_job_record_count(data_dir: &std::path::Path) -> usize {
    let entries = |dir: std::path::PathBuf| {
        std::fs::read_dir(dir)
            .into_iter()
            .flatten()
            .filter_map(|entry| entry.ok())
    };
    let sources = entries(data_dir.join("job-sources")).count();
    let links: usize = entries(data_dir.join("job-plan-links"))
        .map(|job| entries(job.path()).count())
        .sum();
    sources + links
}

/// Write `job_id`'s processed record in a `local_fs` root at `data_dir` as bytes
/// no read parses, so any read of the record fails.
pub fn local_fs_spoil_record(data_dir: &std::path::Path, job_id: &JobId) -> anyhow::Result<()> {
    let path = data_dir
        .join("submissions/processed")
        .join(format!("{job_id}.json.gz"));
    std::fs::write(&path, "not gzip").with_context(|| format!("writing {}", path.display()))
}

/// Delete `plan_id`'s manifest from a `local_fs` root at `data_dir` by hand:
/// no code path deletes a manifest.
pub fn local_fs_remove_plan(data_dir: &std::path::Path, plan_id: &PlanId) -> anyhow::Result<()> {
    let path = data_dir.join("plans").join(format!("{plan_id}.json"));
    std::fs::remove_file(&path).with_context(|| format!("removing {}", path.display()))
}

/// Splice `count` plans with no stored document and no job between `head` and
/// the plan that it supersedes. A plan filed as job bodies has no stored
/// document either. Return the ids of the spliced plans, oldest first.
pub async fn splice_without_document(
    plans: &dyn PlanStore,
    head: &PlanId,
    count: usize,
) -> anyhow::Result<Vec<PlanId>> {
    let head = plans.get_plan(head).await?.context("the head")?;
    let spliced: Vec<PlanId> = (0..count)
        .map(|_| PlanId::from_uuid(uuid::Uuid::now_v7()))
        .collect();
    let previous =
        std::iter::once(head.previous_plan_id.clone()).chain(spliced.iter().cloned().map(Some));
    for (plan_id, previous_plan_id) in spliced.iter().zip(previous) {
        plans
            .put_plan(&PlanManifest {
                plan_id: plan_id.clone(),
                previous_plan_id,
                source_sha256: None,
                submitted_sha256: None,
                job_ids: Vec::new(),
                content_keys: Default::default(),
                rerun_of: Default::default(),
                ..head.clone()
            })
            .await?;
    }
    if let Some(newest) = spliced.last() {
        plans
            .put_plan(&PlanManifest {
                previous_plan_id: Some(newest.clone()),
                ..head
            })
            .await?;
    }
    Ok(spliced)
}

/// Delete the job source of `job_id` from a `local_fs` `[storage]` root at
/// `data_dir`, as someone who deletes it from storage by hand.
pub fn local_fs_remove_job_source(
    data_dir: &std::path::Path,
    job_id: &JobId,
) -> anyhow::Result<()> {
    let path = data_dir.join("job-sources").join(format!("{job_id}.json"));
    std::fs::remove_file(&path).with_context(|| format!("removing {}", path.display()))
}

/// Delete the link from `job_id` to `plan_id` from a `local_fs` `[storage]`
/// root at `data_dir`, as someone who deletes it from storage by hand.
pub fn local_fs_remove_job_plan_link(
    data_dir: &std::path::Path,
    job_id: &JobId,
    plan_id: &PlanId,
) -> anyhow::Result<()> {
    let path = data_dir
        .join("job-plan-links")
        .join(job_id.as_str())
        .join(plan_id.as_str());
    std::fs::remove_file(&path).with_context(|| format!("removing {}", path.display()))
}

/// A pending-source marker lists with a modification time the sweep's age gate
/// can read, and its write and delete are idempotent.
pub async fn assert_pending_source_marker_roundtrip(store: &dyn PlanStore) -> anyhow::Result<()> {
    let first = PlanId::from_uuid(uuid::Uuid::from_u128(30));
    let second = PlanId::from_uuid(uuid::Uuid::from_u128(31));
    let before = jiff::Timestamp::now() - jiff::SignedDuration::from_mins(1);

    assert!(store.list_pending_source_markers().await?.is_empty());

    store.write_pending_source_marker(&first).await?;
    store.write_pending_source_marker(&first).await?;
    store.write_pending_source_marker(&second).await?;
    let mut markers = store.list_pending_source_markers().await?;
    markers.sort_by(|a, b| a.plan_id.as_str().cmp(b.plan_id.as_str()));
    assert_eq!(
        markers
            .iter()
            .map(|m| m.plan_id.clone())
            .collect::<Vec<_>>(),
        vec![first.clone(), second.clone()]
    );
    assert!(
        markers.iter().all(|m| m.written_at > before),
        "each marker carries the time it was written: {markers:?}"
    );

    store.delete_pending_source_marker(&first).await?;
    store.delete_pending_source_marker(&first).await?;
    assert_eq!(
        store
            .list_pending_source_markers()
            .await?
            .into_iter()
            .map(|m| m.plan_id)
            .collect::<Vec<_>>(),
        vec![second]
    );
    Ok(())
}

/// Finish `job_id` as a client does: its result recorded, and its queue
/// entry gone.
pub async fn finish_job(
    submissions: &dyn SubmissionStore,
    todo: &dyn TodoStore,
    job_id: &JobId,
) -> anyhow::Result<()> {
    finish_job_as(
        submissions,
        todo,
        job_id,
        &serde_json::json!({"job_id": job_id.as_str()}),
    )
    .await
}

async fn finish_job_as(
    submissions: &dyn SubmissionStore,
    todo: &dyn TodoStore,
    job_id: &JobId,
    record: &serde_json::Value,
) -> anyhow::Result<()> {
    submissions.write_processed(job_id, record).await?;
    todo.delete_avail_by_job(job_id).await
}

/// A recorded success of `benchmark_type` for `job_id`, as a client submits it
/// and the server stores it. An `eval` one holds completions to score again.
pub fn success_record(job_id: &JobId, benchmark_type: &str) -> serde_json::Value {
    serde_json::json!({
        "message_type": "success",
        "benchmark_type": benchmark_type,
        "benchmark_id": "eval_test",
        "client_id": "ev1_test",
        "job_id": job_id.as_str(),
        "submitted_at": "2026-05-29T14:49:43Z",
        "device_name": "MacBook Pro",
        "device_form_factor": "laptop",
        "device_os_name": "macOS",
        "device_os_version": "26",
        "device_chip_model": "Apple M5",
        "device_ram_bytes": 51_539_607_552_i64,
        "model_name": "m",
        "model_quant": "Q5_K_M",
        "runtime_name": "rt",
        "runtime_version": "v1",
        "completions": [{"id": "s1", "completion": "@@@@"}],
        "requested_model_flags": "{}",
    })
}

/// [`finish_job`] with a [`success_record`] of `benchmark_type`.
pub async fn finish_job_with_success(
    submissions: &dyn SubmissionStore,
    todo: &dyn TodoStore,
    job_id: &JobId,
    benchmark_type: &str,
) -> anyhow::Result<()> {
    finish_job_as(
        submissions,
        todo,
        job_id,
        &success_record(job_id, benchmark_type),
    )
    .await
}

/// [`finish_job_with_success`] whose record names the client `build` it ran
/// on, or none.
pub async fn finish_job_with_success_on_build(
    submissions: &dyn SubmissionStore,
    todo: &dyn TodoStore,
    job_id: &JobId,
    benchmark_type: &str,
    build: Option<&str>,
) -> anyhow::Result<()> {
    let mut record = success_record(job_id, benchmark_type);
    if let (Some(fields), Some(build)) = (record.as_object_mut(), build) {
        fields.insert("client_version".into(), build.into());
    }
    finish_job_as(submissions, todo, job_id, &record).await
}

/// [`finish_job`] with a recorded failure, which holds no completions.
pub async fn finish_job_with_failure(
    submissions: &dyn SubmissionStore,
    todo: &dyn TodoStore,
    job_id: &JobId,
) -> anyhow::Result<()> {
    finish_job_as(
        submissions,
        todo,
        job_id,
        &serde_json::json!({"job_id": job_id.as_str(), "message_type": "failure"}),
    )
    .await
}

/// The blob every vault contract test reads back. Small, because what is under
/// test is the keyspace split and not the streaming.
pub const VAULT_BLOB: &[u8] = b"private weights, not really";

/// What [`VAULT_BLOB`] hashes to.
pub fn vault_blob_sha256() -> anyhow::Result<Sha256> {
    Ok(Sha256::try_new(hex::encode(sha2::Sha256::digest(
        VAULT_BLOB,
    )))?)
}

/// `bytes` as a body arrives: a few bytes at a time, so a store is held to
/// joining chunks rather than taking the body whole.
pub fn blob_body(bytes: &'static [u8]) -> BlobBody {
    let chunks: Vec<anyhow::Result<bytes::Bytes>> = bytes
        .chunks(5)
        .map(|chunk| Ok(bytes::Bytes::from_static(chunk)))
        .collect();
    Box::pin(futures::stream::iter(chunks))
}

/// What [`cut_off_blob_body`] delivers before it fails.
pub const CUT_OFF_BYTES: &[u8] = b"private";

/// A body that delivers [`CUT_OFF_BYTES`] and then fails, as a dropped
/// connection does.
pub fn cut_off_blob_body() -> BlobBody {
    Box::pin(futures::stream::iter([
        Ok(bytes::Bytes::from_static(CUT_OFF_BYTES)),
        Err(anyhow::anyhow!("the connection dropped")),
    ]))
}

/// A blob limit of exactly the length of [`VAULT_BLOB`].
pub fn vault_blob_limit() -> anyhow::Result<NonZeroU64> {
    NonZeroU64::new(VAULT_BLOB.len() as u64).context("the test blob is not empty")
}

/// Every byte of `body`, joined.
async fn read_all(body: ArtifactBody) -> anyhow::Result<Vec<u8>> {
    body.stream
        .try_fold(Vec::new(), |mut acc, chunk| async move {
            acc.extend_from_slice(&chunk);
            Ok(acc)
        })
        .await
}

/// A record over [`VAULT_BLOB`], uploaded as a `gguf_text` model by a fresh
/// organization. Its blob is not written: that is the caller's.
pub fn a_vault_resource() -> anyhow::Result<VaultResource> {
    vault_resource_for(
        VaultOwner::Org {
            org_id: OrgId::mint(),
        },
        vault_blob_sha256()?,
        VAULT_BLOB.len() as u64,
    )
}

/// The records of `owner`'s upload of `artifact` under `name`, each file of
/// 4096 bytes. Their blobs are not written: that is the caller's.
pub fn a_vault_upload(
    name: &str,
    owner: VaultOwner,
    artifact: serde_json::Value,
) -> anyhow::Result<Vec<VaultResource>> {
    let artifact: VaultArtifact<VaultUploadFile> = serde_json::from_value(artifact)?;
    Ok(VaultResource::from_upload(
        NonEmptyTrimmedString::try_new(name)?,
        owner,
        artifact.map(|_, file| FoundBlob { file, bytes: 4096 }),
        Timestamp::now(),
    )?)
}

/// The record of a llama.cpp build that a fresh organization uploaded as
/// `acme llama.cpp build`.
pub fn a_vault_runtime() -> anyhow::Result<VaultResource> {
    a_vault_upload(
        "acme llama.cpp build",
        VaultOwner::Org {
            org_id: OrgId::mint(),
        },
        serde_json::json!({
            "type": "llamacpp_cli_stock_tools",
            "flavor": "macos-arm64",
            "archive": {
                "filename": "llama-b1234-bin-macos-arm64.tar.gz",
                "sha256": "e".repeat(64),
            },
        }),
    )?
    .pop()
    .context("an upload of one file makes one record")
}

/// The model and mmproj records of a `gguf_vision` model that a fresh
/// organization uploaded as `acme LFM2-VL-3B q4`.
pub fn a_vision_upload() -> anyhow::Result<Vec<VaultResource>> {
    a_vault_upload(
        "acme LFM2-VL-3B q4",
        VaultOwner::Org {
            org_id: OrgId::mint(),
        },
        serde_json::json!({
            "type": "gguf_vision",
            "model": {"filename": "LFM2-VL-3B-Q4_K_M.gguf", "sha256": "a".repeat(64)},
            "mmproj": {"filename": "mmproj-LFM2-VL-3B-F16.gguf", "sha256": "b".repeat(64)},
        }),
    )
}

/// The origin of one gguf file mgmt imported from HuggingFace, displayed as
/// `LiquidAI/LFM2-700M-GGUF@aaaa…aaaa:LFM2-700M-Q4_0.gguf`.
pub fn a_huggingface_origin() -> anyhow::Result<VaultOrigin> {
    Ok(serde_json::from_value(serde_json::json!({
        "source": "huggingface",
        "org": "LiquidAI",
        "repo_name": "LFM2-700M-GGUF",
        "commit": "a".repeat(40),
        "path": "LFM2-700M-Q4_0.gguf",
    }))?)
}

/// `owner`'s record over one file of `bytes` hashing to `sha256`, uploaded as a
/// `gguf_text` model. Its blob is not written: that is the caller's.
pub fn vault_resource_for(
    owner: VaultOwner,
    sha256: Sha256,
    bytes: u64,
) -> anyhow::Result<VaultResource> {
    let artifact: VaultArtifact<VaultUploadFile> = serde_json::from_value(serde_json::json!({
        "type": "gguf_text",
        "model": {"filename": "private-checkpoint.gguf", "sha256": sha256},
    }))?;
    VaultResource::from_upload(
        NonEmptyTrimmedString::try_new("private checkpoint")?,
        owner,
        artifact.map(|_, file| FoundBlob { file, bytes }),
        Timestamp::now(),
    )?
    .pop()
    .context("an upload of one file makes one record")
}

/// A private entry for the catalog contract, distinct from anything the
/// shipped examples carry.
pub fn an_org_benchmark() -> anyhow::Result<Benchmark> {
    Benchmark::from_def(BenchmarkDefinition::PrefillThroughput(
        PrefillThroughputBenchmark {
            benchmark_id: BenchmarkId::try_new("prefill_throughput_acme_4096")?,
            parameter_prefill_tokens: NonNegativeCount::try_new(4096)?,
            parameter_batch_size: BatchSize::try_new(2)?,
        },
    ))
}

/// The per-organization catalog: empty rather than an error when nothing is
/// written, entries marked as the organization's and invisible to another.
pub async fn assert_org_catalog_store_roundtrip(store: &dyn CatalogStore) -> anyhow::Result<()> {
    let acme = OrgId::mint();
    let labs = OrgId::mint();
    let entry = an_org_benchmark()?;
    let id = entry.benchmark_id().clone();

    assert!(store.load_org_catalog(&acme).await?.is_empty());
    assert!(store.get_org_benchmark(&acme, &id).await?.is_none());

    store.put_org_benchmark(&acme, &entry).await?;
    let expected = entry.clone().private_to(acme.clone());
    assert_eq!(
        store.get_org_benchmark(&acme, &id).await?,
        Some(expected.clone()),
        "the entry must survive the store whole, and come back as the organization's"
    );
    let catalog = store.load_org_catalog(&acme).await?;
    assert_eq!(catalog.len(), 1);
    assert_eq!(catalog.get(&id), Some(&expected));

    // Another organization's catalog is another keyspace.
    assert!(store.load_org_catalog(&labs).await?.is_empty());
    assert!(store.get_org_benchmark(&labs, &id).await?.is_none());

    // A put under the same id replaces.
    let replaced = Benchmark::from_def(BenchmarkDefinition::PrefillThroughput(
        PrefillThroughputBenchmark {
            benchmark_id: id.clone(),
            parameter_prefill_tokens: NonNegativeCount::try_new(8192)?,
            parameter_batch_size: BatchSize::one(),
        },
    ))?;
    store.put_org_benchmark(&acme, &replaced).await?;
    assert_eq!(
        store.get_org_benchmark(&acme, &id).await?,
        Some(replaced.private_to(acme.clone()))
    );

    store.delete_org_benchmark(&acme, &id).await?;
    assert!(store.get_org_benchmark(&acme, &id).await?.is_none());
    assert!(store.load_org_catalog(&acme).await?.is_empty());
    store.delete_org_benchmark(&acme, &id).await?;
    Ok(())
}

/// One organization's listing is sorted by id, matches
/// [`CatalogStore::list_benchmark_ids_of`], and reports an unparsable entry as
/// the [`UnreadableObjectError`] a read by id fails with. `write_raw` writes
/// `{org_id}/{benchmark_id}` past [`CatalogStore::put_org_benchmark`]'s parse.
pub async fn assert_org_benchmark_listing<F, Fut>(
    store: &dyn CatalogStore,
    write_raw: F,
) -> anyhow::Result<()>
where
    F: Fn(OrgId, &'static str, &'static str) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<()>>,
{
    let acme = OrgId::mint();
    let labs = OrgId::mint();
    assert!(store.list_org_benchmarks(&acme).await?.is_empty());

    // Written out of id order, so the order below is the listing's own.
    let late = an_org_benchmark()?;
    let early = Benchmark::from_def(BenchmarkDefinition::PrefillThroughput(
        PrefillThroughputBenchmark {
            benchmark_id: BenchmarkId::try_new("prefill_throughput_acme_1024")?,
            parameter_prefill_tokens: NonNegativeCount::try_new(1024)?,
            parameter_batch_size: BatchSize::one(),
        },
    ))?;
    store.put_org_benchmark(&acme, &late).await?;
    store.put_org_benchmark(&acme, &early).await?;
    write_raw(acme.clone(), "broken", "benchmark_type = \"nope\"").await?;
    store.put_org_benchmark(&labs, &late).await?;

    let listed = store.list_org_benchmarks(&acme).await?;
    let ids: Vec<&str> = listed.iter().map(|(id, _)| id.as_str()).collect();
    let kept = [
        "broken",
        "prefill_throughput_acme_1024",
        "prefill_throughput_acme_4096",
    ];
    assert_eq!(ids, kept);
    let by_key = store.list_benchmark_ids_of(&acme).await?;
    assert_eq!(
        by_key.iter().map(BenchmarkId::as_str).collect::<Vec<_>>(),
        kept,
        "the ids are the listing's, the unparseable one too"
    );
    for (benchmark_id, entry) in &listed {
        let read = store.get_org_benchmark(&acme, benchmark_id).await;
        match (entry, read) {
            (Ok(listed), Ok(Some(read))) => assert_eq!(listed, &read),
            (Err(listed), Err(read)) => {
                let read = read
                    .downcast::<UnreadableObjectError>()
                    .map_err(|e| e.context("a read by id fails with no UnreadableObjectError"))?;
                assert_eq!((&listed.key, &listed.reason), (&read.key, &read.reason));
            }
            (entry, read) => anyhow::bail!("{benchmark_id}: listed {entry:?}, read {read:?}"),
        }
    }
    assert_eq!(
        listed.get(1).and_then(|(_, entry)| entry.as_ref().ok()),
        Some(&early.private_to(acme.clone())),
        "a listed entry comes back as the organization's"
    );

    assert!(
        store
            .list_benchmark_ids_of(&OrgId::mint())
            .await?
            .is_empty()
    );
    let labs_listed = store.list_org_benchmarks(&labs).await?;
    assert_eq!(labs_listed.len(), 1);
    assert_eq!(
        labs_listed.first().map(|(id, _)| id),
        Some(late.benchmark_id())
    );
    Ok(())
}

/// The cross-organization listing every backend is held to: empty before
/// anything is written, then every organization's ids and nothing from the
/// public catalog. `store` must start with no private entries.
pub async fn assert_org_benchmark_ids_span_every_org(
    store: &dyn CatalogStore,
) -> anyhow::Result<()> {
    assert!(store.list_org_benchmark_ids().await?.is_empty());

    let acme = OrgId::mint();
    let labs = OrgId::mint();
    let entry = an_org_benchmark()?;
    let other = Benchmark::from_def(BenchmarkDefinition::PrefillThroughput(
        PrefillThroughputBenchmark {
            benchmark_id: BenchmarkId::try_new("prefill_throughput_labs_512")?,
            parameter_prefill_tokens: NonNegativeCount::try_new(512)?,
            parameter_batch_size: BatchSize::one(),
        },
    ))?;
    store.put_org_benchmark(&acme, &entry).await?;
    store.put_org_benchmark(&labs, &entry).await?;
    store.put_org_benchmark(&labs, &other).await?;

    let mut listed = store.list_org_benchmark_ids().await?;
    listed.sort();
    let mut expected = vec![
        (acme.clone(), entry.benchmark_id().clone()),
        (labs.clone(), entry.benchmark_id().clone()),
        (labs.clone(), other.benchmark_id().clone()),
    ];
    expected.sort();
    assert_eq!(listed, expected);

    store
        .delete_org_benchmark(&labs, entry.benchmark_id())
        .await?;
    assert_eq!(store.list_org_benchmark_ids().await?.len(), 2);
    Ok(())
}

/// A blob is written only whole and only as its digest says, and the blob half
/// answers separately from the record half, which is what the split is for.
pub async fn assert_vault_store_roundtrip(store: &dyn VaultStore) -> anyhow::Result<()> {
    let resource = a_vault_resource()?;
    let resource_id = resource.resource_id.clone();
    let key = resource.object_key.clone();
    let sha256 = vault_blob_sha256()?;
    let len = VAULT_BLOB.len() as u64;

    assert!(store.get_resource(&resource_id).await?.is_none());
    assert!(drain_vault_resources(store).await?.items.is_empty());
    assert_eq!(store.stat_blob(&key).await?, None);

    // Bytes that hash to anything else are not kept, and neither is a body
    // that fails midway: a reader never sees a blob other than its digest says.
    assert_eq!(
        store
            .put_blob(&key, &sha256, blob_body(b"other weights"))
            .await?,
        BlobWrite::Mismatch {
            actual: Sha256::try_new(hex::encode(sha2::Sha256::digest(b"other weights")))?,
            bytes: 13,
        }
    );
    assert_eq!(
        store.stat_blob(&key).await?,
        None,
        "a mismatch writes nothing"
    );
    assert!(
        store
            .put_blob(&key, &sha256, cut_off_blob_body())
            .await
            .is_err()
    );
    assert_eq!(
        store.stat_blob(&key).await?,
        None,
        "a cut-off body writes nothing"
    );

    assert_eq!(
        store.put_blob(&key, &sha256, blob_body(VAULT_BLOB)).await?,
        BlobWrite::Stored { bytes: len }
    );
    assert_eq!(
        store.stat_blob(&key).await?,
        Some(len),
        "a blob is readable before any record names it"
    );
    // It is listed with its size and a write time, under the key it was put at.
    let listed = store.list_blobs().await?;
    let [blob] = listed.as_slice() else {
        anyhow::bail!("one blob was written: {listed:?}");
    };
    assert_eq!((&blob.key, blob.bytes), (&key, len));
    assert!(
        Timestamp::now()
            .duration_since(blob.modified)
            .as_mins()
            .abs()
            < 5
    );
    // Writing the same bytes again is harmless: the key says what they are.
    assert_eq!(
        store.put_blob(&key, &sha256, blob_body(VAULT_BLOB)).await?,
        BlobWrite::Stored { bytes: len }
    );

    store.put_resource(&resource).await?;
    assert_eq!(
        store.get_resource(&resource_id).await?,
        Some(resource.clone()),
        "the record must survive the store whole"
    );

    // A second record, so the listing pages and orders by creation. It
    // carries an origin, which the store keeps whole too.
    let second = VaultResource {
        origin: Some(a_huggingface_origin()?),
        ..a_vault_resource()?
    };
    store.put_resource(&second).await?;
    assert_eq!(
        store.get_resource(&second.resource_id).await?,
        Some(second.clone()),
        "a record with an origin must survive the store whole"
    );
    // Read together, the records asked for come back whole, a repeated one
    // once, and an absent one has no entry.
    let mut together = store
        .get_resources(&[
            second.resource_id.clone(),
            VaultResourceId::mint(),
            resource_id.clone(),
            second.resource_id.clone(),
        ])
        .await?;
    together.sort_by(|a, b| a.resource_id.as_str().cmp(b.resource_id.as_str()));
    let mut both = vec![resource.clone(), second.clone()];
    both.sort_by(|a, b| a.resource_id.as_str().cmp(b.resource_id.as_str()));
    assert_eq!(together, both);
    assert!(store.get_resources(&[]).await?.is_empty());
    let page = store.list_resources(None, nonzero_usize(1)).await?;
    assert_eq!(page.items.len(), 1);
    assert_eq!(
        page.items
            .first()
            .context("expected one resource")?
            .resource_id,
        resource_id,
        "creation order"
    );
    let rest = store
        .list_resources(page.resume_after.as_ref(), nonzero_usize(10))
        .await?;
    assert_eq!(rest.items.len(), 1);
    assert_eq!(
        rest.items
            .first()
            .context("expected one resource")?
            .resource_id,
        second.resource_id
    );

    // One owner's records, in the same order, and nobody else's.
    let later = vault_resource_for(resource.owner.clone(), vault_blob_sha256()?, len)?;
    store.put_resource(&later).await?;
    let ids = |listing: pipette_store::VaultResourceListing| -> Vec<VaultResourceId> {
        listing
            .items
            .into_iter()
            .map(|resource| resource.resource_id)
            .collect()
    };
    assert_eq!(
        ids(store.list_resources_of(&resource.owner).await?),
        [resource_id.clone(), later.resource_id.clone()]
    );
    assert_eq!(
        ids(store.list_resources_of(&second.owner).await?),
        std::slice::from_ref(&second.resource_id)
    );
    store.delete_resource(&later.resource_id).await?;
    assert_eq!(
        ids(store.list_resources_of(&resource.owner).await?),
        std::slice::from_ref(&resource_id)
    );

    // The bytes, streamed whole.
    let body = store
        .open_blob(&key, 0)
        .await?
        .ok_or_else(|| anyhow::anyhow!("the blob the record names is missing"))?;
    assert_eq!(body.bytes, len);
    assert_eq!(read_all(body).await?, VAULT_BLOB);

    // The bytes from an offset to the end, with the length of that tail.
    let tail = VAULT_BLOB
        .get(4..)
        .context("the test blob is longer than the offset")?;
    let body = store
        .open_blob(&key, 4)
        .await?
        .ok_or_else(|| anyhow::anyhow!("the blob the record names is missing"))?;
    assert_eq!(body.bytes, len - 4);
    assert_eq!(read_all(body).await?, tail);

    // A blob nobody uploaded reads as absent through both halves, rather than
    // erroring.
    let missing = second.object_key.clone();
    assert_eq!(store.stat_blob(&missing).await?, None);
    assert!(store.open_blob(&missing, 0).await?.is_none());

    // The delete takes the record and leaves the bytes, which another record
    // may still name.
    store.delete_resource(&resource_id).await?;
    assert!(store.get_resource(&resource_id).await?.is_none());
    assert_eq!(
        store.stat_blob(&key).await?,
        Some(len),
        "deleting a record must not reach the blob it named"
    );
    store.delete_resource(&resource_id).await?;

    // The blob goes only by its own delete, which is idempotent.
    store.delete_blob(&key).await?;
    assert_eq!(store.stat_blob(&key).await?, None);
    assert!(store.open_blob(&key, 0).await?.is_none());
    assert!(store.list_blobs().await?.is_empty());
    store.delete_blob(&key).await?;
    Ok(())
}

/// The store digests the bytes as they stream and keys the blob by owner and
/// digest; a body over the limit, or one that fails midway, writes nothing.
pub async fn assert_vault_staged_write(store: &dyn VaultStore) -> anyhow::Result<()> {
    let owner = VaultOwner::Org {
        org_id: OrgId::mint(),
    };
    let sha256 = vault_blob_sha256()?;
    let len = VAULT_BLOB.len() as u64;
    let key = pipette_core::vault::blob_key(&owner, &sha256)?;
    let limit = vault_blob_limit()?;

    // One byte too many is refused, and leaves nothing at the key.
    let tight = NonZeroU64::new(len - 1).context("the test blob is longer than one byte")?;
    assert_eq!(
        store
            .put_staged_blob(&owner, blob_body(VAULT_BLOB), tight)
            .await?,
        StagedWrite::TooLarge { limit: tight }
    );
    assert_eq!(
        store.stat_blob(&key).await?,
        None,
        "an oversized body writes nothing"
    );

    // A store that kept the cut-off bytes would key them by their own digest.
    let cut_off_key = pipette_core::vault::blob_key(
        &owner,
        &Sha256::try_new(hex::encode(sha2::Sha256::digest(CUT_OFF_BYTES)))?,
    )?;
    assert!(
        store
            .put_staged_blob(&owner, cut_off_blob_body(), limit)
            .await
            .is_err()
    );
    assert_eq!(
        store.stat_blob(&cut_off_key).await?,
        None,
        "a cut-off body writes nothing"
    );

    // A body exactly at the limit is kept, at the key of its digest.
    let stored = StagedWrite::Stored {
        sha256: sha256.clone(),
        bytes: len,
        key: key.clone(),
    };
    assert_eq!(
        store
            .put_staged_blob(&owner, blob_body(VAULT_BLOB), limit)
            .await?,
        stored
    );
    assert_eq!(store.stat_blob(&key).await?, Some(len));
    let body = store
        .open_blob(&key, 0)
        .await?
        .context("the staged blob is missing")?;
    assert_eq!(read_all(body).await?, VAULT_BLOB);

    // The same bytes again find the blob already in place.
    assert_eq!(
        store
            .put_staged_blob(&owner, blob_body(VAULT_BLOB), limit)
            .await?,
        stored
    );
    assert_eq!(store.stat_blob(&key).await?, Some(len));
    Ok(())
}

/// Each staged write logs one promote event. Not `async`: [`capture_logs`]
/// runs `store` on a runtime of its own.
pub fn assert_vault_staged_write_logs_once(store: &dyn VaultStore) -> anyhow::Result<()> {
    let (written, logs) = capture_logs(|runtime| {
        runtime.block_on(async {
            let owner = a_vault_resource()?.owner;
            for _ in 0..2 {
                store
                    .put_staged_blob(&owner, blob_body(VAULT_BLOB), vault_blob_limit()?)
                    .await?;
            }
            anyhow::Ok(())
        })
    })?;
    written?;
    let already_stored: Vec<bool> = logs
        .lines()
        .filter(|line| line.contains("vault staged blob promoted"))
        .map(|line| line.contains("already_stored=true"))
        .collect();
    assert_eq!(already_stored, [false, true], "{logs}");
    Ok(())
}

/// Run `f` under an `INFO` log subscriber and return what it wrote. A copy of
/// `pipette_web_testkit::logs::capture_logs_at_level` (which says why `f` gets
/// its own runtime): that crate depends on the store backends.
pub fn capture_logs<T>(
    f: impl FnOnce(&tokio::runtime::Runtime) -> T,
) -> anyhow::Result<(T, String)> {
    #[derive(Clone)]
    struct Writer(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for Writer {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .map_err(|_| std::io::Error::other("log capture buffer poisoned"))?
                .extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Writer {
        type Writer = Self;
        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    // Never the only registered dispatcher: alone, tracing-core caches a callsite's
    // interest from the first thread to reach it, often a sibling test with none.
    static SECOND: std::sync::OnceLock<tracing::Dispatch> = std::sync::OnceLock::new();
    SECOND.get_or_init(|| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()));

    let buf = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::fmt()
        .with_writer(Writer(std::sync::Arc::clone(&buf)))
        .with_ansi(false)
        .with_max_level(tracing::Level::INFO)
        .finish();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("test runtime")?;
    let out = tracing::subscriber::with_default(subscriber, || f(&runtime));
    let captured = buf
        .lock()
        .map_err(|_| anyhow::anyhow!("log capture buffer poisoned"))?;
    Ok((out, String::from_utf8_lossy(&captured).into_owned()))
}

/// An import-index entry is absent until written, read back whole, replaced by
/// a second write, and keyed by owner and import digest.
pub async fn assert_vault_import_roundtrip(store: &dyn VaultStore) -> anyhow::Result<()> {
    let owner = VaultOwner::Org {
        org_id: OrgId::mint(),
    };
    let other = VaultOwner::Org {
        org_id: OrgId::mint(),
    };
    let import = vault_blob_sha256()?;
    let another = Sha256::try_new("b".repeat(64))?;

    assert_eq!(store.get_import(&owner, &import).await?, None);

    let first = VaultImport {
        resource_ids: vec![VaultResourceId::mint(), VaultResourceId::mint()],
    };
    store.put_import(&owner, &import, &first).await?;
    assert_eq!(
        store.get_import(&owner, &import).await?,
        Some(first.clone()),
        "the entry must survive the store whole"
    );
    assert_eq!(store.get_import(&other, &import).await?, None);
    assert_eq!(store.get_import(&owner, &another).await?, None);

    // The last writer wins.
    let second = VaultImport {
        resource_ids: vec![VaultResourceId::mint()],
    };
    store.put_import(&owner, &import, &second).await?;
    assert_eq!(store.get_import(&owner, &import).await?, Some(second));
    Ok(())
}

/// A session's audit entries list the newest request first, by session user
/// and by device, and a job's session entries read back oldest first.
pub async fn assert_session_listing_contract(store: &dyn AuditStore) -> anyhow::Result<()> {
    let device = ClientId::try_new("ev1_0123456789abcdef")?;
    let other_device = ClientId::try_new("ev1_fedcba9876543210")?;
    let (alice, bob) = (UserId::mint(), UserId::mint());
    let entry = |action: AuditAction, job_id: &JobId, user_id: &UserId, client_id: &ClientId| {
        let mut event = new_event(
            AuditActor::Client {
                client_id: client_id.clone(),
            },
            action,
            AuditOutcome::Succeeded,
        );
        event.targets = [
            AuditTarget::Job {
                job_id: job_id.clone(),
            },
            AuditTarget::User {
                user_id: user_id.clone(),
            },
            AuditTarget::Client {
                client_id: client_id.clone(),
            },
        ]
        .into();
        event
    };
    let requested = |n: u32, user_id: &UserId, client_id: &ClientId| -> anyhow::Result<_> {
        let job_id = JobId::try_new(format!("job-session-{n}"))?;
        let action = AuditAction::SessionRequested {
            plan_id: PlanId::try_new(format!("plan-session-{n}"))?,
            job_id: job_id.clone(),
            user_id: user_id.clone(),
            client_id: client_id.clone(),
            max_duration: NonZeroU64::MIN,
        };
        Ok((entry(action, &job_id, user_id, client_id), job_id))
    };

    let (first, first_job) = requested(1, &alice, &device)?;
    let started = entry(
        AuditAction::SessionStarted {
            plan_id: PlanId::try_new("plan-session-1")?,
            job_id: first_job.clone(),
            leased_at: Timestamp::UNIX_EPOCH,
        },
        &first_job,
        &alice,
        &device,
    );
    // Check that session queries omit other actions on the same job.
    let claim = entry(
        AuditAction::Http {
            method: "POST".into(),
            route: "/plans/claim".into(),
            path: "/plans/claim".into(),
            status: 200,
        },
        &first_job,
        &alice,
        &device,
    );
    let (second, _) = requested(2, &bob, &device)?;
    let ended = entry(
        AuditAction::SessionEnded {
            plan_id: PlanId::try_new("plan-session-1")?,
            job_id: first_job.clone(),
            cause: pipette_plan_types::SessionEndCause::Exited,
            duration_secs: Some(60),
        },
        &first_job,
        &alice,
        &device,
    );
    let (third, _) = requested(3, &alice, &other_device)?;
    for event in [&first, &started, &claim, &second, &ended, &third] {
        store.append(event).await?;
    }
    let ids = |events: &[&AuditEvent]| -> Vec<AuditEventId> {
        events.iter().map(|event| event.event_id.clone()).collect()
    };

    let filter = |user_id: Option<&UserId>, client_id: Option<&ClientId>| SessionFilter {
        user_id: user_id.cloned(),
        client_id: client_id.cloned(),
    };
    let walks = [
        (
            "every session",
            filter(None, None),
            1,
            ids(&[&third, &second, &first]),
        ),
        (
            "alice",
            filter(Some(&alice), None),
            1,
            ids(&[&third, &first]),
        ),
        (
            "the device",
            filter(None, Some(&device)),
            10,
            ids(&[&second, &first]),
        ),
        (
            "bob on the device",
            filter(Some(&bob), Some(&device)),
            10,
            ids(&[&second]),
        ),
        (
            "bob elsewhere",
            filter(Some(&bob), Some(&other_device)),
            10,
            Vec::new(),
        ),
    ];
    for (label, filter, per_page, expected) in walks {
        let mut seen = Vec::new();
        let mut before = None;
        loop {
            let page = store
                .list_session_requests(&filter, before.as_ref(), nonzero_usize(per_page))
                .await?;
            assert!(page.items.len() <= per_page, "{label}");
            assert!(
                page.items.iter().all(|event| filter.admits(event)),
                "{label}"
            );
            seen.extend(page.items.into_iter().map(|event| event.event_id));
            match page.resume_after {
                Some(next) => before = Some(next),
                None => break,
            }
        }
        assert_eq!(seen, expected, "{label}");
    }

    assert_eq!(
        store
            .session_events(std::slice::from_ref(&first_job))
            .await?,
        vec![first, started.clone(), ended.clone()]
    );
    assert_eq!(store.session_events(&[]).await?, Vec::new());
    assert_eq!(
        store
            .session_updates(std::slice::from_ref(&first_job))
            .await?,
        vec![started, ended]
    );
    assert_eq!(store.session_updates(&[]).await?, Vec::new());
    Ok(())
}

/// An event by a fresh account, listed in `org_ids`' logs.
pub fn an_audit_event(org_ids: &[&str]) -> anyhow::Result<AuditEvent> {
    let mut event = new_event(
        AuditActor::User {
            user_id: UserId::mint(),
            key_id: pipette_plan_types::UserKeyId::try_new("userkey_0195c3e2a4f37b8c")?,
        },
        AuditAction::Http {
            method: "PATCH".into(),
            route: "/api/v1/campaigns/{campaign_id}".into(),
            path: "/api/v1/campaigns/campaign_a".into(),
            status: 200,
        },
        AuditOutcome::Succeeded,
    );
    event.org_ids = org_ids
        .iter()
        .map(|org_id| OrgId::try_new(*org_id))
        .collect::<Result<_, _>>()?;
    Ok(event)
}

/// Every event `filter` keeps, walked `per_page` at a time.
async fn audit_walk(
    store: &dyn AuditStore,
    filter: &AuditFilter,
    per_page: usize,
) -> anyhow::Result<Vec<AuditEventId>> {
    let mut seen = Vec::new();
    let mut before = None;
    loop {
        let page = store
            .list_events(filter, before.as_ref(), nonzero_usize(per_page))
            .await?;
        assert!(page.items.len() <= per_page);
        seen.extend(page.items.into_iter().map(|event| event.event_id));
        match page.resume_after {
            Some(next) => before = Some(next),
            None => return Ok(seen),
        }
    }
}

/// An audit log lists newest first, by organization, outcome, actor kind and
/// named record, and prunes by age.
pub async fn assert_audit_store_contract(store: &dyn AuditStore) -> anyhow::Result<()> {
    let every = AuditFilter::default();
    assert_eq!(
        audit_walk(store, &every, 10).await?,
        Vec::<AuditEventId>::new()
    );

    let first = an_audit_event(&["org_a"])?;
    let device = ClientId::try_new("ev1_0123456789abcdef")?;
    let second = AuditEvent {
        actor: AuditActor::Client {
            client_id: device.clone(),
        },
        ..an_audit_event(&["org_a", "org_b"])?
    };
    let campaign = CampaignId::mint();
    let third = AuditEvent {
        outcome: AuditOutcome::Refused,
        targets: [AuditTarget::Campaign {
            campaign_id: campaign.clone(),
        }]
        .into(),
        ..an_audit_event(&[])?
    };
    for event in [&first, &second, &third] {
        store.append(event).await?;
    }
    let ids = |events: &[&AuditEvent]| -> Vec<AuditEventId> {
        events.iter().map(|event| event.event_id.clone()).collect()
    };

    let page = store.list_events(&every, None, nonzero_usize(10)).await?;
    assert_eq!(
        page.items,
        vec![third.clone(), second.clone(), first.clone()]
    );
    assert!(page.unreadable.is_empty());
    for per_page in [1, 2] {
        assert_eq!(
            audit_walk(store, &every, per_page).await?,
            ids(&[&third, &second, &first]),
            "{per_page} a page"
        );
    }

    let org = |org_id: &str| -> anyhow::Result<AuditFilter> {
        Ok(AuditFilter {
            org_id: Some(OrgId::try_new(org_id)?),
            ..AuditFilter::default()
        })
    };
    let refused = AuditFilter {
        outcomes: [AuditOutcome::Refused].into(),
        ..AuditFilter::default()
    };
    let people = AuditFilter {
        actor_kinds: [AuditActorKind::User].into(),
        ..AuditFilter::default()
    };
    // Several values each walk their own branch, merged newest first.
    let mixed = AuditFilter {
        outcomes: [AuditOutcome::Refused, AuditOutcome::Succeeded].into(),
        actor_kinds: [AuditActorKind::User, AuditActorKind::Client].into(),
        ..AuditFilter::default()
    };
    let people_in_a = AuditFilter {
        org_id: Some(OrgId::try_new("org_a")?),
        ..people.clone()
    };
    // A record is named as a target or as the account or device that acted.
    let about = |record: AuditTarget| AuditFilter {
        record: Some(record),
        ..AuditFilter::default()
    };
    let campaign_history = about(AuditTarget::Campaign {
        campaign_id: campaign,
    });
    let device_history = about(AuditTarget::Client { client_id: device });
    let device_in_b = AuditFilter {
        org_id: Some(OrgId::try_new("org_b")?),
        ..device_history.clone()
    };
    let refused_device = AuditFilter {
        outcomes: [AuditOutcome::Refused].into(),
        ..device_history.clone()
    };
    let walks = [
        ("org_a", org("org_a")?, 1, ids(&[&second, &first])),
        ("org_b", org("org_b")?, 10, ids(&[&second])),
        ("org_c", org("org_c")?, 10, Vec::new()),
        ("refused", refused.clone(), 10, ids(&[&third])),
        ("people", people.clone(), 1, ids(&[&third, &first])),
        ("mixed", mixed, 1, ids(&[&third, &second, &first])),
        ("people in org_a", people_in_a.clone(), 10, ids(&[&first])),
        (
            "a campaign's history",
            campaign_history.clone(),
            10,
            ids(&[&third]),
        ),
        ("a device's history", device_history, 10, ids(&[&second])),
        (
            "a device in org_b",
            device_in_b.clone(),
            10,
            ids(&[&second]),
        ),
        ("a device refused", refused_device, 10, Vec::new()),
    ];
    for (label, filter, per_page, expected) in walks {
        assert_eq!(
            audit_walk(store, &filter, per_page).await?,
            expected,
            "{label}"
        );
    }

    // A page that ends the log carries no cursor, even when it is full.
    let full = store.list_events(&every, None, nonzero_usize(3)).await?;
    assert_eq!(full.items.len(), 3);
    assert_eq!(full.resume_after, None);
    for filter in [
        &every,
        &refused,
        &people,
        &people_in_a,
        &campaign_history,
        &device_in_b,
    ] {
        let listed = store
            .list_events(filter, None, nonzero_usize(10))
            .await?
            .items;
        assert!(
            listed.iter().all(|event| filter.admits(event)),
            "{filter:?}"
        );
    }

    let retention = jiff::SignedDuration::from_hours(24 * i64::from(RETENTION_DAYS));
    let old = AuditEvent {
        created_at: Timestamp::now() - retention - jiff::SignedDuration::from_hours(70 * 24),
        ..an_audit_event(&["org_a"])?
    };
    store.append(&old).await?;
    let cutoff = Timestamp::now() - retention;
    assert_eq!(store.count_before(cutoff).await?, 1);
    assert_eq!(store.prune_before(cutoff).await?, 1);
    assert_eq!(store.count_before(cutoff).await?, 0);
    assert_eq!(store.prune_before(cutoff).await?, 0);
    assert_eq!(
        audit_walk(store, &org("org_a")?, 10).await?,
        ids(&[&second, &first])
    );
    Ok(())
}

/// A dense model's record under `key`, written by a fresh account.
pub fn a_model_params(key: &str, total_millions: i32) -> anyhow::Result<ModelParams> {
    Ok(ModelParams::new(
        ModelKey::try_new(key)?,
        PositiveCount::try_new(total_millions)?,
        None,
        None,
        UserId::mint(),
        Timestamp::now(),
    )?)
}

/// A model-params listing pages in `{key}.json` byte order.
pub async fn assert_model_params_store_roundtrip(
    store: &dyn ModelParamsStore,
) -> anyhow::Result<()> {
    assert!(drain_model_params(store).await?.items.is_empty());

    let vault = a_model_params("vault_01a123b6-1b01-7382-b7f9-c3af2100782d", 4512)?;
    let moe = ModelParams::new(
        ModelKey::try_new("lfm2-8b-a1b")?,
        PositiveCount::try_new(8340)?,
        Some(PositiveCount::try_new(1500)?),
        Some(NonEmptyTrimmedString::try_new(
            "MoE: card states 1.5B active",
        )?),
        UserId::mint(),
        Timestamp::now(),
    )?;
    assert!(store.get_model_params(&vault.key).await?.is_none());
    store.put_model_params(&vault).await?;
    store.put_model_params(&moe).await?;
    assert_eq!(
        store.get_model_params(&vault.key).await?,
        Some(vault.clone())
    );
    let listing = drain_model_params(store).await?;
    assert_eq!(listing.items, vec![moe.clone(), vault.clone()]);
    assert!(listing.unreadable.is_empty());

    let stem = a_model_params("lfm2-8b", 8340)?;
    store.put_model_params(&stem).await?;
    assert_eq!(
        drain_model_params(store).await?.items,
        vec![moe.clone(), stem.clone(), vault.clone()],
        "`{{key}}.json` byte order: a key lists after the ones it prefixes"
    );
    store.delete_model_params(&stem.key).await?;

    let page = store.list_model_params(None, nonzero_usize(1)).await?;
    assert_eq!(page.items, vec![moe.clone()]);
    assert_eq!(page.resume_after, Some(moe.key.clone()));
    let next = store
        .list_model_params(page.resume_after.as_ref(), nonzero_usize(1))
        .await?;
    assert_eq!(next.items, vec![vault.clone()]);
    assert_eq!(next.resume_after, None);

    let corrected = ModelParams {
        total_millions: PositiveCount::try_new(4513)?,
        active_millions: PositiveCount::try_new(4513)?,
        ..vault.clone()
    };
    store.put_model_params(&corrected).await?;
    assert_eq!(
        drain_model_params(store).await?.items,
        vec![moe.clone(), corrected],
        "a write under a held key replaces the record"
    );

    store.delete_model_params(&vault.key).await?;
    store.delete_model_params(&vault.key).await?;
    assert!(store.get_model_params(&vault.key).await?.is_none());
    assert_eq!(drain_model_params(store).await?.items, vec![moe]);
    Ok(())
}

/// The id is the stable thing: an edit leaves it and the plan it names alone,
/// and a listing pages in creation order.
pub async fn assert_campaign_store_roundtrip(store: &dyn CampaignStore) -> anyhow::Result<()> {
    use pipette_plan_types::NonEmptyTrimmedString;

    let plan_id = PlanId::from_uuid(uuid::Uuid::now_v7());
    let mut campaign = NewCampaign::new(
        NonEmptyTrimmedString::try_new("Nightly LFM2 regression")?,
        CampaignOwner::Org {
            org_id: OrgId::mint(),
        },
    )
    .around(plan_id.clone(), Timestamp::now());
    let campaign_id = campaign.campaign_id.clone();

    // A campaign that does not exist is `None`, not an error.
    assert!(store.get_campaign(&campaign_id).await?.is_none());
    assert!(drain_campaigns(store).await?.items.is_empty());

    store.put_campaign(&campaign).await?;
    assert_eq!(
        store.get_campaign(&campaign_id).await?,
        Some(campaign.clone()),
        "the record must survive the store whole"
    );

    // Rename, labels and hand-off are whole-record writes that move neither the
    // id they are addressed by nor the head the campaign is on.
    let org_id = OrgId::mint();
    campaign.rename(
        NonEmptyTrimmedString::try_new("Nightly LFM2")?,
        Timestamp::now(),
    );
    campaign.set_labels(
        serde_json::from_value(serde_json::json!({"study": "lfm2", "Device": "S26 Ultra"}))?,
        Timestamp::now(),
    );
    campaign.set_owner(
        CampaignOwner::Org {
            org_id: org_id.clone(),
        },
        Timestamp::now(),
    );
    store.put_campaign(&campaign).await?;

    let read = store
        .get_campaign(&campaign_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("the campaign vanished between writes"))?;
    assert_eq!(read.campaign_id, campaign_id, "the identity never moves");
    assert_eq!(read.name.as_str(), "Nightly LFM2");
    assert_eq!(read.owner.org_id(), &org_id);
    assert_eq!(read.labels, campaign.labels);
    assert_eq!(
        read.current_plan_id,
        Some(plan_id),
        "an edit must leave the head the campaign is on alone"
    );

    // A record running nothing (the pre-first-plan shape) must round-trip too.
    let blank = Campaign {
        current_plan_id: None,
        ..NewCampaign::new(
            NonEmptyTrimmedString::try_new("Not started")?,
            CampaignOwner::Org {
                org_id: OrgId::mint(),
            },
        )
        .around(PlanId::from_uuid(uuid::Uuid::now_v7()), Timestamp::now())
    };
    store.put_campaign(&blank).await?;
    assert_eq!(
        store.get_campaign(&blank.campaign_id).await?,
        Some(blank.clone())
    );

    // The listing returns every campaign and nothing else, in creation order —
    // the property the UUIDv7 suffix buys, and the one paging relies on.
    let listing = drain_campaigns(store).await?;
    assert_eq!(listing.items, vec![campaign.clone(), blank.clone()]);
    assert!(listing.unreadable.is_empty());

    // A page smaller than the keyspace resumes past exactly what it returned.
    let page = store.list_campaigns(None, nonzero_usize(1)).await?;
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.resume_after, Some(campaign_id.clone()));
    let next = store
        .list_campaigns(page.resume_after.as_ref(), nonzero_usize(1))
        .await?;
    assert_eq!(
        next.items
            .iter()
            .map(|c| &c.campaign_id)
            .collect::<Vec<_>>(),
        vec![&blank.campaign_id],
    );
    assert_eq!(
        next.resume_after, None,
        "the end of the keyspace is what ends a drain, not a short page"
    );

    // Idempotent, which is what lets a partially failed teardown be finished by
    // running it again.
    store.delete_campaign(&campaign_id).await?;
    store.delete_campaign(&campaign_id).await?;
    assert!(store.get_campaign(&campaign_id).await?.is_none());
    assert_eq!(
        drain_campaigns(store)
            .await?
            .items
            .iter()
            .map(|c| &c.campaign_id)
            .collect::<Vec<_>>(),
        vec![&blank.campaign_id],
        "deleting one campaign leaves the others alone"
    );
    Ok(())
}

/// A stale `replace_campaign` neither revives a deleted record nor undoes a
/// rival's edit, even one to `state` or `labels` alone, which SQL keeps outside
/// the body.
pub async fn assert_campaign_replace_is_conditional(
    store: &dyn CampaignStore,
) -> anyhow::Result<()> {
    use pipette_plan_types::{CampaignState, Labels};

    enum Between {
        Nothing,
        Deleted,
        Archived,
        Relabelled,
    }
    let campaign = NewCampaign::new(
        NonEmptyTrimmedString::try_new("Nightly")?,
        CampaignOwner::Org {
            org_id: OrgId::mint(),
        },
    )
    .around(PlanId::from_uuid(uuid::Uuid::now_v7()), Timestamp::now());
    let updated = Campaign {
        name: NonEmptyTrimmedString::try_new("Nightly EU")?,
        ..campaign.clone()
    };
    let archived = Campaign {
        state: CampaignState::Archived,
        ..campaign.clone()
    };
    let relabelled = Campaign {
        labels: Labels::try_new([("study".to_string(), "acmelm".to_string())].into())?,
        ..campaign.clone()
    };
    let cases = [
        (Between::Nothing, true, Some(&updated)),
        (Between::Deleted, false, None),
        (Between::Archived, false, Some(&archived)),
        (Between::Relabelled, false, Some(&relabelled)),
    ];
    futures::stream::iter(cases)
        .map(anyhow::Ok)
        .try_for_each(|(between, replaced, stored)| {
            let (campaign, updated, archived, relabelled) =
                (&campaign, &updated, &archived, &relabelled);
            async move {
                store.put_campaign(campaign).await?;
                let read = store
                    .get_campaign(&campaign.campaign_id)
                    .await?
                    .context("the seeded record reads back")?;
                match between {
                    Between::Nothing => {}
                    Between::Deleted => store.delete_campaign(&campaign.campaign_id).await?,
                    Between::Archived => store.put_campaign(archived).await?,
                    Between::Relabelled => store.put_campaign(relabelled).await?,
                }
                anyhow::ensure!(store.replace_campaign(&read, updated).await? == replaced);
                anyhow::ensure!(
                    store.get_campaign(&campaign.campaign_id).await?.as_ref() == stored
                );
                Ok(())
            }
        })
        .await
}

/// A store without session filing support rejects the request before writing.
pub async fn assert_session_filing_requires_postgres(
    store: &dyn CampaignStore,
) -> anyhow::Result<()> {
    let candidate = Campaign::new_session(UserId::mint(), OrgId::mint(), Timestamp::now())?;
    let error = store
        .session_campaign(&candidate)
        .await
        .err()
        .context("the store accepted a session campaign")?;
    assert!(error.is::<SessionFilingUnsupportedError>(), "{error:#}");
    assert!(drain_campaigns(store).await?.items.is_empty());
    Ok(())
}

/// The store returns the same session campaign for each account and
/// organization. It reads back the session marker and rejects a regular
/// campaign as a candidate.
pub async fn assert_session_campaign_is_one_per_account(
    store: &dyn CampaignStore,
) -> anyhow::Result<()> {
    let (user, org) = (UserId::mint(), OrgId::mint());
    let session = |user: &UserId, org: &OrgId| {
        Campaign::new_session(user.clone(), org.clone(), Timestamp::now())
    };

    let first = store.session_campaign(&session(&user, &org)?).await?;
    assert_eq!(first.session_of.as_ref(), Some(&user));
    assert_eq!(first.owner.org_id(), &org);
    assert_eq!(first.current_plan_id, None);
    assert_eq!(
        store.get_campaign(&first.campaign_id).await?,
        Some(first.clone()),
        "the session mark survives the store"
    );
    assert_eq!(
        store.session_campaign(&session(&user, &org)?).await?,
        first,
        "a second call returns the stored campaign"
    );

    let other_user = store
        .session_campaign(&session(&UserId::mint(), &org)?)
        .await?;
    let other_org = store
        .session_campaign(&session(&user, &OrgId::mint())?)
        .await?;
    assert_ne!(other_user.campaign_id, first.campaign_id);
    assert_ne!(other_org.campaign_id, first.campaign_id);

    let plain = NewCampaign::new(
        NonEmptyTrimmedString::try_new("Nightly")?,
        CampaignOwner::Org { org_id: org },
    )
    .around(PlanId::from_uuid(uuid::Uuid::now_v7()), Timestamp::now());
    assert!(store.session_campaign(&plain).await.is_err());
    assert_eq!(store.get_campaign(&plain.campaign_id).await?, None);

    let listed = drain_campaigns(store).await?.items;
    assert_eq!(listed, vec![first, other_user, other_org]);
    Ok(())
}

/// All concurrent callers get the same session campaign.
/// The store contains one campaign.
pub async fn assert_racing_session_campaigns_are_one(
    store: std::sync::Arc<dyn CampaignStore>,
) -> anyhow::Result<()> {
    const RACERS: usize = 16;
    let (user, org) = (UserId::mint(), OrgId::mint());
    let start = std::sync::Arc::new(tokio::sync::Barrier::new(RACERS));
    let racers = (0..RACERS).map(|_| {
        let (store, user, org, start) = (store.clone(), user.clone(), org.clone(), start.clone());
        tokio::spawn(async move {
            let candidate = Campaign::new_session(user, org, Timestamp::now())?;
            start.wait().await;
            store.session_campaign(&candidate).await
        })
    });
    let ids: BTreeSet<CampaignId> = futures::future::try_join_all(racers)
        .await?
        .into_iter()
        .map(|stored| stored.map(|campaign| campaign.campaign_id))
        .collect::<anyhow::Result<_>>()?;
    let [id] = Vec::from_iter(ids)
        .try_into()
        .map_err(|ids: Vec<CampaignId>| {
            anyhow::anyhow!("the racers got {} session campaigns, not one", ids.len())
        })?;
    let stored: Vec<CampaignId> = drain_campaigns(store.as_ref())
        .await?
        .items
        .into_iter()
        .map(|campaign| campaign.campaign_id)
        .collect();
    assert_eq!(stored, vec![id]);
    Ok(())
}

/// Only one of the concurrent replacements succeeds.
/// The stored campaign contains that replacement's edit.
pub async fn assert_racing_campaign_replaces_land_once(
    store: std::sync::Arc<dyn CampaignStore>,
) -> anyhow::Result<()> {
    use pipette_plan_types::NonEmptyTrimmedString;

    const RACERS: usize = 16;
    let campaign = NewCampaign::new(
        NonEmptyTrimmedString::try_new("Nightly")?,
        CampaignOwner::Org {
            org_id: OrgId::mint(),
        },
    )
    .around(PlanId::from_uuid(uuid::Uuid::now_v7()), Timestamp::now());
    store.put_campaign(&campaign).await?;
    let read = store
        .get_campaign(&campaign.campaign_id)
        .await?
        .context("the seeded record reads back")?;
    let start = std::sync::Arc::new(tokio::sync::Barrier::new(RACERS));
    let racers = (0..RACERS).map(|n| {
        let (store, read, start) = (store.clone(), read.clone(), start.clone());
        tokio::spawn(async move {
            start.wait().await;
            let updated = Campaign {
                name: NonEmptyTrimmedString::try_new(format!("edit {n}"))?,
                ..read.clone()
            };
            let replaced = store.replace_campaign(&read, &updated).await?;
            anyhow::Ok((updated, replaced))
        })
    });
    let outcomes = futures::future::try_join_all(racers)
        .await?
        .into_iter()
        .collect::<anyhow::Result<Vec<_>>>()?;
    let winners: Vec<&Campaign> = outcomes
        .iter()
        .filter(|(_, replaced)| *replaced)
        .map(|(updated, _)| updated)
        .collect();
    let [winner] = winners.as_slice() else {
        anyhow::bail!("{} replaces landed, not one", winners.len());
    };
    anyhow::ensure!(
        store.get_campaign(&campaign.campaign_id).await?.as_ref() == Some(*winner),
        "the record holds the winner's edit"
    );
    Ok(())
}

/// A campaign store that, before each of its first `times` replaces, writes
/// `rival(stored)` over the stored record, or deletes it on `None`: another
/// writer landing between a read and its compare-and-set.
pub struct RivalWrite<F> {
    inner: std::sync::Arc<dyn CampaignStore>,
    times: std::sync::atomic::AtomicUsize,
    rival: F,
}

impl<F> RivalWrite<F> {
    pub fn new(inner: std::sync::Arc<dyn CampaignStore>, times: usize, rival: F) -> Self {
        Self {
            inner,
            times: std::sync::atomic::AtomicUsize::new(times),
            rival,
        }
    }
}

#[async_trait]
impl<F> CampaignStore for RivalWrite<F>
where
    F: Fn(Campaign) -> Option<Campaign> + Send + Sync,
{
    async fn get_campaign(&self, campaign_id: &CampaignId) -> anyhow::Result<Option<Campaign>> {
        self.inner.get_campaign(campaign_id).await
    }

    async fn put_campaign(&self, campaign: &Campaign) -> anyhow::Result<()> {
        self.inner.put_campaign(campaign).await
    }

    async fn replace_campaign(&self, read: &Campaign, updated: &Campaign) -> anyhow::Result<bool> {
        use std::sync::atomic::Ordering::SeqCst;
        if self
            .times
            .try_update(SeqCst, SeqCst, |left| left.checked_sub(1))
            .is_ok()
        {
            let stored = self
                .inner
                .get_campaign(&read.campaign_id)
                .await?
                .context("a stored record for the rival to write over")?;
            match (self.rival)(stored) {
                Some(rival) => self.inner.put_campaign(&rival).await?,
                None => self.inner.delete_campaign(&read.campaign_id).await?,
            }
        }
        self.inner.replace_campaign(read, updated).await
    }

    async fn list_campaigns(
        &self,
        after: Option<&CampaignId>,
        limit: NonZeroUsize,
    ) -> anyhow::Result<CampaignPage> {
        self.inner.list_campaigns(after, limit).await
    }

    async fn delete_campaign(&self, campaign_id: &CampaignId) -> anyhow::Result<()> {
        self.inner.delete_campaign(campaign_id).await
    }
}

/// `write_raw` writes into `plans/` past [`PlanStore::put_plan`], to plant what
/// the trait cannot: a manifest that does not parse, a key that names no plan.
pub async fn assert_plan_listing_pagination<F, Fut>(
    store: &dyn PlanStore,
    write_raw: F,
) -> anyhow::Result<()>
where
    F: Fn(&'static str, Vec<u8>) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<()>>,
{
    let one = nonzero_usize(1);
    let two = nonzero_usize(2);
    let four = nonzero_usize(4);
    let plenty = nonzero_usize(50);
    let id = |name: &str| PlanId::try_new(name);
    let ids = |page: &PlanPage| {
        page.items
            .iter()
            .map(|p| p.plan_id.as_str().to_string())
            .collect::<Vec<_>>()
    };

    // An empty keyspace pages to nothing, and says the scan reached the end.
    let empty = store.list_plans(None, None, plenty).await?;
    assert!(empty.items.is_empty());
    assert!(empty.unreadable.is_empty());
    assert!(
        empty.resume_after.is_none(),
        "an empty keyspace ends the scan rather than inviting another page"
    );

    // Written out of key order; the prefix pair proves paging by the complete
    // object key, `.json` suffix included.
    for (name, status) in [
        ("plan-d", PlanStatus::Complete),
        ("plan-a", PlanStatus::Active),
        ("plan-e", PlanStatus::Active),
        ("plan-b", PlanStatus::Complete),
        ("plan-a-1", PlanStatus::Active),
        ("plan-c", PlanStatus::Active),
    ] {
        store
            .put_plan(&sample_manifest(id(name)?, status, false)?)
            .await?;
    }

    // A drain at the smallest page yields every plan once, ascending, and ends.
    let mut drained = Vec::new();
    let mut after: Option<PlanId> = None;
    loop {
        let page = store.list_plans(None, after.as_ref(), one).await?;
        drained.extend(ids(&page));
        match page.resume_after {
            Some(cursor) => after = Some(cursor),
            None => break,
        }
    }
    assert_eq!(
        drained,
        vec!["plan-a-1", "plan-a", "plan-b", "plan-c", "plan-d", "plan-e"],
        "a drain is ascending by key, and reads each plan once"
    );

    // A non-final page is exactly `limit` rows and names the key to resume from.
    let page = store.list_plans(None, None, two).await?;
    assert_eq!(ids(&page), vec!["plan-a-1", "plan-a"]);
    assert_eq!(
        page.resume_after.as_ref().map(PlanId::as_str),
        Some("plan-a")
    );

    // A page that reaches the end says so, whether or not it is full.
    let last = store.list_plans(None, None, nonzero_usize(6)).await?;
    assert_eq!(last.items.len(), 6);
    assert!(
        last.resume_after.is_none(),
        "a full page that consumed the keyspace still ends the scan"
    );

    // `after` is exclusive: the plan it names is not in the next page.
    let page = store.list_plans(None, Some(&id("plan-b")?), two).await?;
    assert_eq!(ids(&page), vec!["plan-c", "plan-d"]);

    // The same request twice is the same page.
    let again = store.list_plans(None, Some(&id("plan-b")?), two).await?;
    assert_eq!(ids(&again), ids(&page));
    assert_eq!(again.resume_after, page.resume_after);

    // A cursor is a lower bound on the key, not a row, so one naming no
    // manifest still resumes where that key would sort.
    let page = store
        .list_plans(None, Some(&id("plan-c9")?), plenty)
        .await?;
    assert_eq!(ids(&page), vec!["plan-d", "plan-e"]);

    // An unreadable object occupies no row; `plan-b2` sorts between `plan-b`
    // and `plan-c`, so a four-row page has to read past it to fill.
    write_raw("plan-b2.json", b"{not json".to_vec()).await?;
    let page = store.list_plans(None, None, four).await?;
    assert_eq!(
        ids(&page),
        vec!["plan-a-1", "plan-a", "plan-b", "plan-c"],
        "a page reads more objects than it returns rather than returning a short page"
    );
    assert_eq!(page.unreadable.len(), 1);
    let report = page.unreadable.first().context("expected one report")?;
    assert!(
        report.key.contains("plan-b2"),
        "the report names the object: {report}"
    );

    // A key that names no plan is neither a row nor a report.
    write_raw("notes.txt", b"not a manifest".to_vec()).await?;
    write_raw("plan.bad.json", b"{not json".to_vec()).await?;

    // Across several pages, the broken object is reported exactly once.
    let mut listing = PlanListing::default();
    let mut after = None;
    let mut page_count = 0;
    loop {
        let page = store.list_plans(None, after.as_ref(), two).await?;
        page_count += 1;
        listing.items.extend(page.items);
        listing.unreadable.extend(page.unreadable);
        match page.resume_after {
            Some(cursor) => after = Some(cursor),
            None => break,
        }
    }
    assert!(page_count > 1, "the assertion must cross a page boundary");
    assert_eq!(
        listing
            .items
            .iter()
            .map(|p| p.plan_id.as_str())
            .collect::<Vec<_>>(),
        vec!["plan-a-1", "plan-a", "plan-b", "plan-c", "plan-d", "plan-e"]
    );
    assert_eq!(
        listing.unreadable.len(),
        1,
        "a broken object is reported once per drain, not once per page that reads it"
    );

    // The status filter leaves reports alone (an unreadable manifest has no
    // status) and a filtered scan still crosses pages and reaches the end.
    let page = store
        .list_plans(Some(PlanStatus::Complete), None, plenty)
        .await?;
    assert_eq!(ids(&page), vec!["plan-b", "plan-d"]);
    assert_eq!(page.unreadable.len(), 1);
    assert!(page.resume_after.is_none());
    let mut filtered = PlanListing::default();
    let mut after = None;
    let mut page_count = 0;
    loop {
        let page = store
            .list_plans(Some(PlanStatus::Complete), after.as_ref(), one)
            .await?;
        page_count += 1;
        filtered.items.extend(page.items);
        filtered.unreadable.extend(page.unreadable);
        match page.resume_after {
            Some(cursor) => after = Some(cursor),
            None => break,
        }
    }
    assert!(page_count > 1, "the assertion must cross a page boundary");
    assert_eq!(
        filtered
            .items
            .iter()
            .map(|p| p.plan_id.as_str())
            .collect::<Vec<_>>(),
        vec!["plan-b", "plan-d"]
    );
    assert_eq!(filtered.unreadable.len(), 1);
    Ok(())
}

/// `write_raw` plants an object as [`assert_plan_listing_pagination`]'s does.
pub async fn assert_get_plans_contract<F, Fut>(
    store: &dyn PlanStore,
    write_raw: F,
) -> anyhow::Result<()>
where
    F: Fn(&'static str, Vec<u8>) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<()>>,
{
    let id = |name: &str| PlanId::try_new(name);
    assert!(store.get_plans(&[]).await?.items.is_empty());
    assert!(store.get_plan_summaries(&[]).await?.items.is_empty());

    let a = sample_manifest(id("plan-a")?, PlanStatus::Active, true)?;
    let b = sample_manifest(id("plan-b")?, PlanStatus::Complete, false)?;
    let c = sample_manifest(id("plan-c")?, PlanStatus::Active, false)?;
    futures::future::try_join_all([&a, &b, &c].map(|manifest| store.put_plan(manifest))).await?;
    write_raw("plan-broken.json", b"{not json".to_vec()).await?;
    let wanted = [
        id("plan-c")?,
        id("plan-missing")?,
        id("plan-a")?,
        id("plan-broken")?,
        id("plan-a")?,
    ];

    // An absent id has no entry, a named-twice one reads once, and a broken
    // one is reported without failing the rest.
    let read = store.get_plans(&wanted).await?;
    let mut items = read.items;
    items.sort_by(|x, y| x.plan_id.cmp(&y.plan_id));
    assert_eq!(items, vec![a.clone(), c.clone()]);
    let keys: Vec<&str> = read.unreadable.iter().map(|bad| bad.key.as_str()).collect();
    assert_eq!(keys, vec!["plans/plan-broken.json"]);

    let read = store.get_plan_summaries(&wanted).await?;
    let mut items = read.items;
    items.sort_by(|x, y| x.plan_id.cmp(&y.plan_id));
    assert_eq!(items, vec![a.into(), c.into()]);
    let keys: Vec<&str> = read.unreadable.iter().map(|bad| bad.key.as_str()).collect();
    assert_eq!(keys, vec!["plans/plan-broken.json"]);
    Ok(())
}

/// [`PlanStore::job_holders`] returns linked plans in the campaign that contain
/// the job. Each row preserves nanosecond precision for `created_at` and the
/// job's `rerun_of` value.
pub async fn assert_job_holders_contract(store: &dyn PlanStore) -> anyhow::Result<()> {
    let id = |name: &str| PlanId::try_new(name);
    let job = |name: &str| JobId::new_unchecked(name);
    let a = sample_manifest(id("plan-a")?, PlanStatus::Complete, false)?;
    let campaign = a.campaign_id.clone().context("the sample has a campaign")?;
    let b = PlanManifest {
        created_at: "2026-07-21T09:00:00.123456789Z".parse()?,
        job_ids: vec![job("job-2")],
        rerun_of: Default::default(),
        ..sample_manifest(id("plan-b")?, PlanStatus::Active, false)?
    };
    // Another campaign's plan holds `job-1` too.
    let c = PlanManifest {
        campaign_id: Some(CampaignId::mint()),
        ..sample_manifest(id("plan-c")?, PlanStatus::Active, false)?
    };
    // `job-9` is only a key of the plan's `rerun_of`, not one of its jobs.
    let d = PlanManifest {
        job_ids: vec![job("job-1")],
        rerun_of: [(job("job-9"), job("job-0"))].into(),
        ..sample_manifest(id("plan-d")?, PlanStatus::Active, false)?
    };
    futures::future::try_join_all([&a, &b, &c, &d].map(|manifest| store.put_plan(manifest)))
        .await?;
    for (job_id, plan) in [
        ("job-1", &a),
        ("job-2", &a),
        ("job-2", &b),
        ("job-1", &c),
        ("job-9", &d),
    ] {
        store.put_job_plan_link(&job(job_id), &plan.plan_id).await?;
    }

    assert!(store.job_holders(&campaign, &[]).await?.items.is_empty());
    let read = store
        .job_holders(
            &campaign,
            &[
                job("job-1"),
                job("job-2"),
                job("job-9"),
                job("job-unlinked"),
            ],
        )
        .await?;
    assert!(read.unreadable.is_empty());
    let mut holders = read.items;
    holders.sort_by(|x, y| (&x.job_id, &x.plan_id).cmp(&(&y.job_id, &y.plan_id)));
    let holder = |job_id: &str, plan: &PlanManifest, rerun_of: Option<&str>| JobHolder {
        job_id: job(job_id),
        plan_id: plan.plan_id.clone(),
        created_at: plan.created_at,
        rerun_of: rerun_of.map(job),
    };
    assert_eq!(
        holders,
        vec![
            holder("job-1", &a, None),
            holder("job-2", &a, Some("job-0")),
            holder("job-2", &b, None),
        ]
    );
    Ok(())
}

/// Object record stores reject transactional queue operations without changing memberships.
pub async fn assert_object_plans_reject_queue_operations(
    store: &dyn PlanStore,
) -> anyhow::Result<()> {
    let job = JobId::try_new("object-record-job")?;
    let existing = PlanId::try_new("existing-plan")?;
    let joining = PlanId::try_new("joining-plan")?;
    store
        .write_job_plan_marker(&job, &existing, ExpiresAt::Never)
        .await?;

    assert!(
        store
            .join_job(&job, &joining, ExpiresAt::Never)
            .await
            .is_err()
    );
    assert!(store.end_membership(&job, &existing).await.is_err());
    assert!(store.read_gc_candidates().await.is_err());
    assert!(store.write_gc_candidates(&HashSet::new()).await.is_err());
    assert_eq!(
        store.list_job_plan_markers(&job).await?,
        vec![(existing, ExpiresAt::Never)]
    );
    Ok(())
}

/// Each filter field narrows the rows, the fields combine, and a filtered page
/// keeps the paging contract of [`PlanStore::list_plans`].
pub async fn assert_plan_filter_contract(store: &dyn PlanStore) -> anyhow::Result<()> {
    let id = |name: &str| PlanId::try_new(name);
    let ids = |plans: &[PlanManifest]| {
        plans
            .iter()
            .map(|p| p.plan_id.as_str().to_string())
            .collect::<Vec<_>>()
    };
    let campaign_a = CampaignId::mint();
    let campaign_b = CampaignId::mint();
    let alice = UserId::mint();
    let bob = UserId::mint();
    let rows = [
        (
            "plan-a",
            PlanStatus::Active,
            Some(&campaign_a),
            Some(&alice),
        ),
        (
            "plan-b",
            PlanStatus::Complete,
            Some(&campaign_a),
            Some(&bob),
        ),
        (
            "plan-c",
            PlanStatus::Active,
            Some(&campaign_b),
            Some(&alice),
        ),
        ("plan-d", PlanStatus::Active, None, None),
        (
            "plan-e",
            PlanStatus::Active,
            Some(&campaign_a),
            Some(&alice),
        ),
    ];
    for (name, status, campaign, submitter) in rows {
        let mut manifest = sample_manifest(id(name)?, status, false)?;
        manifest.campaign_id = campaign.cloned();
        manifest.submitted_by = submitter.cloned();
        store.put_plan(&manifest).await?;
    }

    let cases = [
        (
            PlanFilter::default(),
            vec!["plan-a", "plan-b", "plan-c", "plan-d", "plan-e"],
        ),
        (
            PlanFilter {
                campaign_id: Some(campaign_a.clone()),
                ..PlanFilter::default()
            },
            vec!["plan-a", "plan-b", "plan-e"],
        ),
        (
            PlanFilter {
                submitted_by: Some(alice.clone()),
                ..PlanFilter::default()
            },
            vec!["plan-a", "plan-c", "plan-e"],
        ),
        (
            PlanFilter {
                status: Some(PlanStatus::Active),
                campaign_id: Some(campaign_a.clone()),
                submitted_by: Some(alice.clone()),
                reach: None,
            },
            vec!["plan-a", "plan-e"],
        ),
        (
            PlanFilter {
                campaign_id: Some(campaign_b.clone()),
                submitted_by: Some(bob.clone()),
                ..PlanFilter::default()
            },
            vec![],
        ),
    ];
    for (filter, expected) in &cases {
        let listing = drain_matching_plans(store, filter).await?;
        assert_eq!(&ids(&listing.items), expected, "{filter:?}");
        assert!(listing.unreadable.is_empty(), "{filter:?}");
    }

    // A filtered page is full when it is not the last, resumes after its last
    // row, and ends where no admitted plan is left.
    let campaign = PlanFilter {
        campaign_id: Some(campaign_a),
        ..PlanFilter::default()
    };
    let first = store
        .list_matching_plans(&campaign, None, nonzero_usize(2))
        .await?;
    assert_eq!(ids(&first.items), vec!["plan-a", "plan-b"]);
    let cursor = first
        .resume_after
        .context("a full page with plans left names its cursor")?;
    let rest = store
        .list_matching_plans(&campaign, Some(&cursor), nonzero_usize(2))
        .await?;
    assert_eq!(ids(&rest.items), vec!["plan-e"]);
    assert!(rest.resume_after.is_none(), "the last page ends the scan");
    Ok(())
}

/// The store admits what [`PlanReach::admits`] does, and a page over a mostly
/// out-of-reach keyspace is still full in one call, so a scoped listing costs
/// one store read a page; [`PlanStore::list_matching_plan_headers`] too.
pub async fn assert_plan_reach_contract(store: &dyn PlanStore) -> anyhow::Result<()> {
    let mine = CampaignId::mint();
    let theirs = CampaignId::mint();
    let me = UserId::mint();
    let other = UserId::mint();
    let reach = PlanReach {
        campaigns: BTreeSet::from([mine.clone()]),
        filer: Some(me.clone()),
    };
    // Every seventh plan is in reach, alternately by campaign and by filer; the
    // rest: another campaign's filed by the caller, another filer's, no filer.
    let mut expected = Vec::new();
    for n in 0..60 {
        let plan_id = PlanId::try_new(format!("plan-{n:03}"))?;
        let (campaign, submitter) = match (n % 7, n % 3) {
            (0, 0) => (Some(&mine), Some(&other)),
            (0, _) => (None, Some(&me)),
            (_, 0) => (Some(&theirs), Some(&me)),
            (_, 1) => (None, Some(&other)),
            _ => (None, None),
        };
        // With a snapshot, and `terminal_at` on every other plan, so each
        // header field is compared populated.
        let status = if n % 2 == 0 {
            PlanStatus::Complete
        } else {
            PlanStatus::Active
        };
        let mut manifest = sample_manifest(plan_id.clone(), status, true)?;
        manifest.campaign_id = campaign.cloned();
        manifest.submitted_by = submitter.cloned();
        store.put_plan(&manifest).await?;
        assert_eq!(
            reach.admits(campaign, submitter),
            n % 7 == 0,
            "the fixture puts plan {n} on the wrong side of the reach"
        );
        if n % 7 == 0 {
            expected.push(plan_id.as_str().to_owned());
        }
    }
    let filter = PlanFilter {
        reach: Some(reach),
        ..PlanFilter::default()
    };

    let drained = drain_matching_plans(store, &filter).await?;
    let ids: Vec<&str> = drained.items.iter().map(|p| p.plan_id.as_str()).collect();
    assert_eq!(ids, expected);

    let mut paged = Vec::new();
    let mut after: Option<PlanId> = None;
    loop {
        let page = store
            .list_matching_plan_headers(&filter, after.as_ref(), nonzero_usize(3))
            .await?;
        for header in &page.items {
            let manifest = store
                .get_plan(&header.plan_id)
                .await?
                .context("a listed plan reads")?;
            assert_eq!(header, &PlanHeader::from(manifest));
        }
        let ids: Vec<String> = page.items.iter().map(|p| p.plan_id.to_string()).collect();
        match page.resume_after {
            Some(cursor) => {
                assert_eq!(ids.len(), 3, "a page that is not the last is full");
                assert_eq!(
                    ids.last(),
                    Some(&cursor.to_string()),
                    "the cursor is the last row"
                );
                paged.extend(ids);
                after = Some(cursor);
            }
            None => {
                paged.extend(ids);
                break;
            }
        }
    }
    assert_eq!(paged, expected);

    // No filer, a campaign reader's reach: the campaign's plans alone, and no
    // plan filed outside a campaign, an unattributed one included.
    let listed = PlanFilter {
        reach: Some(PlanReach {
            campaigns: BTreeSet::from([mine.clone()]),
            filer: None,
        }),
        ..PlanFilter::default()
    };
    let drained = drain_matching_plans(store, &listed).await?;
    let ids: Vec<&str> = drained.items.iter().map(|p| p.plan_id.as_str()).collect();
    let in_campaign: Vec<String> = (0..60)
        .filter(|n| n % 7 == 0 && n % 3 == 0)
        .map(|n| format!("plan-{n:03}"))
        .collect();
    assert_eq!(ids, in_campaign);
    Ok(())
}

/// `write_raw` writes into `clients/` past [`ClientStore::put_client`], as in
/// [`assert_plan_listing_pagination`].
pub async fn assert_client_listing_pagination<F, Fut>(
    store: &dyn ClientStore,
    write_raw: F,
) -> anyhow::Result<()>
where
    F: Fn(&'static str, Vec<u8>) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<()>>,
{
    use pipette_core::client::ClientStatus;
    use pipette_plan_types::ContactEmail;
    use pipette_plan_types::NonEmptyTrimmedString;

    let one = nonzero_usize(1);
    let two = nonzero_usize(2);
    let four = nonzero_usize(4);
    let plenty = nonzero_usize(50);
    let id = |name: &str| ClientId::try_new(name);
    let ids = |page: &ClientPage| {
        page.items
            .iter()
            .map(|c| c.client_id.as_str().to_string())
            .collect::<Vec<_>>()
    };
    // `registered_at` runs *against* the key order, so a listing that still
    // sorted by it would fail every ordering assertion below.
    let record = |name: &str, nth: u8| -> anyhow::Result<Client> {
        Ok(Client {
            client_id: ClientId::try_new(name)?,
            public_key: PublicKeyHex::try_new(format!("{:02x}", nth).repeat(32))?,
            organization: NonEmptyTrimmedString::try_new("org")?,
            client_details: NonEmptyTrimmedString::try_new("details")?,
            name: None,
            contact_email: ContactEmail::try_new("a@b.com")?,
            status: ClientStatus::Approved,
            registered_at: jiff::Timestamp::from_second(1_800_000_000 - i64::from(nth))
                .unwrap_or_else(|_| jiff::Timestamp::now()),
            device_profile: Default::default(),
            capabilities: Default::default(),
        })
    };

    // An empty keyspace pages to nothing, and says the scan reached the end.
    let empty = store.list_clients(None, plenty).await?;
    assert!(empty.items.is_empty());
    assert!(empty.unreadable.is_empty());
    assert!(
        empty.resume_after.is_none(),
        "an empty keyspace ends the scan rather than inviting another page"
    );

    // Written out of key order; the prefix pair proves paging by the complete
    // object key, `.json` suffix included.
    for (nth, name) in (0_u8..).zip(["ev1_d", "ev1_a", "ev1_e", "ev1_b", "ev1_a-1", "ev1_c"]) {
        store.put_client(&record(name, nth)?).await?;
    }

    // Read together, the records asked for come back, a repeated one once, and
    // an absent one has no entry.
    let mut together: Vec<String> = store
        .get_clients(&[id("ev1_e")?, id("ev1_nobody")?, id("ev1_a")?, id("ev1_e")?])
        .await?
        .into_iter()
        .map(|client| client.client_id.to_string())
        .collect();
    together.sort();
    assert_eq!(together, vec!["ev1_a", "ev1_e"]);
    assert!(store.get_clients(&[]).await?.is_empty());

    // A drain at the smallest page yields every record once, ascending, and ends.
    let mut drained = Vec::new();
    let mut after: Option<ClientId> = None;
    loop {
        let page = store.list_clients(after.as_ref(), one).await?;
        drained.extend(ids(&page));
        match page.resume_after {
            Some(cursor) => after = Some(cursor),
            None => break,
        }
    }
    assert_eq!(
        drained,
        vec!["ev1_a-1", "ev1_a", "ev1_b", "ev1_c", "ev1_d", "ev1_e"],
        "a drain is ascending by key, and reads each record once"
    );

    // A non-final page is exactly `limit` rows and names the key to resume from.
    let page = store.list_clients(None, two).await?;
    assert_eq!(ids(&page), vec!["ev1_a-1", "ev1_a"]);
    assert_eq!(
        page.resume_after.as_ref().map(ClientId::as_str),
        Some("ev1_a")
    );

    // A page that reaches the end says so, whether or not it is full.
    let last = store.list_clients(None, nonzero_usize(6)).await?;
    assert_eq!(last.items.len(), 6);
    assert!(
        last.resume_after.is_none(),
        "a full page that consumed the keyspace still ends the scan"
    );

    // `after` is exclusive: the record it names is not in the next page.
    let page = store.list_clients(Some(&id("ev1_b")?), two).await?;
    assert_eq!(ids(&page), vec!["ev1_c", "ev1_d"]);

    // The same request twice is the same page.
    let again = store.list_clients(Some(&id("ev1_b")?), two).await?;
    assert_eq!(ids(&again), ids(&page));
    assert_eq!(again.resume_after, page.resume_after);

    // A cursor is a lower bound on the key, not a row, so it still resumes
    // after the record it names is deleted.
    store.delete_client(&id("ev1_c")?).await?;
    let page = store.list_clients(Some(&id("ev1_c")?), plenty).await?;
    assert_eq!(ids(&page), vec!["ev1_d", "ev1_e"]);
    store.put_client(&record("ev1_c", 4)?).await?;

    // An unreadable object occupies no row; `ev1_b2` sorts between `ev1_b`
    // and `ev1_c`, so a four-row page has to read past it to fill.
    write_raw("ev1_b2.json", b"{not json".to_vec()).await?;
    let page = store.list_clients(None, four).await?;
    assert_eq!(
        ids(&page),
        vec!["ev1_a-1", "ev1_a", "ev1_b", "ev1_c"],
        "a page reads more objects than it returns rather than returning a short page"
    );
    assert_eq!(page.unreadable.len(), 1);
    let report = page.unreadable.first().context("expected one report")?;
    assert!(
        report.key.contains("ev1_b2"),
        "the report names the object: {report}"
    );

    // A key that names no client is neither a row nor a report; a padded key
    // would otherwise parse, by trimming, as `ev1_a`.
    write_raw("notes.txt", b"not a record".to_vec()).await?;
    write_raw("ev1.bad.json", b"{not json".to_vec()).await?;
    write_raw(" ev1_a.json", b"{not json".to_vec()).await?;
    let listed = store.list_client_ids().await?;
    assert_eq!(
        listed.iter().filter(|id| id.as_str() == "ev1_a").count(),
        1,
        "a padded key is not a second ev1_a: {listed:?}"
    );

    // Across several pages, the broken object is reported exactly once.
    let mut listing = ClientListing::default();
    let mut after = None;
    let mut page_count = 0;
    loop {
        let page = store.list_clients(after.as_ref(), two).await?;
        page_count += 1;
        listing.items.extend(page.items);
        listing.unreadable.extend(page.unreadable);
        match page.resume_after {
            Some(cursor) => after = Some(cursor),
            None => break,
        }
    }
    assert!(page_count > 1, "the assertion must cross a page boundary");
    assert_eq!(
        listing
            .items
            .iter()
            .map(|c| c.client_id.as_str())
            .collect::<Vec<_>>(),
        vec!["ev1_a-1", "ev1_a", "ev1_b", "ev1_c", "ev1_d", "ev1_e"]
    );
    assert_eq!(
        listing.unreadable.len(),
        1,
        "a broken object is reported once per drain, not once per page that reads it"
    );
    Ok(())
}

/// [`assert_user_account_store_roundtrip`]'s properties over organizations:
/// the handle claim is exclusive and names its holder when refused.
pub async fn assert_org_store_roundtrip(store: &dyn OrgStore) -> anyhow::Result<()> {
    use pipette_core::organization::{Membership, Organization, Ownership};
    use pipette_plan_types::ClientOwner;
    use pipette_plan_types::NonEmptyTrimmedString;
    use pipette_plan_types::OrgSlug;
    use pipette_plan_types::OrgStatus;

    let slug = OrgSlug::try_new("acme")?;
    let org = Organization::new(
        slug.clone(),
        NonEmptyTrimmedString::try_new("Acme Corp., Inc.")?,
        Timestamp::now(),
    );
    let org_id = org.org_id.clone();

    // An organization that does not exist is `None`, not an error.
    assert!(store.get_org(&org_id).await?.is_none());
    assert!(store.list_orgs().await?.is_empty());
    assert!(store.lookup_org_by_slug(slug.as_str()).await?.is_none());

    // Claim, then write — the order every caller owes, so a record never exists
    // for a handle the organization does not hold.
    assert_eq!(
        store.claim_org_slug(slug.as_str(), &org_id).await?,
        SlugClaim::Claimed
    );
    assert_eq!(
        store.lookup_org_by_slug(slug.as_str()).await?,
        Some(org_id.clone())
    );
    store.put_org(&org).await?;

    assert_eq!(
        store.get_org(&org_id).await?,
        Some(org.clone()),
        "the record must survive the store whole"
    );
    assert_eq!(store.list_orgs().await?, vec![org.clone()]);

    // A second organization cannot take the handle, and is told which one has
    // it.
    let other = Organization::new(
        slug.clone(),
        NonEmptyTrimmedString::try_new("Acme Impostor")?,
        Timestamp::now(),
    );
    assert_eq!(
        store.claim_org_slug(slug.as_str(), &other.org_id).await?,
        SlugClaim::Taken(org_id.clone()),
        "an exclusive create must refuse the loser and name the winner"
    );
    assert_eq!(
        store.get_org(&other.org_id).await?,
        None,
        "losing the claim must leave no record behind"
    );

    // A rename and a disable are whole-record writes that leave the handle,
    // which is why the two are separate fields.
    let renamed = Organization {
        display_name: NonEmptyTrimmedString::try_new("Acme Holdings")?,
        status: OrgStatus::Disabled,
        ..org.clone()
    };
    store.put_org(&renamed).await?;
    assert_eq!(store.get_org(&org_id).await?, Some(renamed));
    assert_eq!(
        store.lookup_org_by_slug(slug.as_str()).await?,
        Some(org_id.clone()),
        "a renamed, disabled organization still holds its handle"
    );

    // Record first, then the claim, so a crash between them strands the handle
    // rather than freeing one an organization still holds.
    store.delete_org(&org_id).await?;
    assert!(store.get_org(&org_id).await?.is_none());
    assert_eq!(
        store.lookup_org_by_slug(slug.as_str()).await?,
        Some(org_id.clone()),
        "the claim outlives the record until it is released"
    );
    store.release_org_slug(slug.as_str()).await?;
    assert!(store.lookup_org_by_slug(slug.as_str()).await?.is_none());
    assert!(store.list_orgs().await?.is_empty());

    // Both deletes are idempotent, which is what lets a partially failed
    // teardown be finished by running it again.
    store.delete_org(&other.org_id).await?;
    store.release_org_slug(slug.as_str()).await?;

    // The handle is free again, so a new organization can take it.
    assert_eq!(
        store.claim_org_slug(slug.as_str(), &other.org_id).await?,
        SlugClaim::Claimed
    );

    // The two relations: replaced whole, deleted idempotently.
    let (alice, bob) = (UserId::mint(), UserId::mint());
    assert!(store.get_membership(&alice).await?.is_none());
    assert!(store.list_memberships().await?.is_empty());
    let membership = |user_id: &UserId, org_id: &OrgId| Membership {
        user_id: user_id.clone(),
        org_id: org_id.clone(),
    };
    store.put_membership(&membership(&alice, &org_id)).await?;
    store
        .put_membership(&membership(&bob, &other.org_id))
        .await?;
    // A move replaces the membership rather than adding a second one.
    store
        .put_membership(&membership(&alice, &other.org_id))
        .await?;
    assert_eq!(
        store.get_membership(&alice).await?,
        Some(other.org_id.clone())
    );
    let mut expected = vec![
        membership(&alice, &other.org_id),
        membership(&bob, &other.org_id),
    ];
    expected.sort_by(|a, b| a.user_id.as_str().cmp(b.user_id.as_str()));
    assert_eq!(store.list_memberships().await?, expected);
    store.delete_membership(&alice).await?;
    store.delete_membership(&alice).await?;
    assert!(store.get_membership(&alice).await?.is_none());

    let rack = ClientId::try_new("ev1_rack")?;
    assert!(store.get_ownership(&rack).await?.is_none());
    let by_org = ClientOwner::Org {
        org_id: other.org_id.clone(),
    };
    store
        .put_ownership(&Ownership {
            client_id: rack.clone(),
            owner: by_org.clone(),
        })
        .await?;
    assert_eq!(store.get_ownership(&rack).await?, Some(by_org));
    let handed_over = Ownership {
        client_id: rack.clone(),
        owner: ClientOwner::Org {
            org_id: org_id.clone(),
        },
    };
    store.put_ownership(&handed_over).await?;
    assert_eq!(store.list_ownerships().await?, vec![handed_over]);
    store.delete_ownership(&rack).await?;
    store.delete_ownership(&rack).await?;
    assert!(store.list_ownerships().await?.is_empty());
    Ok(())
}

/// A [`DatasetCacheStore`] holds a tar and its metadata by digest: absent until
/// written, streamed back byte for byte, metadata replaced in place (the probe
/// rewrites it every minute). `scratch` is a directory for the source tar.
pub async fn assert_dataset_cache_store_roundtrip(
    store: &dyn DatasetCacheStore,
    scratch: &std::path::Path,
) -> anyhow::Result<()> {
    use futures::TryStreamExt;

    let digest = Sha256::try_new("ab".repeat(32))?;
    anyhow::ensure!(store.get_artifact(&digest).await?.is_none());
    anyhow::ensure!(!store.has_tar(&digest).await?);
    anyhow::ensure!(store.open_tar(&digest).await?.is_none());

    // Larger than one read chunk, so the stream has to join several.
    let body: Vec<u8> = (0..700_000_u32).map(|i| (i % 251) as u8).collect();
    let source = scratch.join("source.tar");
    std::fs::write(&source, &body)?;
    store.put_tar(&digest, &source).await?;
    anyhow::ensure!(store.has_tar(&digest).await?);
    let opened = store
        .open_tar(&digest)
        .await?
        .ok_or_else(|| anyhow::anyhow!("a written tar must open"))?;
    anyhow::ensure!(opened.bytes == body.len() as u64);
    let chunks: Vec<bytes::Bytes> = opened.stream.try_collect().await?;
    anyhow::ensure!(
        chunks.concat() == body,
        "the tar must stream back unchanged"
    );

    let now = Timestamp::now();
    let mut artifact: DatasetArtifact = serde_json::from_value(serde_json::json!({
        "digest": digest,
        "bytes": body.len(),
        "format": "vl-spec-decode-corpus/1",
        "adapter": "mmspec@1",
        "upstream": {
            "source": "git",
            "url": "github.com/acme/corpus",
            "revision": "0123456789abcdef0123456789abcdef01234567",
            "identity": "2923603292c7dd463ad01a119f57965817778fc3",
            "digest": "cd".repeat(32),
        },
        "built_at": now,
        "probe": {"state": "ok", "checked_at": now, "since": now},
    }))?;
    store.put_artifact(&artifact).await?;
    anyhow::ensure!(store.get_artifact(&digest).await?.as_ref() == Some(&artifact));

    artifact.probe = ProbeVerdict::next(&artifact.probe, ProbeState::Moved, now, None, None);
    store.put_artifact(&artifact).await?;
    let reread = store
        .get_artifact(&digest)
        .await?
        .ok_or_else(|| anyhow::anyhow!("metadata must survive a rewrite"))?;
    anyhow::ensure!(reread.probe.state == ProbeState::Moved);
    Ok(())
}

/// An [`EvalPackageStore`] reads the package the scores service wrote at
/// `scores-packages/tars/{digest}.tar` under its root: absent until written,
/// then its size and every byte. `write_under_root` writes a key relative to
/// that root.
pub async fn assert_eval_package_store_contract<F, Fut>(
    store: &dyn EvalPackageStore,
    write_under_root: F,
) -> anyhow::Result<()>
where
    F: Fn(String, Vec<u8>) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<()>>,
{
    let digest = Sha256::try_new("ef".repeat(32))?;
    anyhow::ensure!(store.package_bytes(&digest).await?.is_none());
    anyhow::ensure!(store.open_package(&digest).await?.is_none());

    // Larger than one read chunk, so the stream has to join several.
    let body: Vec<u8> = (0..700_000_u32).map(|i| (i % 241) as u8).collect();
    write_under_root(format!("scores-packages/tars/{digest}.tar"), body.clone()).await?;
    anyhow::ensure!(store.package_bytes(&digest).await? == Some(body.len() as u64));
    let opened = store
        .open_package(&digest)
        .await?
        .ok_or_else(|| anyhow::anyhow!("a written package must open"))?;
    anyhow::ensure!(opened.bytes == body.len() as u64);
    anyhow::ensure!(
        read_all(opened).await? == body,
        "the package must stream back unchanged"
    );
    Ok(())
}

/// A public llama.cpp release member for descriptor catalog contracts.
pub fn a_member(
    version: &str,
    flavor: &str,
) -> anyhow::Result<pipette_plan_types::DescriptorMember> {
    let runtime = serde_json::from_value(serde_json::json!({
        "type": "llamacpp_cli_stock_tools", "source": "github_release",
        "repository_url": "github.com/ggml-org/llama.cpp",
        "repository_version": version, "flavor": flavor,
    }))?;
    Ok(pipette_plan_types::DescriptorMember::new(
        runtime,
        Timestamp::now(),
    )?)
}

/// A public model member for descriptor catalog contracts: a model of
/// `model_type` from one Hugging Face repository at a pinned commit. A
/// speculative pair takes the repository as its target and its draft.
pub fn a_model_member(
    model_type: &str,
    repo: &str,
    quantization: &str,
) -> anyhow::Result<pipette_plan_types::DescriptorMember> {
    let source = serde_json::json!({
        "source": "huggingface", "org": "acme", "repo_name": repo,
        "revision": "0123456789abcdef0123456789abcdef01234567",
    });
    let mut model = match model_type {
        "mlx_speculative" | "torch_speculative" => {
            serde_json::json!({"target": source.clone(), "draft": source.clone()})
        }
        "gguf_text" => serde_json::json!({"path": "model.gguf"}),
        "gguf_vision" | "gguf_vision_speculative" => {
            serde_json::json!({"model": "model.gguf", "mmproj": "mmproj.gguf"})
        }
        _ => serde_json::json!({}),
    };
    let fields = model.as_object_mut().context("model fields")?;
    fields.insert("type".into(), model_type.into());
    if !fields.contains_key("target") {
        fields.extend(source.as_object().cloned().unwrap_or_default());
    }
    Ok(pipette_plan_types::DescriptorMember::new_model(
        serde_json::from_value(model)?,
        pipette_plan_types::QuantizationLabel::try_new(quantization)?,
        Timestamp::now(),
    )?)
}

/// One active entry, with the release time in whole seconds.
pub fn a_descriptor_entry(
    name: &str,
    kind: pipette_plan_types::DescriptorEntryKind,
    release_second: i64,
    member: pipette_plan_types::DescriptorMember,
) -> anyhow::Result<pipette_plan_types::DescriptorEntry> {
    use pipette_plan_types::{
        CatalogName, DescriptorEntry, DescriptorEntryCreator, DescriptorEntryState, NonEmptyVec,
    };
    let at = jiff::Timestamp::from_second(release_second).context("valid release time")?;
    Ok(DescriptorEntry::new(
        pipette_plan_types::CatalogScope::Global,
        CatalogName::try_new(name)?,
        kind,
        DescriptorEntryState::Active,
        at,
        at,
        DescriptorEntryCreator::Operator,
        NonEmptyVec::try_new(vec![member])?,
    )?)
}

/// Shared contract for model entries in SQL descriptor catalog records.
pub async fn assert_descriptor_catalog_model_contract(
    store: &dyn pipette_store::DescriptorCatalogStore,
) -> anyhow::Result<()> {
    use pipette_plan_types::{
        CatalogName, CatalogScope, DescriptorEntryKind as Kind, DescriptorKind,
        DescriptorMemberKey, ModelFormat, ModelType, NonEmptyVec, QuantizationLabel, RuntimeType,
    };
    use pipette_store::{AppendOutcome, CreateEntryOutcome, DescriptorEntryFilter};

    let global = CatalogScope::Global;
    let gguf = a_model_member("gguf_text", "AcmeLM-3B-GGUF", "q4_0")?.with_size_bytes(Some(9_000));
    let model = a_descriptor_entry("AcmeLM-3B", Kind::HandMade, 200, gguf.clone())?;
    let runtime = a_descriptor_entry(
        "llamacpp-b1",
        Kind::Stable,
        100,
        a_member("b1", "linux-x64-rocm")?,
    )?;
    for entry in [&model, &runtime] {
        assert_eq!(
            store.create_entry(entry).await?,
            CreateEntryOutcome::Created
        );
    }
    assert_eq!(
        store.get_entry(&global, &model.name).await?,
        Some(model.clone())
    );

    let mlx = a_model_member("mlx", "AcmeLM-3B-MLX-4bit", "4bit")?;
    assert_eq!(
        store
            .append_members(
                &global,
                &model.name,
                NonEmptyVec::try_new(vec![mlx.clone()])?
            )
            .await?,
        AppendOutcome::Appended(pipette_plan_types::DescriptorEntry {
            members: NonEmptyVec::try_new(vec![gguf.clone(), mlx.clone()])?,
            ..model.clone()
        })
    );
    let q4_0 = QuantizationLabel::try_new("q4_0")?;
    let refusals = [
        (
            &model.name,
            a_model_member("gguf_text", "AcmeLM-3B-Other-GGUF", "q4_0")?,
            AppendOutcome::DuplicateModelKey {
                format: ModelFormat::Gguf,
                quantization: q4_0.clone(),
            },
        ),
        (
            &model.name,
            a_model_member("gguf_vision", "AcmeLM-3B-GGUF", "q8_0")?,
            AppendOutcome::FormatTypeClash {
                format: ModelFormat::Gguf,
                first: ModelType::GgufText,
                second: ModelType::GgufVision,
            },
        ),
        (
            &model.name,
            a_model_member("torch_speculative", "AcmeLM-3B", "bf16")?,
            AppendOutcome::SpeculativeMix,
        ),
        (
            &model.name,
            a_member("b1", "macos-arm64")?,
            AppendOutcome::DescriptorKindMismatch,
        ),
        (
            &runtime.name,
            a_model_member("torch", "AcmeLM-3B", "bf16")?,
            AppendOutcome::DescriptorKindMismatch,
        ),
    ];
    for (name, member, outcome) in refusals {
        assert_eq!(
            store
                .append_members(&global, name, NonEmptyVec::try_new(vec![member])?)
                .await?,
            outcome
        );
    }
    let current = store
        .get_entry(&global, &model.name)
        .await?
        .context("model entry after appends")?;
    assert_eq!(current.members.as_ref(), [gguf.clone(), mlx.clone()]);
    assert_eq!(current.descriptor_types(), ["gguf_text", "mlx"]);

    // A size fills an unsized member once, and never replaces a recorded one.
    for (member, filled) in [(&mlx, true), (&mlx, false), (&gguf, false)] {
        assert_eq!(
            store
                .fill_member_size(&global, &model.name, member.digest(), 4_000)
                .await?,
            filled
        );
    }
    let sized = store
        .get_entry(&global, &model.name)
        .await?
        .context("model entry after sizing")?;
    let sizes: Vec<_> = sized.members.iter().map(|m| m.size_bytes()).collect();
    assert_eq!(sizes, [Some(9_000), Some(4_000)]);

    let mut stable = model.clone();
    stable.name = CatalogName::try_new("AcmeLM-3B-stable")?;
    stable.kind = Kind::Stable;
    assert!(store.create_entry(&stable).await.is_err());

    let global_filter = || DescriptorEntryFilter {
        scopes: [CatalogScope::Global].into(),
        ..Default::default()
    };
    let filters = [
        (
            DescriptorEntryFilter {
                descriptor_kind: Some(DescriptorKind::Runtime),
                ..global_filter()
            },
            vec!["llamacpp-b1"],
        ),
        (
            DescriptorEntryFilter {
                descriptor_kind: Some(DescriptorKind::Model),
                ..global_filter()
            },
            vec!["AcmeLM-3B"],
        ),
        (
            DescriptorEntryFilter {
                model_types: [ModelType::Mlx].into(),
                ..global_filter()
            },
            vec!["AcmeLM-3B"],
        ),
        (
            DescriptorEntryFilter {
                model_types: [ModelType::Torch].into(),
                ..global_filter()
            },
            vec![],
        ),
        (
            DescriptorEntryFilter {
                runtime_types: [RuntimeType::LlamacppCliStockTools].into(),
                ..global_filter()
            },
            vec!["llamacpp-b1"],
        ),
        (
            DescriptorEntryFilter {
                runtime_types: [RuntimeType::LlamacppCliStockTools].into(),
                model_types: [ModelType::GgufText].into(),
                ..global_filter()
            },
            vec!["AcmeLM-3B", "llamacpp-b1"],
        ),
    ];
    for (filter, names) in filters {
        let page = store.list_entries(&filter, None, nonzero_usize(10)).await?;
        assert!(page.unreadable.is_empty(), "{:?}", page.unreadable);
        let found: Vec<&str> = page.items.iter().map(|entry| entry.name.as_str()).collect();
        assert_eq!(found, names, "{filter:?}");
    }

    let hits = store.find_by_digests(&[mlx.digest().to_owned()]).await?;
    let hit = hits
        .get(mlx.digest())
        .and_then(|hits| hits.first())
        .context("model digest hit")?;
    assert_eq!(hit.name, model.name);
    assert_eq!(
        hit.member_key,
        DescriptorMemberKey::Model {
            format: ModelFormat::Mlx,
            quantization: QuantizationLabel::try_new("4bit")?,
        }
    );
    Ok(())
}

/// Shared contract for entry renames and member relabels in SQL descriptor
/// catalog records. A refusal changes nothing, and a freed name or label is
/// free at once.
pub async fn assert_descriptor_catalog_rename_contract(
    store: &dyn pipette_store::DescriptorCatalogStore,
) -> anyhow::Result<()> {
    use pipette_plan_types::{
        CatalogName, CatalogScope, DescriptorEntry, DescriptorEntryKind as Kind,
        DescriptorEntryState as State, ModelFormat, NonEmptyVec, OrgId, QuantizationLabel,
    };
    use pipette_store::{AppendOutcome, CreateEntryOutcome, RelabelOutcome, RenameOutcome};

    let global = CatalogScope::Global;
    let org = CatalogScope::Org(OrgId::try_new("org_a")?);
    let name = |s: &str| CatalogName::try_new(s);
    let label = |s: &str| QuantizationLabel::try_new(s);
    let hand_made =
        |n: &str, release: i64, member| a_descriptor_entry(n, Kind::HandMade, release, member);
    let runtime = || a_member("b1", "linux-x64-rocm");

    let gguf = a_model_member("gguf_text", "AcmeLM-3B-GGUF", "f16_q4_0")?;
    let q8_0 = a_model_member("gguf_text", "AcmeLM-3B-Q8-GGUF", "q8_0")?;
    let mlx = a_model_member("mlx", "AcmeLM-3B-MLX", "4bit")?;
    let model = DescriptorEntry {
        members: NonEmptyVec::try_new(vec![gguf.clone(), q8_0.clone(), mlx.clone()])?,
        ..hand_made("AcmeLM-3B", 300, gguf.clone())?
    };
    let fork = hand_made("Fork", 200, runtime()?)?;
    let held = hand_made("Held", 190, runtime()?)?;
    let dead = DescriptorEntry {
        state: State::Tombstoned,
        ..hand_made("Dead", 180, runtime()?)?
    };
    let dead_model = DescriptorEntry {
        state: State::Tombstoned,
        ..hand_made("DeadLM", 170, gguf.clone())?
    };
    let stable = a_descriptor_entry("llamacpp-v1", Kind::Stable, 100, runtime()?)?;
    let daily = a_descriptor_entry("llamacpp-daily-1", Kind::Daily, 90, runtime()?)?;
    let shared = hand_made("Shared", 80, runtime()?)?;
    let org_shared = DescriptorEntry {
        scope: org.clone(),
        ..shared.clone()
    };
    let cup = hand_made("Cup", 70, runtime()?)?;
    let seeded = [
        &model,
        &fork,
        &held,
        &dead,
        &dead_model,
        &stable,
        &daily,
        &shared,
        &org_shared,
        &cup,
    ];
    for entry in seeded {
        let mut live = entry.clone();
        live.state = State::Active;
        assert_eq!(
            store.create_entry(&live).await?,
            CreateEntryOutcome::Created
        );
        if entry.state == State::Tombstoned {
            store
                .set_state(&entry.scope, &entry.name, State::Tombstoned)
                .await?;
        }
    }
    assert!(
        !store
            .fill_member_size(&global, &dead_model.name, gguf.digest(), 4_000)
            .await?
    );

    let renames = [
        ("Missing", "Other", RenameOutcome::NoSuchEntry),
        ("Dead", "Other", RenameOutcome::Tombstoned),
        (
            "llamacpp-v1",
            "Other",
            RenameOutcome::ImporterKind(Kind::Stable),
        ),
        (
            "llamacpp-daily-1",
            "Other",
            RenameOutcome::ImporterKind(Kind::Daily),
        ),
        ("Fork", "Fork", RenameOutcome::SameName),
        ("fork", "Fork", RenameOutcome::SameName),
        (
            "Fork",
            "held",
            RenameOutcome::NameTaken {
                name: held.name.clone(),
                state: State::Active,
            },
        ),
        (
            "Fork",
            "DEAD",
            RenameOutcome::NameTaken {
                name: dead.name.clone(),
                state: State::Tombstoned,
            },
        ),
    ];
    for (from, to, expected) in renames {
        assert_eq!(
            store
                .rename_entry(&global, &name(from)?, &name(to)?)
                .await?,
            expected,
            "rename {from} to {to}"
        );
    }
    let gguf_format = ModelFormat::Gguf;
    let relabels = [
        (
            "Missing",
            gguf_format,
            "f16_q4_0",
            "q4_0",
            RelabelOutcome::NoSuchEntry,
        ),
        (
            "DeadLM",
            gguf_format,
            "f16_q4_0",
            "q4_0",
            RelabelOutcome::Tombstoned,
        ),
        (
            "Fork",
            gguf_format,
            "f16_q4_0",
            "q4_0",
            RelabelOutcome::RuntimeEntry,
        ),
        (
            "AcmeLM-3B",
            gguf_format,
            "q2_k",
            "q4_0",
            RelabelOutcome::NoSuchMember,
        ),
        (
            "AcmeLM-3B",
            ModelFormat::Mlx,
            "f16_q4_0",
            "q4_0",
            RelabelOutcome::NoSuchMember,
        ),
        (
            "AcmeLM-3B",
            gguf_format,
            "f16_q4_0",
            "f16_q4_0",
            RelabelOutcome::SameLabel,
        ),
        (
            "AcmeLM-3B",
            gguf_format,
            "f16_q4_0",
            "q8_0",
            RelabelOutcome::LabelTaken,
        ),
    ];
    for (entry, format, from, to, expected) in relabels {
        assert_eq!(
            store
                .relabel_member(&global, &name(entry)?, format, &label(from)?, &label(to)?)
                .await?,
            expected,
            "relabel {entry}::{format}::{from} to {to}"
        );
    }
    for entry in seeded {
        assert_eq!(
            store.get_entry(&entry.scope, &entry.name).await?.as_ref(),
            Some(entry),
            "a refusal changed {}",
            entry.name
        );
    }

    // Each step renames `from` to `to` in `scope`. A case-only rename keeps the
    // lookup key, so the old spelling still finds the entry.
    let steps = [
        (&global, &fork, "Fork", "fork"),
        (&global, &fork, "fork", "Spoon"),
        (&global, &cup, "Cup", "Mug"),
        (&global, &cup, "Mug", "Cup"),
        (&org, &org_shared, "Shared", "Held"),
    ];
    for (scope, seeded, from, to) in steps {
        let renamed = DescriptorEntry {
            name: name(to)?,
            ..seeded.clone()
        };
        assert_eq!(
            store.rename_entry(scope, &name(from)?, &name(to)?).await?,
            RenameOutcome::Renamed {
                old_name: name(from)?,
                entry: renamed.clone(),
            },
            "rename {from} to {to}"
        );
        assert_eq!(
            store.get_entry(scope, &name(to)?).await?,
            Some(renamed.clone())
        );
        let old = store.get_entry(scope, &name(from)?).await?;
        if name(from)?.key() == name(to)?.key() {
            assert_eq!(old, Some(renamed), "{from} keeps its lookup key");
        } else {
            assert_eq!(old, None, "{from} is free after the rename");
        }
    }
    // The org rename leaves the global entry of the same name in place.
    assert_eq!(
        store.get_entry(&global, &shared.name).await?,
        Some(shared.clone())
    );
    let hits = store
        .find_by_digests(&[fork.members.head().digest().to_owned()])
        .await?;
    let names: BTreeSet<String> = hits
        .values()
        .flatten()
        .map(|hit| hit.name.to_string())
        .collect();
    assert!(
        names.contains("Spoon") && !names.contains("Fork"),
        "{names:?}"
    );
    let new_fork = hand_made("Fork", 60, a_member("b2", "linux-x64-rocm")?)?;
    assert_eq!(
        store.create_entry(&new_fork).await?,
        CreateEntryOutcome::Created
    );

    // Each step relabels the member `format::from` of the model entry. The
    // digest, the position and the descriptor stay the same.
    let relabel_steps = [
        (gguf_format, "f16_q4_0", "q4_0"),
        (ModelFormat::Mlx, "4bit", "8bit"),
        (ModelFormat::Mlx, "8bit", "4bit"),
    ];
    let mut expected = model.clone();
    for (format, from, to) in relabel_steps {
        let members = expected
            .members
            .iter()
            .map(|member| match member.model_key() {
                Some(key) if key == (format, &label(from)?) => {
                    member.relabeled(label(to)?).context("a model member")
                }
                _ => Ok(member.clone()),
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        expected.members = NonEmptyVec::try_new(members)?;
        assert_eq!(
            store
                .relabel_member(&global, &model.name, format, &label(from)?, &label(to)?)
                .await?,
            RelabelOutcome::Relabeled(expected.clone()),
            "relabel {format}::{from} to {to}"
        );
        assert_eq!(
            store.get_entry(&global, &model.name).await?,
            Some(expected.clone())
        );
    }
    let freed = a_model_member("gguf_text", "AcmeLM-3B-F16-GGUF", "f16_q4_0")?;
    expected.members = NonEmptyVec::try_new(
        expected
            .members
            .iter()
            .cloned()
            .chain([freed.clone()])
            .collect(),
    )?;
    assert_eq!(
        store
            .append_members(&global, &model.name, NonEmptyVec::try_new(vec![freed])?)
            .await?,
        AppendOutcome::Appended(expected)
    );
    Ok(())
}

/// Shared contract for [`pipette_store::DescriptorCatalogStore::set_family`].
pub async fn assert_descriptor_catalog_family_contract(
    store: &dyn pipette_store::DescriptorCatalogStore,
) -> anyhow::Result<()> {
    use pipette_plan_types::{
        CatalogName, CatalogScope, DescriptorEntryKind as Kind, DescriptorEntryState as State,
    };
    use pipette_store::{
        CreateEntryOutcome, DescriptorEntryFilter, RenameOutcome, SetFamilyOutcome,
    };

    let global = CatalogScope::Global;
    let name = |s: &str| CatalogName::try_new(s);
    let lfm = name("LFM")?;
    let model = a_descriptor_entry(
        "LFM2.5-1.2B",
        Kind::HandMade,
        300,
        a_model_member("mlx", "LFM2.5-1.2B-MLX", "4bit")?,
    )?
    .with_family(Some(lfm.clone()))?;
    let runtime = a_descriptor_entry(
        "Fork",
        Kind::HandMade,
        200,
        a_member("b1", "linux-x64-rocm")?,
    )?;
    let dead = a_descriptor_entry(
        "Dead-1B",
        Kind::HandMade,
        100,
        a_model_member("mlx", "Dead-1B-MLX", "4bit")?,
    )?;
    for entry in [&model, &runtime, &dead] {
        assert_eq!(
            store.create_entry(entry).await?,
            CreateEntryOutcome::Created
        );
    }
    store
        .set_state(&global, &dead.name, State::Tombstoned)
        .await?;
    let read = || store.get_entry(&global, &model.name);
    assert_eq!(read().await?, Some(model.clone()));
    let listed = store
        .list_entries(
            &DescriptorEntryFilter {
                scopes: [global.clone()].into(),
                ..Default::default()
            },
            None,
            std::num::NonZeroUsize::MIN.saturating_add(9),
        )
        .await?;
    assert!(listed.items.contains(&model), "{:?}", listed.items);

    for (family, shown) in [(None, "LFM2.5"), (Some(&lfm), "LFM")] {
        let expected = model.clone().with_family(family.cloned())?;
        assert_eq!(
            store.set_family(&global, &model.name, family, None).await?,
            SetFamilyOutcome::Set(expected.clone())
        );
        let stored = read().await?.context("the model entry")?;
        assert_eq!(stored, expected);
        assert_eq!(stored.family(), Some(shown));
    }

    // With no override, a rename gives the default family of the new name.
    store.set_family(&global, &model.name, None, None).await?;
    let renamed = name("LFM3-1B")?;
    assert!(matches!(
        store.rename_entry(&global, &model.name, &renamed).await?,
        RenameOutcome::Renamed { .. }
    ));
    let stored = store
        .get_entry(&global, &renamed)
        .await?
        .context("the renamed entry")?;
    assert_eq!(stored.family(), Some("LFM3"));

    let refusals = [
        (&runtime.name, SetFamilyOutcome::RuntimeEntry),
        (&dead.name, SetFamilyOutcome::Tombstoned),
        (&model.name, SetFamilyOutcome::NoSuchEntry),
    ];
    for (target, outcome) in refusals {
        assert_eq!(
            store.set_family(&global, target, Some(&lfm), None).await?,
            outcome,
            "{target}"
        );
    }
    assert_eq!(
        store.get_entry(&global, &runtime.name).await?,
        Some(runtime)
    );
    Ok(())
}

/// Shared contract for [`pipette_store::DescriptorCatalogStore::set_family_logo`],
/// [`pipette_store::DescriptorCatalogStore::family_logos`] and
/// [`pipette_store::DescriptorCatalogStore::family_logos_with_digest`].
pub async fn assert_descriptor_catalog_family_logo_contract(
    store: &dyn pipette_store::DescriptorCatalogStore,
) -> anyhow::Result<()> {
    use pipette_plan_types::{
        CatalogName, CatalogScope, DescriptorEntry, DescriptorEntryKind as Kind,
        DescriptorEntryState as State, FamilyLogo, FamilyLogoDigest, LogoUri, OrgId, Sha256,
    };
    use pipette_store::{CreateEntryOutcome, SetFamilyLogoOutcome as Outcome};

    let global = CatalogScope::Global;
    let org = CatalogScope::Org(OrgId::try_new("org_a")?);
    let name = |s: &str| CatalogName::try_new(s);
    let uri = |file: &str| {
        LogoUri::try_new(if file.starts_with("data:") {
            file.to_owned()
        } else {
            format!("{}{file}", LogoUri::PREFIX)
        })
    };
    let sha256 = |logo: &FamilyLogo| Sha256::try_new(logo.logo_uri.sha256());
    let digests = |logos: &[&FamilyLogo]| -> anyhow::Result<Vec<FamilyLogoDigest>> {
        logos
            .iter()
            .map(|logo| {
                Ok(FamilyLogoDigest {
                    scope: logo.scope.clone(),
                    family: logo.family.clone(),
                    sha256: sha256(logo)?,
                })
            })
            .collect()
    };
    let logo = |scope: &CatalogScope, family: &str, file: &str| -> anyhow::Result<FamilyLogo> {
        Ok(FamilyLogo {
            scope: scope.clone(),
            family: name(family)?,
            logo_uri: uri(file)?,
        })
    };
    let model = |entry: &str, release: i64| {
        a_descriptor_entry(
            entry,
            Kind::HandMade,
            release,
            a_model_member("mlx", &format!("{entry}-MLX"), "4bit")?,
        )
    };
    let lfm = model("LFM2.5-1.2B", 300)?;
    let gemma = model("Gemma3-1B", 250)?.with_family(Some(name("Gemma")?))?;
    let runtime = a_descriptor_entry(
        "Fork",
        Kind::HandMade,
        200,
        a_member("b1", "linux-x64-rocm")?,
    )?;
    let dead = model("Dead-1B", 100)?;
    let acme = DescriptorEntry {
        scope: org.clone(),
        ..model("Acme-1B", 150)?
    };
    for entry in [&lfm, &gemma, &runtime, &dead, &acme] {
        assert_eq!(
            store.create_entry(entry).await?,
            CreateEntryOutcome::Created
        );
    }
    store
        .set_state(&global, &dead.name, State::Tombstoned)
        .await?;
    let sorted = |mut logos: Vec<FamilyLogoDigest>| {
        logos.sort_by_key(|logo| (logo.scope.sql_key().to_owned(), logo.family.key()));
        logos
    };

    // A default family and an override both take a logo. A second write in
    // another case replaces the first.
    for (scope, family, file) in [
        (&global, "lfm2.5", "old.svg"),
        (&global, "LFM2.5", "lfm.svg"),
        (&global, "gemma", "gemma.svg"),
        (&org, "Acme", "data:image/png;base64,QUNNRQ=="),
    ] {
        let expected = logo(scope, family, file)?;
        assert_eq!(
            store
                .set_family_logo(scope, &expected.family, Some(&expected.logo_uri), None)
                .await?,
            Outcome::Set(expected),
            "{scope}/{family}"
        );
    }
    let gemma_logo = logo(&global, "gemma", "gemma.svg")?;
    let lfm_logo = logo(&global, "LFM2.5", "lfm.svg")?;
    let acme_logo = logo(&org, "Acme", "data:image/png;base64,QUNNRQ==")?;
    let global_logos = digests(&[&gemma_logo, &lfm_logo])?;
    assert_eq!(
        sorted(store.family_logos(&[global.clone(), org.clone()]).await?),
        digests(&[&gemma_logo, &lfm_logo, &acme_logo])?
    );

    // A digest finds its logo in any scope, and an unknown digest finds none.
    for found in [&gemma_logo, &acme_logo] {
        assert_eq!(
            store.family_logos_with_digest(&sha256(found)?).await?,
            std::slice::from_ref(found)
        );
    }
    let unknown = Sha256::try_new(uri("unknown.svg")?.sha256())?;
    assert_eq!(store.family_logos_with_digest(&unknown).await?, []);
    let acme_digest = sha256(&acme_logo)?;
    assert_eq!(
        store.family_logo_uri_by_digest(&acme_digest, None).await?,
        Some(acme_logo.logo_uri.clone())
    );
    assert_eq!(
        store
            .family_logo_uri_by_digest(&acme_digest, Some(std::slice::from_ref(&org)))
            .await?,
        Some(acme_logo.logo_uri.clone())
    );
    assert_eq!(
        store
            .family_logo_uri_by_digest(&acme_digest, Some(std::slice::from_ref(&global)))
            .await?,
        None
    );
    assert_eq!(
        store
            .family_logo_uri_by_digest(&acme_digest, Some(&[]))
            .await?,
        None
    );
    assert_eq!(store.family_logo_uri_by_digest(&unknown, None).await?, None);
    assert_eq!(
        sorted(store.family_logos(std::slice::from_ref(&global)).await?),
        global_logos
    );

    // The family of a runtime, a tombstoned entry, a replaced default family
    // and another scope's family take no logo.
    for (scope, family) in [
        (&global, "Fork"),
        (&global, "Dead"),
        (&global, "Gemma3"),
        (&global, "Acme"),
        (&org, "LFM2.5"),
    ] {
        assert_eq!(
            store
                .set_family_logo(scope, &name(family)?, Some(&uri("x.svg")?), None)
                .await?,
            Outcome::NoSuchFamily,
            "{scope}/{family}"
        );
    }

    // A logo stays when the last entry of its family goes.
    store
        .set_state(&global, &gemma.name, State::Tombstoned)
        .await?;
    assert_eq!(
        sorted(store.family_logos(std::slice::from_ref(&global)).await?),
        global_logos
    );

    // A clear ignores case, and a second clear finds nothing to remove.
    let lfm2_5 = name("lfm2.5")?;
    assert_eq!(
        store.set_family_logo(&global, &lfm2_5, None, None).await?,
        Outcome::Cleared(Some(lfm_logo.clone()))
    );
    assert_eq!(
        store.set_family_logo(&global, &lfm2_5, None, None).await?,
        Outcome::Cleared(None)
    );
    assert_eq!(
        sorted(store.family_logos(&[global, org]).await?),
        digests(&[&gemma_logo, &acme_logo])?
    );
    assert_eq!(
        store.family_logos_with_digest(&sha256(&lfm_logo)?).await?,
        []
    );
    Ok(())
}

/// Shared contract for [`pipette_store::DescriptorCatalogStore::merge_entry`].
pub async fn assert_descriptor_catalog_merge_contract(
    store: &dyn pipette_store::DescriptorCatalogStore,
) -> anyhow::Result<()> {
    use pipette_plan_types::{
        CatalogName, CatalogScope, DescriptorEntry, DescriptorEntryKind as Kind,
        DescriptorEntryState as State, EntryError, NonEmptyVec, OrgId,
    };
    use pipette_store::{CreateEntryOutcome, MergeOutcome};

    let global = CatalogScope::Global;
    let org = CatalogScope::Org(OrgId::try_new("org_a")?);
    let name = |s: &str| CatalogName::try_new(s);
    let hand_made =
        |n: &str, release: i64, member| a_descriptor_entry(n, Kind::HandMade, release, member);

    let rocm = a_member("b1", "linux-x64-rocm")?;
    let vulkan = a_member("b1", "linux-x64-vulkan")?;
    let q4_0 = a_model_member("gguf_text", "AcmeLM-GGUF", "q4_0")?;
    let sized_q4_0 = q4_0.clone().with_size_bytes(Some(4));
    let q6_k = a_model_member("gguf_text", "AcmeLM-Q6-GGUF", "q6_k")?.with_size_bytes(Some(6));
    let source_q6_k = q6_k.clone().with_size_bytes(Some(60));
    // The size must move with the member.
    let q8_0 = a_model_member("gguf_text", "AcmeLM-Q8-GGUF", "q8_0")?.with_size_bytes(Some(8));
    let fork = hand_made("Fork", 200, rocm.clone())?;
    let other_build = hand_made("OtherBuild", 195, a_member("b2", "linux-x64-vulkan")?)?;
    let typo_vulkan = hand_made("Vulkn", 190, vulkan.clone())?;
    let org_vulkan = DescriptorEntry {
        scope: org.clone(),
        ..typo_vulkan.clone()
    };
    let model = DescriptorEntry {
        members: NonEmptyVec::try_new(vec![q4_0.clone(), q6_k.clone()])?,
        ..hand_made("AcmeLM", 180, q4_0)?
    }
    .with_family(Some(name("Acme")?))?;
    let typo_model = DescriptorEntry {
        members: NonEmptyVec::try_new(vec![q8_0.clone(), sized_q4_0.clone(), source_q6_k.clone()])?,
        ..hand_made("AcmeLM-Typo", 170, q8_0.clone())?
    }
    .with_family(Some(name("OtherFamily")?))?;
    let clash = hand_made(
        "Clash",
        160,
        a_model_member("gguf_text", "Other-GGUF", "q4_0")?,
    )?;
    let dead = DescriptorEntry {
        state: State::Tombstoned,
        ..hand_made("Dead", 150, a_member("b1", "linux-x64-cuda")?)?
    };
    let stable = a_descriptor_entry("llamacpp-v1", Kind::Stable, 100, rocm.clone())?;
    for entry in [
        &fork,
        &other_build,
        &typo_vulkan,
        &org_vulkan,
        &model,
        &typo_model,
        &clash,
        &dead,
        &stable,
    ] {
        let live = DescriptorEntry {
            state: State::Active,
            ..entry.clone()
        };
        assert_eq!(
            store.create_entry(&live).await?,
            CreateEntryOutcome::Created
        );
        if entry.state == State::Tombstoned {
            store
                .set_state(&entry.scope, &entry.name, State::Tombstoned)
                .await?;
        }
    }

    // A refusal changes neither entry.
    let refusals = [
        (
            "Clash",
            "AcmeLM",
            MergeOutcome::Refused(EntryError::DuplicateModelKey {
                format: pipette_plan_types::ModelFormat::Gguf,
                quantization: pipette_plan_types::QuantizationLabel::try_new("q4_0")?,
            }),
        ),
        (
            "Fork",
            "AcmeLM",
            MergeOutcome::Refused(EntryError::DescriptorKindMismatch),
        ),
        (
            "Fork",
            "OtherBuild",
            MergeOutcome::Refused(EntryError::RuntimeBuildMismatch),
        ),
        ("Fork", "Dead", MergeOutcome::TargetTombstoned),
        (
            "Fork",
            "llamacpp-v1",
            MergeOutcome::TargetImporterKind(Kind::Stable),
        ),
        ("Fork", "Missing", MergeOutcome::TargetMissing),
        (
            "llamacpp-v1",
            "Fork",
            MergeOutcome::ImporterKind(Kind::Stable),
        ),
        ("Dead", "Fork", MergeOutcome::Tombstoned),
        ("Missing", "Fork", MergeOutcome::NoSuchEntry),
    ];
    for (from, into, expected) in refusals {
        assert_eq!(
            store
                .merge_entry(&global, &name(from)?, &name(into)?)
                .await?,
            expected,
            "{from} into {into}"
        );
    }
    assert_eq!(
        store.get_entry(&global, &name("Clash")?).await?,
        Some(clash)
    );
    assert_eq!(
        store.get_entry(&global, &name("Fork")?).await?,
        Some(fork.clone())
    );
    assert_eq!(
        store.get_entry(&global, &other_build.name).await?,
        Some(other_build)
    );

    // A runtime merge appends the new flavor, and leaves the other scope alone.
    let MergeOutcome::Merged {
        old_name,
        entry,
        merge,
    } = store
        .merge_entry(&global, &name("VULKN")?, &name("fork")?)
        .await?
    else {
        anyhow::bail!("Vulkn must merge into Fork");
    };
    assert_eq!(old_name, typo_vulkan.name);
    assert_eq!(entry.name, fork.name);
    assert_eq!(&*entry.members, [rocm.clone(), vulkan.clone()].as_slice());
    assert_eq!(merge.moved, vec![vulkan.clone()]);
    assert!(merge.skipped.is_empty());
    assert_eq!(store.get_entry(&global, &fork.name).await?, Some(entry));
    assert_eq!(store.get_entry(&global, &typo_vulkan.name).await?, None);
    assert_eq!(
        store.get_entry(&org, &org_vulkan.name).await?,
        Some(org_vulkan)
    );
    let hits = store.find_by_digests(&[vulkan.digest().to_owned()]).await?;
    let mut holders = hits
        .values()
        .flatten()
        .map(|hit| (hit.scope.clone(), hit.name.to_string()))
        .collect::<Vec<_>>();
    holders.sort_by(|a, b| a.1.cmp(&b.1).then(a.0.sql_key().cmp(b.0.sql_key())));
    assert_eq!(
        holders,
        vec![
            (global.clone(), "Fork".to_owned()),
            (org.clone(), "Vulkn".to_owned()),
        ]
    );

    // Duplicate members fill missing sizes and keep sizes already recorded.
    let MergeOutcome::Merged { entry, merge, .. } = store
        .merge_entry(&global, &typo_model.name, &model.name)
        .await?
    else {
        anyhow::bail!("AcmeLM-Typo must merge into AcmeLM");
    };
    assert_eq!(
        entry.members.as_ref(),
        [sized_q4_0.clone(), q6_k, q8_0.clone()]
    );
    assert_eq!(merge.moved, vec![q8_0]);
    assert_eq!(merge.skipped, vec![sized_q4_0, source_q6_k]);
    assert_eq!(entry.family, model.family);
    assert_eq!(store.get_entry(&global, &model.name).await?, Some(entry));

    // The names of the merged entries are free.
    for freed in [&typo_vulkan, &typo_model] {
        assert_eq!(
            store.create_entry(freed).await?,
            CreateEntryOutcome::Created
        );
    }
    Ok(())
}

/// Shared contract for SQL descriptor catalog records.
pub async fn assert_descriptor_catalog_store_contract(
    store: &dyn pipette_store::DescriptorCatalogStore,
) -> anyhow::Result<()> {
    use pipette_plan_types::{
        CatalogName, CatalogScope, DescriptorEntryKind as Kind, DescriptorEntryState as State,
        NonEmptyVec,
    };
    use pipette_store::{
        AppendOutcome, CatalogEntryKey, CreateEntryOutcome, DescriptorEntryFilter,
        DescriptorEntryPage, SetStateOutcome, TransitionOutcome, UnknownCursorError,
    };

    fn entry_names(page: &DescriptorEntryPage) -> Vec<&str> {
        page.items.iter().map(|entry| entry.name.as_str()).collect()
    }

    let global = CatalogScope::Global;
    let global_filter = || DescriptorEntryFilter {
        scopes: [CatalogScope::Global].into(),
        ..Default::default()
    };

    let first = a_descriptor_entry(
        "Foo-1",
        Kind::Stable,
        100,
        a_member("b1", "linux-x64-rocm")?,
    )?;
    let first_member = first.members.first().context("first member")?.clone();
    assert_eq!(
        store.create_entry(&first).await?,
        CreateEntryOutcome::Created
    );
    assert_eq!(
        store
            .get_entry(&global, &CatalogName::try_new("fOo-1")?)
            .await?,
        Some(first.clone())
    );
    let lower = a_descriptor_entry(
        "foo-1",
        Kind::Stable,
        100,
        a_member("b2", "linux-x64-rocm")?,
    )?;
    assert_eq!(
        store.create_entry(&lower).await?,
        CreateEntryOutcome::NameTaken {
            name: first.name.clone(),
            state: State::Active
        }
    );

    assert_eq!(
        store
            .append_members(
                &global,
                &first.name,
                NonEmptyVec::try_new(vec![first_member.clone()])?
            )
            .await?,
        AppendOutcome::DuplicateFlavor("linux-x64-rocm".into())
    );
    let second = a_member("b1", "macos-arm64")?;
    assert_eq!(
        store
            .append_members(
                &global,
                &first.name,
                NonEmptyVec::try_new(vec![second.clone()])?
            )
            .await?,
        AppendOutcome::Appended(pipette_plan_types::DescriptorEntry {
            members: NonEmptyVec::try_new(vec![first_member.clone(), second.clone()])?,
            ..first.clone()
        })
    );
    let current = store
        .get_entry(&global, &first.name)
        .await?
        .context("entry after append")?;
    assert_eq!(
        current.members.as_ref(),
        [first_member.clone(), second.clone()]
    );
    let batch = [a_member("b1", "custom-a")?, a_member("b1", "custom-b")?];
    assert_eq!(
        store
            .append_members(
                &global,
                &first.name,
                NonEmptyVec::try_new(vec![batch[0].clone(), batch[0].clone()])?
            )
            .await?,
        AppendOutcome::DuplicateFlavor("custom-a".into())
    );
    assert_eq!(
        store
            .append_members(&global, &first.name, NonEmptyVec::try_new(batch.to_vec())?)
            .await?,
        AppendOutcome::Appended(pipette_plan_types::DescriptorEntry {
            members: NonEmptyVec::try_new(vec![
                first_member.clone(),
                second.clone(),
                batch[0].clone(),
                batch[1].clone(),
            ])?,
            ..first.clone()
        })
    );
    let current = store
        .get_entry(&global, &first.name)
        .await?
        .context("entry after batch append")?;
    assert_eq!(
        current.members.as_ref(),
        [
            first_member.clone(),
            second.clone(),
            batch[0].clone(),
            batch[1].clone()
        ]
    );
    assert_eq!(
        store
            .append_members(
                &global,
                &first.name,
                NonEmptyVec::try_new(vec![second.clone()])?
            )
            .await?,
        AppendOutcome::DuplicateFlavor("macos-arm64".into())
    );
    let missing = CatalogName::try_new("missing")?;
    assert_eq!(
        store
            .append_members(
                &global,
                &missing,
                NonEmptyVec::try_new(vec![a_member("b3", "macos-arm64")?])?
            )
            .await?,
        AppendOutcome::NoSuchEntry
    );
    let other_runtime = serde_json::from_value(serde_json::json!({"type":"apple_foundation"}))?;
    let other_member = pipette_plan_types::DescriptorMember::new(other_runtime, Timestamp::now())?;
    assert_eq!(
        store
            .append_members(
                &global,
                &first.name,
                NonEmptyVec::try_new(vec![other_member])?
            )
            .await?,
        AppendOutcome::RuntimeTypeMismatch
    );

    let daily = a_descriptor_entry("daily-1", Kind::Daily, 300, first_member.clone())?;
    let tie = a_descriptor_entry(
        "another-1",
        Kind::Stable,
        300,
        a_member("b4", "linux-x64-rocm")?,
    )?;
    assert_eq!(
        store.create_entry(&daily).await?,
        CreateEntryOutcome::Created
    );
    assert_eq!(store.create_entry(&tie).await?, CreateEntryOutcome::Created);
    assert!(
        store
            .list_entries(&DescriptorEntryFilter::default(), None, nonzero_usize(10))
            .await?
            .items
            .is_empty()
    );
    let expected = ["another-1", "daily-1", "Foo-1"];
    for size in [1, 2, 10] {
        let mut seen = Vec::new();
        let mut after = None;
        loop {
            let page = store
                .list_entries(&global_filter(), after.as_ref(), nonzero_usize(size))
                .await?;
            assert!(page.unreadable.is_empty(), "{:?}", page.unreadable);
            seen.extend(page.items.into_iter().map(|entry| entry.name.to_string()));
            after = page.resume_after;
            if after.is_none() {
                break;
            }
        }
        assert_eq!(seen, expected);
    }
    let unknown = CatalogEntryKey {
        scope: CatalogScope::Global,
        name: CatalogName::try_new("never-1")?,
    };
    let error = store
        .list_entries(&global_filter(), Some(&unknown), nonzero_usize(10))
        .await
        .err()
        .context("an unknown cursor must be refused")?;
    assert_eq!(
        error
            .downcast_ref::<UnknownCursorError>()
            .map(|e| &e.cursor),
        Some(&unknown),
        "{error:#}"
    );
    let filters = [
        (
            DescriptorEntryFilter {
                kinds: [Kind::Daily].into(),
                ..global_filter()
            },
            vec!["daily-1"],
        ),
        (
            DescriptorEntryFilter {
                states: [State::Active].into(),
                ..global_filter()
            },
            expected.to_vec(),
        ),
        (
            DescriptorEntryFilter {
                runtime_types: [pipette_plan_types::RuntimeType::LlamacppCliStockTools].into(),
                ..global_filter()
            },
            expected.to_vec(),
        ),
        (
            DescriptorEntryFilter {
                runtime_types: [pipette_plan_types::RuntimeType::AppleFoundation].into(),
                ..global_filter()
            },
            vec![],
        ),
        (
            DescriptorEntryFilter {
                name_prefix: Some("DAI".into()),
                ..global_filter()
            },
            vec!["daily-1"],
        ),
    ];
    for (filter, names) in filters {
        let page = store.list_entries(&filter, None, nonzero_usize(10)).await?;
        assert_eq!(entry_names(&page), names);
    }
    let hits = store
        .find_by_digests(&[first_member.digest().to_owned()])
        .await?;
    let mut names = hits
        .get(first_member.digest())
        .context("digest hits")?
        .iter()
        .map(|hit| hit.name.as_str())
        .collect::<Vec<_>>();
    names.sort_unstable();
    assert_eq!(names, ["Foo-1", "daily-1"]);

    let flavorless = pipette_plan_types::DescriptorMember::new(
        serde_json::from_value(serde_json::json!({"type":"apple_foundation"}))?,
        jiff::Timestamp::from_second(100).context("valid added time")?,
    )?;
    let plain = a_descriptor_entry("plain-1", Kind::HandMade, 50, flavorless.clone())?;
    assert_eq!(
        store.create_entry(&plain).await?,
        CreateEntryOutcome::Created
    );
    assert_eq!(
        store
            .append_members(
                &global,
                &plain.name,
                NonEmptyVec::try_new(vec![flavorless])?
            )
            .await?,
        AppendOutcome::DuplicateDigest(
            plain
                .members
                .first()
                .context("plain member")?
                .digest()
                .to_owned()
        )
    );

    assert_eq!(
        store.set_state(&global, &missing, State::Hidden).await?,
        SetStateOutcome::NoSuchEntry
    );
    assert_eq!(
        store.set_state(&global, &daily.name, State::Active).await?,
        SetStateOutcome::Unchanged
    );
    assert_eq!(
        store.set_state(&global, &daily.name, State::Hidden).await?,
        SetStateOutcome::Changed {
            from: State::Active
        }
    );
    let hidden = store
        .list_entries(
            &DescriptorEntryFilter {
                states: [State::Hidden].into(),
                ..global_filter()
            },
            None,
            nonzero_usize(10),
        )
        .await?;
    assert_eq!(entry_names(&hidden), ["daily-1"]);

    assert_eq!(
        store
            .transition_state(&global, &missing, State::Active, State::Pinned)
            .await?,
        TransitionOutcome::NoSuchEntry
    );
    assert_eq!(
        store
            .transition_state(&global, &daily.name, State::Active, State::Pinned)
            .await?,
        TransitionOutcome::UnexpectedState(State::Hidden)
    );
    assert_eq!(
        store
            .get_entry(&global, &daily.name)
            .await?
            .context("daily entry")?
            .state,
        State::Hidden
    );
    assert_eq!(
        store
            .transition_state(&global, &daily.name, State::Hidden, State::Pinned)
            .await?,
        TransitionOutcome::Changed
    );
    assert_eq!(
        store
            .get_entry(&global, &daily.name)
            .await?
            .context("daily entry")?
            .state,
        State::Pinned
    );
    assert_eq!(
        store
            .transition_state(&global, &daily.name, State::Pinned, State::Hidden)
            .await?,
        TransitionOutcome::Changed
    );

    assert_eq!(
        store
            .set_state(&global, &first.name, State::Tombstoned)
            .await?,
        SetStateOutcome::Changed {
            from: State::Active
        }
    );
    assert_eq!(
        store.set_state(&global, &first.name, State::Active).await?,
        SetStateOutcome::Tombstoned
    );
    assert_eq!(
        store
            .transition_state(&global, &first.name, State::Active, State::Pinned)
            .await?,
        TransitionOutcome::Tombstoned
    );
    assert_eq!(
        store
            .transition_state(&global, &first.name, State::Tombstoned, State::Active)
            .await?,
        TransitionOutcome::Tombstoned
    );
    assert_eq!(
        store
            .append_members(
                &global,
                &first.name,
                NonEmptyVec::try_new(vec![a_member("b5", "windows-x64")?])?
            )
            .await?,
        AppendOutcome::Tombstoned
    );
    let upper = a_descriptor_entry("FOO-1", Kind::Daily, 400, a_member("b6", "linux-x64-rocm")?)?;
    assert_eq!(
        store
            .get_entry(&global, &first.name)
            .await?
            .context("tombstoned entry")?
            .state,
        State::Tombstoned
    );
    let hits = store
        .find_by_digests(&[first_member.digest().to_owned()])
        .await?;
    assert!(
        hits.get(first_member.digest())
            .context("tombstoned digest hit")?
            .iter()
            .any(|hit| hit.name == first.name && hit.state == State::Tombstoned)
    );
    assert_eq!(
        store.create_entry(&upper).await?,
        CreateEntryOutcome::NameTaken {
            name: first.name.clone(),
            state: State::Tombstoned
        }
    );

    let org_a = CatalogScope::Org(pipette_plan_types::OrgId::try_new("org_a")?);
    let org_b = CatalogScope::Org(pipette_plan_types::OrgId::try_new("org_b")?);
    let mut in_a = first.clone();
    in_a.scope = org_a.clone();
    in_a.kind = Kind::HandMade;
    in_a.state = State::Active;
    let mut in_b = in_a.clone();
    in_b.scope = org_b.clone();
    assert_eq!(
        store.create_entry(&in_a).await?,
        CreateEntryOutcome::Created
    );
    assert_eq!(
        store.create_entry(&in_b).await?,
        CreateEntryOutcome::Created
    );
    assert_eq!(
        store.get_entry(&org_a, &in_a.name).await?,
        Some(in_a.clone())
    );
    assert_eq!(
        store.get_entry(&org_b, &in_b.name).await?,
        Some(in_b.clone())
    );
    let mut duplicate = in_a.clone();
    duplicate.name = CatalogName::try_new("fOO-1")?;
    assert_eq!(
        store.create_entry(&duplicate).await?,
        CreateEntryOutcome::NameTaken {
            name: in_a.name.clone(),
            state: State::Active,
        }
    );
    let mut invalid = in_a.clone();
    invalid.name = CatalogName::try_new("invalid-kind")?;
    invalid.kind = Kind::Daily;
    assert!(store.create_entry(&invalid).await.is_err());
    invalid.kind = Kind::HandMade;
    invalid.created_by = pipette_plan_types::DescriptorEntryCreator::ImporterLlamacpp;
    assert!(store.create_entry(&invalid).await.is_err());

    let scopes: std::collections::BTreeSet<_> =
        [global.clone(), org_a.clone(), org_b.clone()].into();
    let mut after = None;
    let mut seen = Vec::new();
    loop {
        let page = store
            .list_entries(
                &DescriptorEntryFilter {
                    scopes: scopes.clone(),
                    ..Default::default()
                },
                after.as_ref(),
                nonzero_usize(1),
            )
            .await?;
        seen.extend(
            page.items
                .into_iter()
                .map(|entry| (entry.scope, entry.name.key())),
        );
        after = page.resume_after;
        if after.is_none() {
            break;
        }
    }
    [&global, &org_a, &org_b].into_iter().for_each(|scope| {
        assert!(seen.contains(&(scope.clone(), first.name.key())));
    });
    assert_eq!(seen.len(), 6);
    let hits = store
        .find_by_digests(&[first_member.digest().to_owned()])
        .await?;
    let hit_scopes = hits
        .get(first_member.digest())
        .context("scoped digest hits")?
        .iter()
        .filter(|hit| hit.name.key() == first.name.key())
        .map(|hit| hit.scope.clone())
        .collect::<Vec<_>>();
    [&global, &org_a, &org_b].into_iter().for_each(|scope| {
        assert!(hit_scopes.contains(scope));
    });

    assert_eq!(
        store
            .set_state(&org_b, &in_b.name, State::Tombstoned)
            .await?,
        SetStateOutcome::Changed {
            from: State::Active
        }
    );
    assert_eq!(
        store.create_entry(&in_b).await?,
        CreateEntryOutcome::NameTaken {
            name: in_b.name.clone(),
            state: State::Tombstoned
        }
    );
    assert_eq!(
        store
            .live_entries_in_org(org_b.org_id().context("org b")?)
            .await?,
        Vec::<CatalogName>::new()
    );
    assert_eq!(
        store
            .live_entries_in_org(org_a.org_id().context("org a")?)
            .await?,
        vec![in_a.name.clone()]
    );
    store
        .delete_tombstones_in_org(org_b.org_id().context("org b")?)
        .await?;
    assert!(store.get_entry(&org_b, &in_b.name).await?.is_none());
    assert!(store.get_entry(&org_a, &in_a.name).await?.is_some());
    Ok(())
}

/// Shared contract for [`TodoStore`]. `store` must be empty. `now` sets every
/// deadline and lease expiry. Give `now` a sub-second part, as
/// `Config::lease_expiry_from` does. Every write goes through the trait.
///
/// The pieces share the one store. Each piece names its jobs `{piece}-…` and
/// its clients `{piece}_…`. It reads only the keys in that namespace. A piece
/// writes a marker only for a job that it queued first, as a SQL store with
/// foreign keys to the job needs. A SQL caller must also register client
/// `live_c1` before the liveness round trip.
pub async fn assert_todo_store_contract(
    store: &dyn TodoStore,
    now: Timestamp,
) -> anyhow::Result<()> {
    assert_todo_job_contract(store, now).await.context("jobs")?;
    assert_todo_targeted_reads(store, now)
        .await
        .context("targeted reads")?;
    assert_todo_marker_idempotent_deletes(store)
        .await
        .context("marker idempotent deletes")?;
    assert_todo_denied_round_trip(store, now)
        .await
        .context("denied round trip")?;
    assert_todo_pending_reindex_round_trip(store)
        .await
        .context("pending-reindex round trip")?;
    assert_todo_lost_leases_round_trip(store, now)
        .await
        .context("lost leases round trip")?;
    assert_todo_liveness_round_trip(store)
        .await
        .context("liveness round trip")?;
    assert_todo_eligible_index(store, now)
        .await
        .context("eligible index")?;
    Ok(())
}

/// The job half of the queue contract. Each piece uses its own namespace.
/// Give `now` a sub-second part to check timestamp normalization.
pub async fn assert_todo_job_contract(store: &dyn TodoStore, now: Timestamp) -> anyhow::Result<()> {
    anyhow::ensure!(
        now.subsec_nanosecond() != 0,
        "the contract needs a `now` with a sub-second part, got {now}"
    );
    assert_todo_tmp_and_promote(store, now)
        .await
        .context("tmp and promote")?;
    assert_todo_avail_order(store, now)
        .await
        .context("avail order")?;
    assert_todo_job_scoped_reads(store, now)
        .await
        .context("job-scoped reads")?;
    assert_todo_claim_then_gone(store, now)
        .await
        .context("claim then gone")?;
    assert_todo_renew_branches(store, now)
        .await
        .context("renew branches")?;
    assert_todo_recycle(store, now).await.context("recycle")?;
    assert_todo_lost_recycle_race(store, now)
        .await
        .context("lost recycle race")?;
    assert_todo_sub_second_lease_round_trip(store, now)
        .await
        .context("sub-second lease round trip")?;
    assert_todo_redate(store, now).await.context("redate")?;
    assert_todo_job_idempotent_deletes(store, now)
        .await
        .context("idempotent deletes")?;
    assert_todo_stale_tmp(store, now)
        .await
        .context("stale tmp")?;
    Ok(())
}

/// The job `{piece}-{name}`.
fn todo_job(piece: &str, name: &str) -> anyhow::Result<JobId> {
    Ok(JobId::try_new(format!("{piece}-{name}"))?)
}

/// The client `{piece}_{name}`.
fn todo_client(piece: &str, name: &str) -> anyhow::Result<ClientId> {
    Ok(ClientId::try_new(format!("{piece}_{name}"))?)
}

/// Whether `id` starts with a job id of `piece`, as [`todo_job`] names it.
fn of_job(piece: &str, id: &str) -> bool {
    id.starts_with(&format!("{piece}-"))
}

/// Whether `id` starts with a client id of `piece`, as [`todo_client`] names it.
fn of_client(piece: &str, id: &str) -> bool {
    id.starts_with(&format!("{piece}_"))
}

/// `at` without its sub-second part: the precision of every queue key.
fn whole_second(at: Timestamp) -> Timestamp {
    at - jiff::SignedDuration::from_nanos(i64::from(at.subsec_nanosecond()))
}

/// A job deadline `days` after `now`, in whole seconds as ingestion writes it.
fn todo_deadline(now: Timestamp, days: i64) -> ExpiresAt {
    ExpiresAt::At(whole_second(now) + jiff::SignedDuration::from_hours(24 * days))
}

/// A lease that expires five minutes after `now`, with the sub-second part of `now`.
fn todo_lease(now: Timestamp) -> Timestamp {
    now + jiff::SignedDuration::from_mins(5)
}

fn todo_body(job_id: &JobId, expires_at: ExpiresAt) -> serde_json::Value {
    serde_json::json!({ "job_id": job_id.as_str(), "expires_at": expires_at.to_string() })
}

/// Stage `body` and promote it, as ingestion does.
async fn enqueue_body(
    store: &dyn TodoStore,
    job_id: &JobId,
    expires_at: ExpiresAt,
    body: &serde_json::Value,
) -> anyhow::Result<()> {
    store.write_tmp(job_id, body).await?;
    store.promote_avail(job_id, expires_at, None).await
}

/// Queue the job with a [`todo_body`], and return the body.
async fn enqueue(
    store: &dyn TodoStore,
    job_id: &JobId,
    expires_at: ExpiresAt,
) -> anyhow::Result<serde_json::Value> {
    let body = todo_body(job_id, expires_at);
    enqueue_body(store, job_id, expires_at, &body).await?;
    Ok(body)
}

/// Claim a job that no other caller races for, and return its body.
async fn claim(
    store: &dyn TodoStore,
    job_id: &JobId,
    expires_at: ExpiresAt,
    client_id: &ClientId,
    lease_expiry: Timestamp,
) -> anyhow::Result<serde_json::Value> {
    match store
        .claim_job(job_id, expires_at, client_id, lease_expiry)
        .await?
    {
        ClaimResult::Claimed(body) => Ok(body),
        ClaimResult::Gone => anyhow::bail!("claim of {job_id} found no avail entry"),
    }
}

/// The available entries of the jobs of `piece`, in the order of the listing.
async fn avail_of(store: &dyn TodoStore, piece: &str) -> anyhow::Result<Vec<AvailEntry>> {
    Ok(store
        .list_avail_entries()
        .await?
        .into_iter()
        .filter(|entry| of_job(piece, entry.job_id.as_str()))
        .collect())
}

/// Returns the available entry for `job_id`, if one exists.
async fn avail_entry(store: &dyn TodoStore, job_id: &JobId) -> anyhow::Result<Option<AvailEntry>> {
    Ok(store
        .avail_for_jobs(std::slice::from_ref(job_id))
        .await?
        .into_iter()
        .next())
}

fn entry(job_id: &JobId, expires_at: ExpiresAt) -> AvailEntry {
    AvailEntry {
        job_id: job_id.clone(),
        expires_at,
    }
}

/// The leases of the clients of `piece`, sorted by job ID.
async fn leased_of(store: &dyn TodoStore, piece: &str) -> anyhow::Result<Vec<Lease>> {
    let mut leases: Vec<Lease> = store
        .list_leases()
        .await?
        .into_iter()
        .filter(|lease| of_client(piece, lease.client_id.as_str()))
        .collect();
    leases.sort_by(|a, b| a.job_id.cmp(&b.job_id));
    Ok(leases)
}

/// A staged body is not claimable until the promote. The promote consumes the
/// staged body. A promote with no staged body is an error.
pub async fn assert_todo_tmp_and_promote(
    store: &dyn TodoStore,
    now: Timestamp,
) -> anyhow::Result<()> {
    let job = todo_job("promote", "job")?;
    let exp = todo_deadline(now, 30);
    let body = todo_body(&job, exp);

    store.write_tmp(&job, &body).await?;
    assert!(avail_of(store, "promote").await?.is_empty());
    assert_eq!(store.get_avail_by_job(&job).await?, None);

    store.promote_avail(&job, exp, None).await?;
    assert_eq!(avail_of(store, "promote").await?, vec![entry(&job, exp)]);
    assert_eq!(store.get_avail(&job, exp).await?, Some(body));
    // This piece runs first, so the promoted body is the only one staged.
    assert_eq!(
        store.delete_stale_tmp(Duration::ZERO).await?,
        0,
        "the promote left {job} staged"
    );

    let unstaged = todo_job("promote", "unstaged")?;
    assert!(store.promote_avail(&unstaged, exp, None).await.is_err());
    assert_eq!(store.get_avail_by_job(&unstaged).await?, None);
    Ok(())
}

/// `list_avail_entries` is in byte order of the job ID, and the deadline has
/// no effect on the order. `order-B` sorts before `order-b`, as upper case
/// sorts before lower case in byte order.
pub async fn assert_todo_avail_order(store: &dyn TodoStore, now: Timestamp) -> anyhow::Result<()> {
    let never = todo_job("order", "B")?;
    let dated = todo_job("order", "a")?;
    let last = todo_job("order", "b")?;
    let prefix = todo_job("order", "job")?;
    let longer = todo_job("order", "job-a")?;
    let (dated_exp, last_exp) = (todo_deadline(now, 2), todo_deadline(now, 1));
    // Queued out of order, so the expectation pins the sort.
    enqueue(store, &last, last_exp).await?;
    enqueue(store, &dated, dated_exp).await?;
    enqueue(store, &never, ExpiresAt::Never).await?;
    enqueue(store, &longer, ExpiresAt::Never).await?;
    enqueue(store, &prefix, ExpiresAt::Never).await?;

    assert_eq!(
        avail_of(store, "order").await?,
        vec![
            entry(&never, ExpiresAt::Never),
            entry(&dated, dated_exp),
            entry(&last, last_exp),
            entry(&prefix, ExpiresAt::Never),
            entry(&longer, ExpiresAt::Never),
        ]
    );
    Ok(())
}

/// Each read by job id alone sees its own job's entry and no other. A job id
/// that is a prefix of another does not match the longer one.
pub async fn assert_todo_job_scoped_reads(
    store: &dyn TodoStore,
    now: Timestamp,
) -> anyhow::Result<()> {
    let mine = todo_job("scope", "job")?;
    let longer = todo_job("scope", "job1")?;
    let prefix = todo_job("scope", "jo")?;
    let exp = todo_deadline(now, 3);
    let mine_body = enqueue(store, &mine, exp).await?;
    let longer_body = enqueue(store, &longer, ExpiresAt::Never).await?;

    assert_eq!(store.get_avail_by_job(&mine).await?, Some(mine_body));
    assert_eq!(avail_entry(store, &mine).await?, Some(entry(&mine, exp)));
    assert_eq!(store.get_avail_by_job(&prefix).await?, None);
    assert_eq!(avail_entry(store, &prefix).await?, None);

    store.delete_avail_by_job(&mine).await?;
    assert_eq!(store.get_avail_by_job(&mine).await?, None);
    assert_eq!(avail_entry(store, &mine).await?, None);
    assert_eq!(
        store.get_avail_by_job(&longer).await?,
        Some(longer_body.clone())
    );
    assert_eq!(
        store.get_avail(&longer, ExpiresAt::Never).await?,
        Some(longer_body)
    );

    store.delete_avail(&longer, ExpiresAt::Never).await?;
    assert!(avail_of(store, "scope").await?.is_empty());
    Ok(())
}

/// A claim moves the job from `avail/` to the client's lease and returns the
/// body. A second claim finds nothing to move.
pub async fn assert_todo_claim_then_gone(
    store: &dyn TodoStore,
    now: Timestamp,
) -> anyhow::Result<()> {
    let job = todo_job("claim", "job")?;
    let client = todo_client("claim", "c1")?;
    let other = todo_client("claim", "c2")?;
    let lease = todo_lease(now);
    let body = enqueue(store, &job, ExpiresAt::Never).await?;

    assert_eq!(
        claim(store, &job, ExpiresAt::Never, &client, lease).await?,
        body
    );
    assert!(avail_of(store, "claim").await?.is_empty());
    assert_eq!(store.get_avail_by_job(&job).await?, None);
    assert_eq!(
        leased_of(store, "claim").await?,
        vec![Lease {
            job_id: job.clone(),
            expires_at: ExpiresAt::Never,
            client_id: client.clone(),
            lease_expiry: whole_second(lease),
        }]
    );
    assert_eq!(
        store.leases_for_client(&client).await?,
        vec![Lease {
            job_id: job.clone(),
            expires_at: ExpiresAt::Never,
            client_id: client.clone(),
            lease_expiry: whole_second(lease),
        }]
    );
    assert_eq!(
        store
            .get_leased(&job, ExpiresAt::Never, &client, lease)
            .await?,
        Some(body)
    );
    assert_eq!(
        store
            .get_leased(&job, ExpiresAt::Never, &other, lease)
            .await?,
        None
    );
    assert!(store.leases_for_client(&other).await?.is_empty());

    // The second claim names another client. With the same client and lease,
    // the S3 rename retry finds the first claim's lease and answers `Claimed`.
    assert!(matches!(
        store
            .claim_job(&job, ExpiresAt::Never, &other, lease)
            .await?,
        ClaimResult::Gone
    ));

    store
        .delete_lease(&job, ExpiresAt::Never, &client, lease)
        .await?;
    assert!(leased_of(store, "claim").await?.is_empty());
    Ok(())
}

/// A renewal moves the client's own lease to the new expiry and reports the
/// job's deadline. A lease of another client is `WrongClient`. A job with no
/// lease is `NotFound`, whether it is queued or absent.
pub async fn assert_todo_renew_branches(
    store: &dyn TodoStore,
    now: Timestamp,
) -> anyhow::Result<()> {
    let client = todo_client("renew", "c1")?;
    let other = todo_client("renew", "c2")?;
    let old = todo_lease(now);
    let new = old + jiff::SignedDuration::from_mins(5);

    // The dated case catches a renewal that writes a constant `never`.
    let mut renewed: Vec<Lease> = futures::stream::iter([
        ("never", ExpiresAt::Never),
        ("dated", todo_deadline(now, 4)),
    ])
    .map(anyhow::Ok)
    .and_then(|(name, exp)| {
        let client = &client;
        async move {
            let job = todo_job("renew", name)?;
            enqueue(store, &job, exp).await?;
            claim(store, &job, exp, client, old).await?;
            assert_eq!(
                store
                    .renew_lease(&job, client, new, LeaseRenewal::Heartbeat)
                    .await?,
                RenewLeaseResult::Renewed(exp)
            );
            Ok(Lease {
                job_id: job,
                expires_at: exp,
                client_id: client.clone(),
                lease_expiry: whole_second(new),
            })
        }
    })
    .try_collect()
    .await?;
    renewed.sort_by(|a, b| a.job_id.cmp(&b.job_id));
    let mut listed = store.leases_for_client(&client).await?;
    listed.sort_by(|a, b| a.job_id.cmp(&b.job_id));
    assert_eq!(listed, renewed);

    let wrong = todo_job("renew", "wrong")?;
    enqueue(store, &wrong, ExpiresAt::Never).await?;
    claim(store, &wrong, ExpiresAt::Never, &other, old).await?;
    assert_eq!(
        store
            .renew_lease(&wrong, &client, new, LeaseRenewal::Heartbeat)
            .await?,
        RenewLeaseResult::WrongClient
    );
    assert_eq!(
        store.leases_for_client(&other).await?,
        vec![Lease {
            job_id: wrong.clone(),
            expires_at: ExpiresAt::Never,
            client_id: other.clone(),
            lease_expiry: whole_second(old),
        }]
    );

    let queued = todo_job("renew", "queued")?;
    enqueue(store, &queued, ExpiresAt::Never).await?;
    assert_eq!(
        store
            .renew_lease(&queued, &client, new, LeaseRenewal::Heartbeat)
            .await?,
        RenewLeaseResult::NotFound
    );
    assert_eq!(
        store
            .renew_lease(
                &todo_job("renew", "absent")?,
                &client,
                new,
                LeaseRenewal::Heartbeat
            )
            .await?,
        RenewLeaseResult::NotFound
    );
    Ok(())
}

/// A recycle puts the job back at the exact `avail/` key that the claim took.
/// The deadline comes from the lease key. The body names another deadline,
/// and the recycle ignores it. A recycle of a job that the store does not hold is `Gone`.
pub async fn assert_todo_recycle(store: &dyn TodoStore, now: Timestamp) -> anyhow::Result<()> {
    let client = todo_client("recycle", "c1")?;
    let lease = todo_lease(now);
    for (name, exp) in [
        ("never", ExpiresAt::Never),
        ("dated", todo_deadline(now, 5)),
    ] {
        let job = todo_job("recycle", name)?;
        let body = serde_json::json!({ "job_id": job.as_str(), "expires_at": "20991231T000000Z" });
        enqueue_body(store, &job, exp, &body).await?;
        claim(store, &job, exp, &client, lease).await?;

        assert_eq!(
            store.recycle_lease(&job, exp, &client, lease).await?,
            RecycleResult::Recycled
        );
        assert_eq!(avail_entry(store, &job).await?, Some(entry(&job, exp)));
        assert_eq!(store.get_avail(&job, exp).await?, Some(body));
    }
    assert!(store.leases_for_client(&client).await?.is_empty());

    let absent = todo_job("recycle", "absent")?;
    assert_eq!(
        store
            .recycle_lease(&absent, ExpiresAt::Never, &client, lease)
            .await?,
        RecycleResult::Gone
    );
    assert_eq!(avail_entry(store, &absent).await?, None);
    Ok(())
}

/// A second recycle of one lease finds the job back in `avail/`. The store
/// answers `Recycled` or `Gone`, and callers accept both. In both cases
/// `avail/` holds the job exactly once.
pub async fn assert_todo_lost_recycle_race(
    store: &dyn TodoStore,
    now: Timestamp,
) -> anyhow::Result<()> {
    let job = todo_job("race", "job")?;
    let client = todo_client("race", "c1")?;
    let exp = todo_deadline(now, 6);
    let lease = todo_lease(now);
    enqueue(store, &job, exp).await?;
    claim(store, &job, exp, &client, lease).await?;

    assert_eq!(
        store.recycle_lease(&job, exp, &client, lease).await?,
        RecycleResult::Recycled
    );
    let second = store.recycle_lease(&job, exp, &client, lease).await?;
    assert!(
        matches!(second, RecycleResult::Recycled | RecycleResult::Gone),
        "{second:?}"
    );
    assert_eq!(avail_of(store, "race").await?, vec![entry(&job, exp)]);
    assert!(store.leases_for_client(&client).await?.is_empty());
    Ok(())
}

/// A lease expiry has a sub-second part, as `Config::lease_expiry_from` gives,
/// and the store keeps whole seconds. Each later call with the same raw value
/// finds the lease.
pub async fn assert_todo_sub_second_lease_round_trip(
    store: &dyn TodoStore,
    now: Timestamp,
) -> anyhow::Result<()> {
    let client = todo_client("subsec", "c1")?;
    // Its own sub-second part, whatever `now` holds.
    let raw = whole_second(todo_lease(now)) + jiff::SignedDuration::from_nanos(123_456_789);
    let job = todo_job("subsec", "job")?;
    let exp = todo_deadline(now, 7);
    let body = enqueue(store, &job, exp).await?;

    claim(store, &job, exp, &client, raw).await?;
    assert_eq!(store.get_leased(&job, exp, &client, raw).await?, Some(body));
    assert_eq!(
        store.recycle_lease(&job, exp, &client, raw).await?,
        RecycleResult::Recycled
    );

    claim(store, &job, exp, &client, raw).await?;
    store.delete_lease(&job, exp, &client, raw).await?;
    assert!(store.leases_for_client(&client).await?.is_empty());
    assert_eq!(store.get_avail_by_job(&job).await?, None);

    let renewed_job = todo_job("subsec", "renewed")?;
    let renewed = raw + jiff::SignedDuration::from_millis(150_500);
    enqueue(store, &renewed_job, ExpiresAt::Never).await?;
    claim(store, &renewed_job, ExpiresAt::Never, &client, raw).await?;
    assert_eq!(
        store
            .renew_lease(&renewed_job, &client, renewed, LeaseRenewal::Heartbeat)
            .await?,
        RenewLeaseResult::Renewed(ExpiresAt::Never)
    );
    assert_eq!(
        store
            .recycle_lease(&renewed_job, ExpiresAt::Never, &client, renewed)
            .await?,
        RecycleResult::Recycled
    );

    Ok(())
}

/// A redate moves the queued job to a new deadline and keeps the body. After
/// the redate, the key and the body name different deadlines. A redate from a
/// stale `from`, of a leased job, or of an absent job is `Gone`.
pub async fn assert_todo_redate(store: &dyn TodoStore, now: Timestamp) -> anyhow::Result<()> {
    let job = todo_job("redate", "job")?;
    let from = todo_deadline(now, 7);
    let to = todo_deadline(now, 14);
    let body = enqueue(store, &job, from).await?;

    assert_eq!(
        store.redate_avail(&job, from, to).await?,
        RedateResult::Redated
    );
    assert_eq!(avail_of(store, "redate").await?, vec![entry(&job, to)]);
    assert_eq!(avail_entry(store, &job).await?, Some(entry(&job, to)));
    assert_eq!(store.get_avail(&job, to).await?, Some(body.clone()));
    assert_eq!(store.get_avail(&job, from).await?, None);

    assert_eq!(
        store.redate_avail(&job, to, ExpiresAt::Never).await?,
        RedateResult::Redated
    );
    assert_eq!(store.get_avail(&job, ExpiresAt::Never).await?, Some(body));
    // `to` is empty here. If `to` held the job, the S3 rename retry would find
    // it and answer `Redated`.
    assert_eq!(
        store.redate_avail(&job, from, to).await?,
        RedateResult::Gone
    );
    assert_eq!(
        avail_entry(store, &job).await?,
        Some(entry(&job, ExpiresAt::Never))
    );

    // A claim moved the entry first.
    let leased = todo_job("redate", "leased")?;
    let client = todo_client("redate", "c1")?;
    let lease = todo_lease(now);
    enqueue(store, &leased, from).await?;
    claim(store, &leased, from, &client, lease).await?;
    assert_eq!(
        store.redate_avail(&leased, from, to).await?,
        RedateResult::Gone
    );
    assert_eq!(
        store.leases_for_client(&client).await?,
        vec![Lease {
            job_id: leased.clone(),
            expires_at: from,
            client_id: client.clone(),
            lease_expiry: whole_second(lease),
        }]
    );

    let absent = todo_job("redate", "absent")?;
    assert_eq!(
        store.redate_avail(&absent, from, ExpiresAt::Never).await?,
        RedateResult::Gone
    );
    assert_eq!(avail_entry(store, &absent).await?, None);
    Ok(())
}

/// Each delete of something the store does not hold succeeds.
pub async fn assert_todo_job_idempotent_deletes(
    store: &dyn TodoStore,
    now: Timestamp,
) -> anyhow::Result<()> {
    let job = todo_job("absent", "job")?;
    let client = todo_client("absent", "c1")?;
    let lease = todo_lease(now);

    store.delete_avail(&job, ExpiresAt::Never).await?;
    store.delete_avail_by_job(&job).await?;
    store
        .delete_lease(&job, ExpiresAt::Never, &client, lease)
        .await?;
    assert_eq!(store.delete_stale_tmp(Duration::ZERO).await?, 0);
    Ok(())
}

/// Each delete of an absent marker succeeds.
pub async fn assert_todo_marker_idempotent_deletes(store: &dyn TodoStore) -> anyhow::Result<()> {
    let job = todo_job("absent", "job")?;
    let client = todo_client("absent", "c1")?;
    store.delete_denied(&job, &client).await?;
    store.delete_denied_for_job(&job).await?;
    store
        .delete_eligible(&client, &job, ExpiresAt::Never)
        .await?;
    store.delete_eligible_for_client(&client).await?;
    store
        .delete_pending_reindex(&pipette_store::ReindexRequest {
            client_id: client.clone(),
            request_id: "absent-request".to_owned(),
        })
        .await?;
    store.delete_lost_leases_for_job(&job).await?;
    store.delete_liveness(&client).await?;
    Ok(())
}

/// The denials of the jobs of the `denied` piece, sorted.
async fn denied_of(store: &dyn TodoStore) -> anyhow::Result<Vec<(JobId, ClientId)>> {
    let mut denied: Vec<(JobId, ClientId)> = store
        .list_all_denied()
        .await?
        .into_iter()
        .filter(|(job_id, _)| of_job("denied", job_id.as_str()))
        .collect();
    denied.sort();
    Ok(denied)
}

/// A denial names one (job, client) pair. A second write replaces the record.
/// A delete by pair keeps the job's other denials, and a delete by job keeps
/// the other jobs' denials.
pub async fn assert_todo_denied_round_trip(
    store: &dyn TodoStore,
    now: Timestamp,
) -> anyhow::Result<()> {
    let job = todo_job("denied", "job")?;
    let job2 = todo_job("denied", "job2")?;
    let (ca, cb, cc) = (
        todo_client("denied", "a")?,
        todo_client("denied", "b")?,
        todo_client("denied", "c")?,
    );
    // The listing splits `{job_id}.{client_id}` on the `.`, so a `_` id round-trips.
    let underscored = todo_client("denied", "ev1_abc")?;
    enqueue(store, &job, ExpiresAt::Never).await?;
    enqueue(store, &job2, ExpiresAt::Never).await?;

    store
        .write_denied(&job, &ca, &DenialRecord::default())
        .await?;
    store
        .write_denied(&job, &cb, &DenialRecord::default())
        .await?;
    assert_eq!(
        denied_of(store).await?,
        vec![(job.clone(), ca.clone()), (job.clone(), cb.clone())]
    );

    assert!(store.is_denied(&job, &ca).await?);
    assert!(!store.is_denied(&job, &cc).await?);
    assert!(!store.is_denied(&job2, &ca).await?);
    assert_eq!(store.get_denied(&job, &cc).await?, None);
    assert_eq!(
        store.get_denied(&job, &ca).await?,
        Some(DenialRecord::default())
    );

    let record = DenialRecord::new(
        whole_second(now),
        "runtime OOM",
        FailureCode::OutOfMemory,
        Some("1.4.2"),
        None,
    );
    store.write_denied(&job, &ca, &record).await?;
    assert_eq!(store.get_denied(&job, &ca).await?, Some(record));

    store
        .write_denied(&job2, &underscored, &DenialRecord::default())
        .await?;
    assert_eq!(
        denied_of(store).await?,
        vec![
            (job.clone(), ca.clone()),
            (job.clone(), cb.clone()),
            (job2.clone(), underscored.clone()),
        ]
    );

    store.delete_denied(&job, &cb).await?;
    assert!(!store.is_denied(&job, &cb).await?);
    assert!(store.is_denied(&job, &ca).await?);

    store.delete_denied_for_job(&job).await?;
    assert!(!store.is_denied(&job, &ca).await?);
    assert_eq!(denied_of(store).await?, vec![(job2, underscored)]);
    Ok(())
}

/// The reindex flags of the clients of the `reindex` piece.
async fn reindex_flags_of(
    store: &dyn TodoStore,
) -> anyhow::Result<Vec<pipette_store::ReindexRequest>> {
    Ok(store
        .list_pending_reindex()
        .await?
        .into_iter()
        .filter(|request| of_client("reindex", request.client_id.as_str()))
        .collect())
}

/// Each request writes its own flag. A delete removes only that request.
/// The reindex pass captures the requests, then deletes each one.
pub async fn assert_todo_pending_reindex_round_trip(store: &dyn TodoStore) -> anyhow::Result<()> {
    let client = todo_client("reindex", "cx_1")?;
    // A prefix of `client`'s id.
    let prefix = todo_client("reindex", "cx")?;
    assert!(reindex_flags_of(store).await?.is_empty());
    assert!(!store.has_pending_reindex(&client).await?);

    store.write_pending_reindex(&client).await?;
    store.write_pending_reindex(&client).await?;
    let flags = reindex_flags_of(store).await?;
    let [first, second] = flags.as_slice() else {
        anyhow::bail!("two requests wrote {} flags", flags.len());
    };
    assert_eq!(first.client_id, client);
    assert_eq!(second.client_id, client);
    assert_ne!(first.request_id, second.request_id);
    assert!(store.has_pending_reindex(&client).await?);
    assert!(!store.has_pending_reindex(&prefix).await?);

    store.delete_pending_reindex(first).await?;
    assert!(store.has_pending_reindex(&client).await?);
    store.delete_pending_reindex(first).await?;
    assert_eq!(reindex_flags_of(store).await?, vec![second.clone()]);

    store.delete_pending_reindex(second).await?;
    assert!(reindex_flags_of(store).await?.is_empty());
    assert!(!store.has_pending_reindex(&client).await?);
    Ok(())
}

/// A loss names its lease, so a repeat write adds nothing. The listing is
/// oldest first. A lost lease lists its expiry in whole seconds.
pub async fn assert_todo_lost_leases_round_trip(
    store: &dyn TodoStore,
    now: Timestamp,
) -> anyhow::Result<()> {
    let job = todo_job("lost", "job")?;
    let (a, b) = (todo_client("lost", "a")?, todo_client("lost", "b")?);
    let late = whole_second(now);
    let early = late - jiff::SignedDuration::from_mins(10);
    enqueue(store, &job, ExpiresAt::Never).await?;
    let lost_jobs = || async {
        anyhow::Ok(
            store
                .list_lost_lease_jobs()
                .await?
                .into_iter()
                .filter(|job_id| of_job("lost", job_id.as_str()))
                .collect::<Vec<_>>(),
        )
    };
    assert!(store.list_lost_leases(&job).await?.is_empty());
    assert!(lost_jobs().await?.is_empty());

    store.write_lost_lease(&job, &b, now).await?;
    store.write_lost_lease(&job, &a, early).await?;
    store.write_lost_lease(&job, &a, early).await?;
    assert_eq!(
        store.list_lost_leases(&job).await?,
        vec![(a, early), (b, late)]
    );
    assert_eq!(lost_jobs().await?, vec![job.clone()]);

    store.delete_lost_leases_for_job(&job).await?;
    assert!(store.list_lost_leases(&job).await?.is_empty());
    assert!(lost_jobs().await?.is_empty());
    Ok(())
}

/// A stamp records the time of the backend's clock, so the check allows a
/// second of skew. The read of the client and the listing report the same
/// time. A second delete succeeds.
pub async fn assert_todo_liveness_round_trip(store: &dyn TodoStore) -> anyhow::Result<()> {
    let client = todo_client("live", "c1")?;
    let listed = || async {
        anyhow::Ok(
            store
                .list_liveness()
                .await?
                .into_iter()
                .filter(|(client_id, _)| of_client("live", client_id.as_str()))
                .collect::<Vec<_>>(),
        )
    };
    assert!(store.read_liveness(&client).await?.is_none());

    let before = Timestamp::now() - jiff::SignedDuration::from_secs(1);
    store.stamp_liveness(&client).await?;
    let seen = store
        .read_liveness(&client)
        .await?
        .context("the stamp reads back")?;
    assert!(seen >= before, "{seen} is before {before}");
    assert_eq!(listed().await?, vec![(client.clone(), seen)]);

    store.stamp_liveness(&client).await?;
    let restamped = store
        .read_liveness(&client)
        .await?
        .context("the second stamp reads back")?;
    assert!(restamped >= before, "{restamped} is before {before}");

    store.delete_liveness(&client).await?;
    store.delete_liveness(&client).await?;
    assert!(store.read_liveness(&client).await?.is_none());
    assert!(listed().await?.is_empty());
    Ok(())
}

/// A marker carries the job's deadline. A delete by client keeps the other
/// clients' markers, and a single delete keeps the client's other markers.
pub async fn assert_todo_eligible_index(
    store: &dyn TodoStore,
    now: Timestamp,
) -> anyhow::Result<()> {
    let (c1, c2) = (todo_client("elig", "c1")?, todo_client("elig", "c2")?);
    let (j1, j2) = (todo_job("elig", "j1")?, todo_job("elig", "j2")?);
    let soon = todo_deadline(now, 9);
    enqueue(store, &j1, ExpiresAt::Never).await?;
    enqueue(store, &j2, soon).await?;
    let for_client = |client_id: ClientId| async move {
        let mut markers = store.list_eligible_for_client(&client_id).await?;
        markers.sort();
        anyhow::Ok(markers)
    };
    let all = || async {
        let mut markers: Vec<(ClientId, JobId, ExpiresAt)> = store
            .list_all_eligible()
            .await?
            .into_iter()
            .filter(|(client_id, _, _)| of_client("elig", client_id.as_str()))
            .collect();
        markers.sort();
        anyhow::Ok(markers)
    };
    assert!(for_client(c1.clone()).await?.is_empty());
    assert!(all().await?.is_empty());

    store.write_eligible(&c1, &j1, ExpiresAt::Never).await?;
    store.write_eligible(&c1, &j2, soon).await?;
    store.write_eligible(&c2, &j1, ExpiresAt::Never).await?;
    assert_eq!(
        for_client(c1.clone()).await?,
        vec![(j1.clone(), ExpiresAt::Never), (j2.clone(), soon)]
    );
    assert_eq!(all().await?.len(), 3);

    store.delete_eligible(&c2, &j1, ExpiresAt::Never).await?;
    assert!(for_client(c2.clone()).await?.is_empty());
    assert_eq!(for_client(c1.clone()).await?.len(), 2);

    store.write_eligible(&c2, &j1, ExpiresAt::Never).await?;
    store.delete_eligible_for_client(&c1).await?;
    assert!(for_client(c1.clone()).await?.is_empty());
    assert_eq!(all().await?, vec![(c2, j1, ExpiresAt::Never)]);
    Ok(())
}

/// The method deletes a staged body when its age reaches `age`, unless a
/// promote consumed it. It returns the count. A younger body stays staged. The
/// earlier pieces consume each body they stage, so this body is the only one.
pub async fn assert_todo_stale_tmp(store: &dyn TodoStore, now: Timestamp) -> anyhow::Result<()> {
    let job = todo_job("stale", "job")?;
    store
        .write_tmp(&job, &todo_body(&job, todo_deadline(now, 10)))
        .await?;
    assert_eq!(store.delete_stale_tmp(Duration::from_secs(3600)).await?, 0);
    assert_eq!(store.delete_stale_tmp(Duration::ZERO).await?, 1);
    assert_eq!(store.delete_stale_tmp(Duration::ZERO).await?, 0);
    assert!(
        store
            .promote_avail(&job, ExpiresAt::Never, None)
            .await
            .is_err()
    );
    Ok(())
}

/// Targeted reads preserve row metadata and exclude unrelated jobs and clients.
pub async fn assert_todo_targeted_reads(
    store: &dyn TodoStore,
    now: Timestamp,
) -> anyhow::Result<()> {
    let now = now.round(
        jiff::TimestampRound::new()
            .smallest(jiff::Unit::Second)
            .mode(jiff::RoundMode::Trunc),
    )?;
    let first = ClientId::try_new("ev1_targeted_a")?;
    let other = ClientId::try_new("ev1_targeted_b")?;
    let missing = JobId::try_new("targeted-missing")?;
    let body = serde_json::json!({});
    let expired = ExpiresAt::At(now - jiff::SignedDuration::from_hours(1));
    let available = seed_avail(store, "targeted-available", ExpiresAt::Never, &body).await?;
    let old = seed_avail(store, "targeted-expired", expired, &body).await?;
    let live = seed_leased_until(
        store,
        "targeted-live",
        ExpiresAt::Never,
        &first,
        now + jiff::SignedDuration::from_hours(1),
        &body,
    )
    .await?;
    let lapsed = seed_leased_until(
        store,
        "targeted-lapsed",
        expired,
        &first,
        now - jiff::SignedDuration::from_mins(1),
        &body,
    )
    .await?;
    let unrelated = seed_leased_until(
        store,
        "targeted-unrelated",
        ExpiresAt::Never,
        &other,
        now + jiff::SignedDuration::from_hours(1),
        &body,
    )
    .await?;
    for (job, client) in [
        (&available, &first),
        (&available, &other),
        (&unrelated, &first),
    ] {
        store
            .write_denied(job, client, &DenialRecord::default())
            .await?;
    }
    let ids = vec![
        available.clone(),
        old.clone(),
        live.clone(),
        lapsed.clone(),
        available.clone(),
        missing.clone(),
    ];
    let mut avail = store.avail_for_jobs(&ids).await?;
    avail.sort_by(|a, b| a.job_id.cmp(&b.job_id));
    assert_eq!(
        avail,
        vec![
            pipette_store::AvailEntry {
                job_id: available.clone(),
                expires_at: ExpiresAt::Never
            },
            pipette_store::AvailEntry {
                job_id: old,
                expires_at: expired
            }
        ]
    );
    let mut leases = store.leases_for_jobs(&ids).await?;
    leases.sort_by(|a, b| a.job_id.cmp(&b.job_id));
    let mut own = store.leases_for_client(&first).await?;
    own.sort_by(|a, b| a.job_id.cmp(&b.job_id));
    assert_eq!(leases, own);
    let [lapsed_lease, live_lease] = leases.as_slice() else {
        anyhow::bail!("expected two leases: {leases:?}");
    };
    assert_eq!(lapsed_lease.job_id, lapsed);
    assert_eq!(
        lapsed_lease.lease_expiry,
        now - jiff::SignedDuration::from_mins(1)
    );
    assert_eq!(lapsed_lease.expires_at, expired);
    assert_eq!(live_lease.job_id, live);
    assert_eq!(
        live_lease.lease_expiry,
        now + jiff::SignedDuration::from_hours(1)
    );
    assert_eq!(store.leases_for_client(&other).await?.len(), 1);
    assert!(
        store
            .leases_for_client(&ClientId::try_new("ev1_targeted_missing")?)
            .await?
            .is_empty()
    );
    let mut denied = store.denials_for_jobs(&ids).await?;
    denied.sort();
    assert_eq!(denied, vec![(available.clone(), first), (available, other)]);
    for ids in [vec![], vec![missing.clone(), missing]] {
        assert!(store.avail_for_jobs(&ids).await?.is_empty());
        assert!(store.leases_for_jobs(&ids).await?.is_empty());
        assert!(store.denials_for_jobs(&ids).await?.is_empty());
    }
    Ok(())
}

#[cfg(test)]
mod capturing_audit_store_tests {
    use super::*;

    #[tokio::test]
    async fn the_fake_meets_the_session_listing_contract() -> anyhow::Result<()> {
        assert_session_listing_contract(&CapturingAuditStore::default()).await
    }
}
