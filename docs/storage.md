# Storage

## 1. Overview

This document is the storage contract of `pipette-mgmt`: the object-store
layout, the shape of each stored record, and the rules that keep stored data
readable across releases. It is storage-only. Routes, request rules and
response fields are in [httpapi.md](httpapi.md).

The object-store backends are the local filesystem and S3 (including
S3-compatible stores such as MinIO and R2).

The storage design keeps these properties:

- one logical data model regardless of backend
- immutable submission payloads after write
- submission state represented by location, not by a mutable field in the JSON
- scored output treated as canonical (the warehouse for aggregate metrics, eval
  sample results for per-sample eval outcomes)
- separate storage domains for separate access patterns

### 1.1. Where records live

Every config has a `[database]` section. The records and the job queue
([queue.md](queue.md)) are PostgreSQL tables. The records are plans and their
indexes, campaigns, identities (clients, users, keys, permissions, pre-auth
keys), organizations with their memberships, ownerships and tags, private
benchmarks, model params, and vault records. The schema is
`crates/pipette-store-sql/migrations/`. The
record shapes and compatibility rules in §3 hold on either backend; a uniqueness
rule that an exclusive create enforces on the object store is a key constraint
on SQL.

Records are on PostgreSQL because they need queries and transactions. On the
object store every multi-key write needed a hand-made crash-safe order, every
uniqueness rule rested on an exclusive create and an etag swap, and every filter
read every object. The store traits are the same on both backends, so nothing
above `pipette-store-init` knows which backend a record came from.

What stays on the object store stays for a reason. Submissions are bodies, not
records: an eval's completions reach megabytes, and a submission's state is the
scorer's queue. The database keeps the outcome of each one (§4.3), so
`queue-maintenance` reads a row and not the body. The warehouse is append-only
Parquet that DuckDB scans in place. The locks serialize the writes to the
warehouse and to submissions; no record write takes a lock.

One `[database]` section holds every record, with no per-store switch: the
campaigns must be in the database of the plans they name, and the client store
in the database of the key index that both principal kinds claim. The catalog,
vault and submission stores keep their bodies and blobs on the object store and
their records in SQL, and a flow writes the object before the row that names it.

A plan, an account's type, a campaign's labels, a membership and an ownership
are columns, so SQL filters and joins on them. Every other record keeps the body
the object store holds, as `text` and not `jsonb`, so the store can still report
a corrupt record rather than refuse to store it. A plan's note and revision
change are columns beside its body (migration `0008`), so a rewrite of the
manifest leaves them alone.

The claimed indexes (`user_email_index`, `public_key_index`, `org_slug_index`)
are keyed by the claimed value, so a constraint enforces the uniqueness.
Listings that page keep the object stores' order, `{id}.json` in byte order,
because the shared store contract requires it.
So the database must sort in byte order (`LC_COLLATE 'C'`), which `db check`
verifies, and the deployment creates no database: the operator creates
`pipette_mgmt` with that collation by hand.

The audit log is the table `audit_events`. The table `audit_event_orgs` holds
the organizations whose log lists each event. The table `audit_event_records`
holds the records that each event names, with the account or device that
acted.

The descriptor catalog uses `descriptor_entries`, `descriptor_members` and
`descriptor_family_logos`. Only `[database]` keeps these tables.

Only `[database]` keeps the audit log. No object store keeps it. The server and the `pipette-mgmt`
commands only append events and never edit them. `audit prune` deletes the
events that are older than the two-year retention.

Campaign groups use five `campaign_group*` tables, only in `[database]` (schema in
migrations `0029` to `0041`). A campaign is in at most one group; deleting a
group keeps its campaigns, and deleting a campaign removes it from its group.

The `local_fs` and S3 record stores are retiring (PIP-759) and kept for tests.
They keep a keyspace per table, laid out in `crates/pipette-store-fs` and
`crates/pipette-store-s3`. A new record feature lands on SQL (and on `local_fs`
where tests need it), never on the S3 record store.

The object store keeps:

- submissions, under `submissions/`
- the warehouse, under `warehouse/`
- vault blobs, under `vault-resources/` and `vault-staging/` of
  `[vault_storage]` (default `[storage]`); the `vault` and `vault_imports`
  records stay in `[database]`
- the dataset cache, under `dataset-cache/`
- the eval corpora the scores service packs, under `scores-packages/` of
  `[eval_packages_storage]`, which mgmt only reads
- the public benchmark catalog, `benchmarks/`, and the batch locks, `locks/`

## 2. Logical layout and invariants

The object store holds the tree below: on a filesystem backend it maps to
directories and files, on S3 each path is a key. The records are tables in
`[database]` (§1.1).

**Reading a table name.** A name ending `_index` is *derived*: it can be
rebuilt from the records it points at. The three claimed indexes
(`user_email_index`, `public_key_index`, `org_slug_index`) are also **locks**,
so while one is missing, the uniqueness it enforces is not enforced. A name says
what a row *is*: `public_key_index` maps a digest to a principal id, not to a
key.

**Why content digests include a version.** `content_keys` holds v1 and v2
digests side by side. Each digest hashes its algorithm's version token, because
a stale content key could produce a **false match**: a digest written under an
old preimage says "this content already exists", and ingestion merges two jobs
the new rule keeps apart. A stale entry in a lock can only produce a miss, a
*false free*. A version does not fix a false free: an empty v2 namespace passes
every uniqueness check until it is backfilled. A derivation change on a lock is
handled by **rebuilding it from the records**: the address is on the `users`
record, and the keys are on `clients` and `user_keys`.

### Object store

```text
data/
├── benchmarks/
│   └── {benchmark_id}.toml              ← the public catalog, read at startup and cached
├── locks/
│   ├── mutate.lock                      ← process-submissions / fix-* / requeue-eval
│   └── score-eval.lock                  ← serializes score-eval runs only
├── submissions/
│   ├── incoming/
│   │   └── {job_id}.json
│   ├── score-queue/                     ← eval scoring pipeline (per-job JSON)
│   │   ├── to_do/                       ←   awaiting the scoring-service call
│   │   │   └── {job_id}.json
│   │   ├── to_finalize/                 ←   scored; { submission, score } awaiting the warehouse write
│   │   │   └── {job_id}.json
│   │   ├── failures/                    ←   { attempts, error } of a queued job's failed passes
│   │   │   └── {job_id}.json
│   │   └── parked/                      ←   a queued job that failed every pass; never retried
│   │       └── {job_id}.json
│   ├── processed/
│   │   └── {job_id}.json.gz
│   ├── runtime-output/                  ← what the runtime printed, apart from the body (§4.2)
│   │   └── {job_id}/
│   │       └── {client_id}.json.gz
│   └── unverified/
│       └── {client_id}/
│           └── {job_id}.json
├── warehouse/
│   ├── results/
│   │   └── benchmark_id={benchmark_id}/
│   │       └── client_id={client_id}/
│   │           ├── day={YYYY-MM-DD}/    ← new writes
│   │           └── month={YYYY-MM}/     ← legacy, frozen
│   │               └── part-*.parquet
│   └── eval_sample_results/
│       └── {job_id}.parquet
├── vault-resources/                     ← [vault_storage]
│   └── {principal_id}/blobs/{sha256}    ← one blob per owner and digest (§3.4)
├── vault-staging/                       ← [vault_storage]
│   └── {principal_id}/{uuid}            ← a blob while mgmt computes its digest; S3 only
├── dataset-cache/
│   └── artifacts/                       ← repacked git corpora and every corpus's record (below)
└── scores-packages/                     ← [eval_packages_storage]; the scores service writes it
    └── tars/
        └── {digest}.tar                 ← an eval corpus, read by build and serve (below)
```

### Records

Each record kind is a table in `[database]`; the columns are in
`crates/pipette-store-sql/migrations/`. A record that is not a column set keeps
its JSON body as `text` (§1.1).

- **Clients:** `clients` (the identity record, one device and one key, §3),
  `signature_migration`, `client_permissions`, `client_preauth` with
  `client_preauth_spent`, `client_tags`, `client_owners` (§3.2.4).
- **Users:** `users`, `user_email_index`, `user_keys`, `public_key_index`
  (spans both principal kinds), `user_permissions`, `user_preauth` with
  `user_preauth_spent`, `user_awaiting_sign_in`, `user_first_clerk_sign_in`
  (§3.1).
- **Organizations:** `orgs`, `org_slug_index`, `user_orgs`, `org_benchmarks`
  (§3, §3.2).
- **Plans:** `plans` (the manifest, which outlives its jobs), `cancelled_plans`,
  `plan_sources`, `plan_sources_pending`, `content_keys`, `job_plans`,
  `job_sources`, `job_plan_links`, and `plan_job_spans` for a plan's job ids
  (§4.7).
- **The rest:** `campaigns` (§3.3), `model_params` (§3.5), `vault` and
  `vault_imports` (§3.4), and the indexes and logs of §1.1 and §4.3 to §4.6.

### Object-store contract

- Benchmark definitions are keyed by `benchmark_id`.
- Submission records are keyed by `(state, job_id)`. `incoming` and `processed`
  are flat keyspaces over `job_id`. Every body enters at `incoming/`, success
  and failure alike, and reaches `processed/` through the scorer. `unverified`
  is keyed by `(client_id, job_id)`, so a client's held submissions can be
  promoted or deleted as a unit. A plan-attached submission's `job_id` is the
  `job-{UUIDv7}` the planner assigned; an ad-hoc submission's is minted by the
  server. A client submission overwrites `submissions/incoming/{job_id}.json`,
  so a resubmission under the same lease supersedes the earlier body. Only the
  server's synthetic failures write that key exclusively, leaving a body already
  there alone.
- Eval sample result records are keyed by `job_id`.
- Warehouse records are partitioned by `(benchmark_id, client_id, day)` for new
  writes. Legacy `(benchmark_id, client_id, month)` partitions are frozen and
  read-only; reads union both.
- `locks/mutate.lock` serializes the read-modify-write batch commands
  (`process-submissions`, `fix-*`, `requeue-eval`). `locks/score-eval.lock`
  serializes `score-eval` runs only, so two long scoring runs cannot overlap,
  without contending with the mutate lock. Both are transient coordination
  state; see [cli.md](cli.md#concurrency).
- The job queue has no keys in this layout. It is a set of `queue_*` tables
  in `[database]`, with `client_liveness` for the device last-seen times. See
  [queue.md](queue.md). Jobs whose benchmark type has sizes also keep their
  family key and sizes, so claims prefer smaller runs of the same family.
- The `plan_index_gc_candidates` table holds the plan-index rows
  (`content_keys`, `job_plans`, `plan_sources_pending`) that the last
  `queue-maintenance` run found orphaned, under a `plans:` key prefix. The GC
  deletes a row only on a second consecutive sighting, so a listing that raced a
  write cannot delete live state.

### Dataset cache: `dataset-cache/artifacts/`

Corpora and their records, keyed by the sha256 of the tar, under the `[storage]`
root:

```
dataset-cache/artifacts/
├── {digest}.tar     ← a git corpus's archive, in its entry's `format`; written once by `dataset-cache build`, never deleted
└── {digest}.json    ← how it was built, and the latest upstream probe verdict
```

An eval corpus (`vlm-eval-corpus/1`, `asr-eval-corpus/1`) has only its JSON
here: its tar is the scores service's package,
`scores-packages/tars/{digest}.tar` under `[eval_packages_storage]`, which
`dataset-cache build` registers and `serve` streams; mgmt never writes it.

`{digest}.json` carries `digest`, `bytes`, `format`, `adapter`, the pinned
`upstream` table, `subset?`, `samples?` (an eval corpus's sample count, as its
package's manifest states it), `built_at`, and `probe {state, checked_at,
since, observed_identity?, detail?}`. `dataset-cache probe` rewrites it every minute,
and `serve` hands out a tar only while its probe reads `ok` and is no older than
`dataset_probe_max_age_secs`. The build writes the tar, or finds the package,
before the JSON, so metadata always describes a tar that exists. Two benchmarks pinning the same
corpus share one artifact. An organization's private pins share the prefix, so
the catalog writer refuses a digest another organization's entry already pins,
unless a public entry pins the same dataset, and any digest a public entry pins
differently. Nothing deletes from this prefix: an artifact whose
upstream stopped backing it stays, unserved. See
[dataset-delivery.md](dataset-delivery.md).

### Record contract

These rules hold for the record tables above.

- Client records are keyed by `client_id`, user accounts by `user_id`, in a
  namespace of their own. A user is the operator principal: it has no device
  profile, and a fleet pass over `clients` never reaches one.
- An account's **address is unique**, and a **keypair belongs to one
  principal** of either kind. Both are claims keyed on the value
  (`user_email_index`, `public_key_index`), so of two writers exactly one wins
  (§3.1).
- Tags are **not** on the client record: one `client_tags` row per client and
  tag, keyed both ways. Rejecting or deleting a client deletes its tags,
  best-effort once its record is gone; a registration under the same id clears
  what that missed, since the id derives from the key, and `pipette-mgmt
  reindex` drops the tags of deleted clients. A user has no tags (§3.1.4).
- Plan manifests are keyed by `plan_id` and live with the records, **not** in
  the ephemeral job queue, so a completed or cancelled plan stays queryable
  after its jobs leave the queue. The manifest's `job_ids`, stored as
  `plan_job_spans` (§4.7), is the only plan to job record (job bodies carry no
  `plan_id`). Ingestion writes it first
  (`creating`, then `active` or `pending_clients`); from then on
  `queue-maintenance` owns it, reconciling `status` and refreshing the optional
  `progress_snapshot`. The two writers never overlap, so the store needs no
  compare-and-swap. A write replaces the whole record, so a writer drops every
  field its build does not know: deploy every manifest writer at a build that
  knows each field. `settled_jobs` is exempt: it caches record outcomes, and a
  writer that drops it only makes the next run read those records again. A
  listing reports a manifest it cannot parse rather than skipping it, since
  skipping makes a plan read as absent. See
  [plan-ingestion.md §9](plan-ingestion.md#9-plan-lifecycle).
- A `cancelled_plans` row records that an operator asked to cancel a plan:
  a *request* for teardown. `queue-maintenance` is the sole writer of the
  manifest's `cancelling` and `cancelled` status and of the job queue deletes, so
  signalling out of band keeps a cancel from being lost to a concurrent status
  refresh. The row is deleted once the manifest reads `cancelling` or
  `cancelled`. A row is written only for a plan that has a manifest, and
  writing one twice is a no-op.
- A `plan_sources` row is the plan document a plan was filed from,
  byte for byte. A document whose models carry an `auth_token` is stored with
  each imported model as its vault arm, under a header comment, and holds no
  token ([plan-ingestion.md §6.2](plan-ingestion.md#62-ingestion-time)). The
  manifest's `source_sha256` hashes the stored bytes; for a document stored with
  vault arms, `submitted_sha256` hashes the text the client sent, which is not
  stored. The source is write-once: a second put leaves the first unchanged, and
  an existing source under a new `plan_id` fails the ingest. Ingestion writes
  the source before the `creating` manifest, and nothing deletes a source a
  manifest names. A plan filed as job bodies has no source. The manifest's
  `plan_warnings` is written with the `creating` manifest and never changed; it
  is absent when empty, and a manifest from an older build reads as empty.
  The manifest's `benchmark_types` maps each benchmark id the plan's jobs name
  to the type the filer's catalog gave it. It is written with the `creating`
  manifest and never changed, and every later parse of the source types its
  cells by it. A manifest from an older build has none, and its plan reads with
  each id typed by its prefix, as it was filed.
- A `plan_sources_pending` row is written before the source and deleted
  after the `creating` manifest, so a marker that remains names a source that
  may have no manifest. `queue-maintenance` collects a marker older than
  `plan_creating_max_age_secs` and seen on two runs: with no manifest it deletes
  the source and then the marker, with one it deletes only the marker.
- `content_keys` is the duplicate-job index, keyed by digest. The digest is a
  sha256 over the submitted job body, excluding server-assigned identity, the
  deadline and the merge control; eligibility clauses normalize to sorted sets.
  The record names the job that owns that content. Ingestion claims a digest
  with a **create-if-absent** write before a client can claim the job, so two
  concurrent ingests of one cell produce one job. Every later write is a
  **compare-and-swap on the revision read**: an unconditional overwrite would
  destroy the record of a rival that claimed the digest in between, and orphan
  its live job. `queue-maintenance` deletes a record once no live job answers to
  it. A job with `merge_duplicates: false` still claims its record: the flag
  stops that job from *reading* the index, and a later plan still joins it. See
  [plan-ingestion.md](plan-ingestion.md#the-duplicate-job-merge).
- A `job_plans` row (job, plan, `expires_at`) records that a plan wants a job,
  until a horizon: the last moment it still wants an answer. A plan may hold
  several markers on one job, and its horizon is the latest. A plan writes a
  marker for **every** job, so an absent marker means the plan released the job
  or its horizon lapsed (the manifest's `expired_jobs` tells them apart).
  Teardown retires a cancelled plan's job only when its last membership goes,
  and `queue-maintenance` reads the table to find lapsed plans and to date each
  waiting job by its plans' earliest horizon. `queue-maintenance` deletes a
  marker whose horizon lapsed, whose job left the queue, or whose plan's
  manifest is gone.
- A `job_sources` row is the body ingestion promotes into the job queue,
  with `job_id` and `expires_at` stamped. A body does not change after
  promotion, so this is the body the job ran, and it outlives the job's time in
  the job queue:
  - It is write-once. The first plan that asks for the job writes it.
  - A job minted before job sources existed has none until a plan joins it; the
    joiner writes its own stamped body, which has the queued body's content key
    but can differ in field order and in the fields the key leaves out.
  - The stored `expires_at` keeps the value from ingestion; the queued job's
    `expires_at` is the authority once `queue-maintenance` moves its deadline.
  - It holds no `auth_token`. A source written before the vault import step can
    hold one, which stays until an operator deletes the source by hand, so a
    reader drops every token before it serves a job source.
  - A source that is not JSON fails every read of it until an operator repairs
    or deletes it.
  - Nothing deletes a job source or a link. Ingestion writes the source before
    the link, so every link names a stored source.
- A `job_plan_links` row records that a plan asked for a job, whatever the
  plan's status and whether or not it still holds the job, so the rows of a job
  name every such plan. It is write-once. The `job_plans` markers cannot be
  this index: teardown and the expiry pass delete them. See
  [plan-ingestion.md §8](plan-ingestion.md#8-ingestion-flow-atomic-ish).

### Invariants

- benchmark definitions are loaded from storage at startup
- submission JSON payloads are immutable once written
- submission processing state is the logical location:
  - `submissions/incoming/...`
  - `submissions/score-queue/to_do/...` (an eval routed by the fast
    `process-submissions` pass, awaiting the slow `score-eval` call)
  - `submissions/score-queue/to_finalize/...` (`{ submission, score }` written
    by `score-eval`, awaiting the fast pass's warehouse write)
  - `submissions/score-queue/parked/...` (a submission that failed 12
    scoring or finalize passes; reads as `scoring`, never retried)
  - `submissions/processed/...` (terminal)
  - `submissions/unverified/...` (held; never scored until an operator promotes
    it)
- a processed submission holds the payload accepted at submission time, less
  the runtime output stored beside it
- the warehouse is the durable store for aggregate metrics, and eval sample
  results for per-sample outcomes; neither is the source of truth for the
  original payload

**Transient artifacts the tree does not list.** The local-fs backend writes
each object by staging a complete body under a `.tmp-{uuid}` sibling (some with
a further `.tmp` or `.parquet` suffix) and renaming it into place, so a reader
never sees a half-written one. None is an object a keyspace reads: every
listing selects by a rule a staging name fails, so a stranded one is inert and
safe to delete. Nothing sweeps them. A staged job body in the job
queue is different: `queue-maintenance` deletes it after `todo_tmp_max_age_secs`
([operations.md](operations.md)).

## 3. Metadata contract

Metadata covers benchmark definitions and the records of §1.1.

Benchmark logical key:

`benchmarks/{benchmark_id}.toml`

Each benchmark definition is a single TOML document. The `benchmark_id` is the
filename without `.toml`.

```toml
# benchmarks/prefill_throughput_256.toml
benchmark_type = "prefill_throughput"
parameter_prefill_tokens = 256
```

```toml
# benchmarks/eval_ifstruct_release_v1_0.toml
benchmark_type = "eval"
parameter_eval_id = "ifstruct"
parameter_dataset_name = "release_v1_0"
parameter_max_tokens = 8192
```

Servers scan benchmark definitions at startup and fail fast if any definition is
invalid. See [benchmarks.md](benchmarks.md) for field definitions.

An organization's private benchmarks are the `org_benchmarks` record
([benchmarks.md §1.1](benchmarks.md#11-private-benchmarks)), keyed by `org_id`
and `benchmark_id`:

```toml
# org_0195c3e2-a4f3-7b8c-9d1e-2f3a4b5c6d7e, eval_acme_internal_v3
benchmark_type = "eval"
parameter_eval_id = "acme_internal"
parameter_dataset_name = "v3"
parameter_max_tokens = 4096
```

The document is exactly a public entry's: the key carries the id and the
organization, and the body carries neither. Keyed by the minted id rather than
the handle, so an entry cannot follow a handle that is released and claimed by
another organization.

The public catalog is read once at startup and cached for `catalog_ttl_secs`;
an organization's entries are read **on each read** that reaches them, so a
write is served on the next read and nothing has to be invalidated. An
organization with no entries has an empty catalog, which is not the
misconfiguration an empty `benchmarks/` is. An unreadable entry is logged and
skipped, yet it still holds its id: it refuses its organization's delete
(§3.2.5), and a delete finds it by key rather than by a parse.

The server's own passes (scoring, the dataset cache, requeueing, campaign
administration) read every organization's entries at once. An entry whose body
does not parse is skipped, and any other failed read fails the whole read.
**An id is kept under at most one organization.** The writer enforces it, since
the key (organization and id) cannot; a pair planted behind its back resolves
to neither entry server-side.

The client record, `clients`, keyed by `client_id`, is a JSON object with these
fields:

| Field | Type | Description |
|-------|------|-------------|
| `client_id` | string | Derived from public key (see [authentication.md §1](authentication.md#1-identity-model)) |
| `public_key` | string | Hex-encoded Ed25519 public key |
| `organization` | string | Free-text label the device sent about itself, not ownership (§3.2.4). Defaults to `"unknown"` for a record that predates the field. |
| `client_details` | string | Freeform description |
| `name` | string | An operator sets the name. The record omits the field when the device has no name. |
| `contact_email` | string | Contact email for admin approval |
| `status` | string | `pending` or `approved` |
| `registered_at` | string | ISO 8601 registration time |
| `device_name` | string or null | Device model / marketing name; null if not set |
| `device_form_factor` | string or null | One of `phone`, `tablet`, `laptop`, `desktop`, `server`, `embedded`; null if not set |
| `device_os_name` | string or null | OS name; null if not set |
| `device_os_version` | string or null | OS version string; null if not set |
| `device_cpu_arch` | string or null | Raw CPU architecture; null if not set |
| `device_os_family` | string or null | Raw OS family; null if not set |
| `device_chip_model` | string or null | Chip / SoC model; null if not set |
| `device_ram_bytes` | int or null | System RAM in bytes; null if not set |
| `device_gpu_model` | string or null | GPU model; null if not set |
| `device_gpu_vram_bytes` | int or null | GPU VRAM in bytes; null if not set |
| `device_npu_model` | string or null | NPU model; null if not set |
| `device_npu_vram_bytes` | int or null | NPU VRAM in bytes; null if not set |
| `capabilities` | string[] | Free-form capability flags the client reports (e.g. `runtime:llama_cpp`); omitted when empty, and absent on legacy records. Unioned with the flags the server derives from `device_*` for job matching ([plan-ingestion.md §5](plan-ingestion.md#5-capability-matching)). |

A client's **tags** are not part of this record (§2, "Record contract").

Its **signature migration** is not part of this record either. The
`signature_migration` marker holds the time that client first signed a `v1`
payload:

```json
{ "first_seen": "2026-03-08T10:04:29Z" }
```

Its presence refuses that client the timestamp-only fallback
([authentication.md §2.3](authentication.md#23-timestamp-only-signatures)). It
sits outside the client record for two reasons: the migration ends, and once it
does this table is dropped, where a record field would outlive it; and
writing it never touches the client record, so it cannot clobber a concurrent
status change (client records are written whole, with no compare-and-swap).
Nothing deletes a marker. One that outlives its client is harmless:
re-registering the same key inherits it, which *denies* the fallback, the
strict direction.

Its **permissions** are not part of this record either. `client_permissions`
holds the set an operator granted to that principal:

```json
{ "permissions": ["perform_work", "submit_results"] }
```

A user's set lives in `user_permissions` (§3.1.5). An **absent
object** and an object holding `[]` are two states, kept apart. An absent object
is a record nobody has granted, and it grants nothing; no default fills it in,
and an operator grants such a record by hand. `[]` is a set an operator cleared.
The two grant alike and are stored apart so an operator can see which records
still need granting, which is why the set is one object rather than a marker per
permission.

`queue-maintenance` and plan ingestion read the client sets **whole**, once per
pass, and join them against the client roster in memory. An entry a backend
cannot read is left out of that join, so the client reads as holding nothing:
the direction that leaves a plan waiting rather than matched to a machine that
is refused.

The set sits outside the client record because that record has two writers of
opposite trust: a device rewrites its own record when its profile changes, and
an operator writes it through the CLI, both whole and without compare-and-swap.
A device that read its record just before a revocation and wrote just after
would restore the permission. A separate object closes the race, because the
device never writes it. A write replaces the set atomically, and the CLI's
read-modify-write is one transaction conditioned on the read, so an operator
whose write loses a race learns of it.

The server deletes the set with its client. A re-registration does not inherit
the old set: registration writes the set before the record, replacing whatever
is there.

**Pre-auth keys** admit a *client*, and only a client; a user is admitted from
`user_preauth` (§3.1.5). One `client_preauth` record per key. Each stores `sha256(secret)` (never the
secret), `usage` (`single_use` / `multi_use`), `created_at`, optional
`expires_at`, and the tags, organization label and owner (§3.2.4) to seed onto a
registering client. The owner is omitted when the key names none. `minted_by` is
the account that minted the key through the API, omitted for a key the host
minted. A valid key always approves the client, so there is no per-key approve
flag. The record is **write-once**: a single-use key is deleted as it is spent,
`revoke` deletes on demand, and `clients preauth prune` deletes expired keys. A
multi-use key is read-only on consume.

Spending a single-use key first inserts a `client_preauth_spent` marker holding
the spend time, then deletes the record. The insert is exclusive, so it, not
the delete, makes exactly one winner of concurrent registrations, across
replicas too. A marker therefore outlives the record it retired, and only a
marker with no consumable record left may be removed. `clients preauth prune`
sweeps the record-less markers, and the markers of the expired records it
deletes. The marker is scoped to its kind, which is why a key is never *copied*
between `client_preauth` and `user_preauth`: the same key under both could be
spent once under each. See
[authentication.md §3.2](authentication.md#32-pre-auth-keys).

### 3.1. The user principal

A **user** is the operator principal. It authors work where a client does it.
It gets its own records rather than fields on the client record, because nothing
about it is device-shaped and a fleet pass that lists `clients` must not reach
one.

**Records are split by kind; attributes are shared only when the kinds share the
value.** A *record* (`users`, `clients`) is separated: the two hold different
shapes, and listing `clients` is the fleet the matcher narrows. The keypair
claim is shared, because one keypair may belong to one principal across both
kinds, so a shared table is the lock (§3.1.3). An attribute whose value
differs by kind is separated, even where the object has the same shape:
permissions (the vocabulary is partitioned,
[authentication.md §5.2](authentication.md#52-the-vocabulary)) and pre-auth
keys. A reader therefore always knows which kind it deserializes, and a delete
of one kind cannot reach the other's object.

#### 3.1.1. The account: `users`

```json
{
  "user_id": "user_0195c3e2-a4f3-7b8c-9d1e-2f3a4b5c6d7e",
  "contact_email": "operator@example.com",
  "account_type": "human",
  "status": "active",
  "created_at": "2026-09-04T12:00:00Z"
}
```

Five fields, none optional; a record written before `account_type` reads as
`human`. A campaign reader carries a sixth, `campaign_scope`, the ids of the
campaigns it reads ([Users](api/users.md#the-rules-that-make-delegation-safe));
every other account has none. The scope is the `campaign_scope` column and not
the body, as the type is `account_type`, so a rolled-back binary that rewrites
the body does not erase it. Still, an older binary ignores the scope while it
runs and serves a reader as a member, so disable readers before rolling back
([Users](api/users.md#the-rules-that-make-delegation-safe)). Reverting migration
`0011` is refused while a reader exists. The id is a hyphenated **UUIDv7** under
a `user_` prefix, so the table lists in creation order with no separate index.

Only `status`, `account_type` and `campaign_scope` change after creation, and
only by an administrator, never by the account itself. The id and `created_at` are
immutable, and the address is the index key, so changing it is a delete and a
create (§3.1.2). A write replaces the whole record with no compare-and-swap:
two changes that race leave whichever landed last, including the field the
other did not set, so a retype racing a disable can restore the old status.
Retype an account while nobody is changing its status. Every create is under a
freshly minted id, serialized against a second create for the same address by
the claim in §3.1.2.

[authentication.md §5.11](authentication.md#511-users) carries the
field-by-field rationale.

#### 3.1.2. Address → account: `user_email_index`

```text
operator@example.com   →  user_0195c3e2-a4f3-7b8c-9d1e-2f3a4b5c6d7e
```

**The address is the key; the account id is the value.** One read answers
"who holds this address?", and an exclusive insert answers "is it taken?"
atomically: two creates for one person contend for *the same key* and exactly
one wins. A lock has to be one key.

The address is used directly, not hashed: the account's `contact_email` is
case-folded when it is created, and it *is* the index key. Case is the only
thing folded: `operator+ci@` and `operator@` are two accounts, which is how a
service account gets an address distinct from its owner's.

**Open: a non-ASCII address has more than one Unicode spelling.** NFC and NFD
forms of one address are different keys. No address in use is non-ASCII.
Closing it changes how the key is derived, handled by rebuilding the index from
`users` (§2).

Deleting an account removes the key. A rename is a delete and a create, never a
blind overwrite of the record, or the old key keeps pointing at the account.
An operator's create and a Clerk sign-in's provisioning both claim
here, and each releases its claim when the writes it was made for fail. A claim
stranded by a crash is cleared by an operator, never adopted automatically,
because it is indistinguishable from an attempt still in flight.

#### 3.1.3. Keys: `user_keys`, and the claim that indexes them

```text
user_keys (user_id, key_id)                  ← the registration
  { "key_id": "userkey_9f2c…", "public_key": "a3f8…", "key_details": "work laptop",
    "added_at": "2026-09-04T12:00:00Z" }
  { …, "key_details": "console app, Chrome on macOS",
    "added_at": "2026-09-04T12:00:00Z", "expires_at": "2026-10-04T12:00:00Z" }

public_key_index (sha256 of the raw public key bytes)   ← the claim, and the reverse mapping
  ev1_… | user_…
```

A user holds many keys, one per machine. The registrations are stored under the
account; the reverse direction is `public_key_index`, which has to exist anyway,
so there is no second index.

A `key_id` is `userkey_` plus the hex `sha256` of the public key, a pure
function of the key: two registrations of one key described differently are one
key, and re-registering a revoked key restores the same id. A revocation is
not a permanent ban on a key: delete the account to retire an identity.
`key_details` describes the machine, so "revoke the laptop" is decidable from a
listing.
`expires_at`, on a key made to sign in one browser, is when it stops signing; a
machine's key has none, and the record stays after it passes, until revoked.

**Write order.** Registering claims `public_key_index` first, then writes the
registration. A crash between them leaves a claim with no registration, which
authenticates nothing. Revoking deletes the **registration first**, then the
claim. Authentication reads the registration, not the claim, so the opposite
order would leave a revoked key that still authenticates. Both orders leave the
same, fail-closed kind of leftover: a claim with no registration.

##### One keypair, one principal: `public_key_index`

It is the lock ("is this keypair already somebody's?") *and* the reverse mapping
from a keypair to its owner. A client id is `ev1_` + `sha256(key)` and a key id
is `userkey_` + the same digest, so without one claim spanning both kinds, a
holder could register one key as a client and as a user, and choose per request
which principal to present, bypassing the permission partition
([authentication.md §5.2](authentication.md#52-the-vocabulary)).

A signed request names its own principal, so authentication reads the
registration directly (`user_keys` by account and key id); a forged
`X-Client-Id` names a row that does not exist. Only a key-only request, which
has no principal to address, reads the claim
([authentication.md §5.12](authentication.md#512-signing-in-from-a-browser)).
Both registration paths, client and user, claim it.

#### 3.1.4. Tags, not here

A user has no tags.

#### 3.1.5. Permissions and pre-auth: each kind's own

Both are attributes, and both are separated by kind because **their bodies
differ by kind**: the table tells a reader which type it deserializes.

- **Permissions** are `user_permissions`, beside `client_permissions`, with the
  same object-per-principal shape and the same absent-object answer: nothing.
  Only the client table is listed; every user read is by principal id.
- **Pre-auth keys** are `user_preauth`, with the spent marker in
  `user_preauth_spent`. They share the design of `client_preauth`:
  `sha256(secret)` and never the secret, single- or multi-use, an optional
  `expires_at`, and a spent marker claimed by an exclusive insert. The
  records differ: a client's key carries `default_tags`,
  `default_organization` and `default_permissions` for the record its
  registration creates; a user's carries `user_id`, the account it admits, and
  no permission template, since the account exists before its key and is
  granted directly. The token prefixes differ too (`client_preauth_` and
  `user_preauth_`).
- **The first sign-in** is a `user_awaiting_sign_in` row, an empty marker an
  operator's create writes and the account's first key registration or Clerk
  sign-in deletes. Its presence is the one fact the keys cannot give: that
  nobody has signed in as the account. An account created before the marker
  existed has none, so it reads as signed in. The key registration deletes the
  marker before it writes the key, so an account never holds a key while still
  marked.
- **The first Clerk sign-in** is a `user_first_clerk_sign_in` row,
  `{ "at", "prior_keys" }`: when the account first signed in through Clerk and
  the ids of the keys it held then, besides the one that sign-in registered.
  It is written once, by an exclusive insert, after the sign-in's key, so of
  racing first sign-ins one records and a refused one leaves the next sign-in
  the first. Two racing first sign-ins can each list the other's new browser
  key, so the winner may record that key among the earlier ones. A pre-auth
  key's registration clears `user_awaiting_sign_in` before it, which is why
  the two are apart
  ([Users: Signing in through Clerk](api/users.md#signing-in-through-clerk)).

#### 3.1.6. Deletion and disabling

**Prefer disabling.** `status: "disabled"` refuses every request from the
account and leaves the record in place, so the plans it filed stay attributed to
a principal that still resolves. Deletion is for an account created in error.

A delete reads the address and the key ids first, then deletes the account
record first, so the account stops authenticating in one write and every
remaining key is inert. It then removes the registrations, their
`public_key_index` claims, the address claim, the permission set, the
membership (`user_orgs`, §3.2.3), the first-sign-in marker and the first
Clerk sign-in record. A crash partway leaves state that grants nothing; a
leftover address claim must be cleared before the account is created again.

No reconciliation pass reaps a stranded user key or address claim: `reindex`
reads client records only, and the key index cannot be listed, so a leftover
claim stays until an operator removes it.

### 3.2. Organizations

A provisional shape, a holding position until a longer-term tenancy model
lands: the record and its handle claim (§3.2.1, §3.2.2), memberships (§3.2.3)
and device ownerships (§3.2.4).

An organization holds no permission, but these records are inputs to
authorization: a membership bounds what its account's bare grants reach, and an
ownership decides which organization's administrators reach a device and which
private benchmarks and vault resources it is served. What each decides is
[authentication.md §5.2](authentication.md#52-the-vocabulary) and
[topology.md §7](topology.md#7-decisions-per-object).

**Two relations, each its own record keyed by the id it describes**, so each
fact has one place to be true:

| Relation | Where it lives | Values |
|---|---|---|
| user belongs to organization | `user_orgs` | an `org_id`; every account has one |
| device belongs to organization | `client_owners` | `{type: "org"}`, or no record |

**There is no reverse index, deliberately.** "Who belongs to this organization"
and "what does it own" filter the two relation tables. An index would be two
writes where there is one, a repair loop, and a class of bug where the answer is
confidently wrong. The cost falls on operator surfaces only, over people-sized
and fleet-sized reads.

#### 3.2.1. The record: `orgs`

```json
{
  "org_id": "org_0195c3e2-a4f3-7b8c-9d1e-2f3a4b5c6d7e",
  "slug": "acme",
  "display_name": "Acme Corp., Inc.",
  "status": "active",
  "created_at": "2026-09-04T12:00:00Z"
}
```

`org_id` is minted, never derived: an organization holds no key, and deriving it
from the name would make a rename a new organization. It is a UUIDv7 under an
`org_` prefix, so `orgs` lists in creation order and the kind is readable off a
bare id.

`slug` is the index key, stable. `display_name` may be
rewritten. **A rename touches the display name only**, so no stored reference
goes stale. An organization that needs a different handle is a new organization.

`status` is `active` or `disabled`. `disabled` marks a wound-down organization
without deleting the record its members came from. A disabled organization
takes no new member: a create or a move into it is refused, and Clerk
provisioning creates no account in it
([authentication.md §5.12](authentication.md#signing-in-through-clerk)). Members
keep what their membership reaches. There
is no `pending`: nothing self-registers an organization.

#### 3.2.2. Handle to organization: `org_slug_index`

```
acme    → org_0195c3e2-a4f3-7b8c-9d1e-2f3a4b5c6d7e
```

The same shape as `user_email_index` (§3.1.2), for the same reasons. The handle
is folded and charset-checked (`[a-z0-9_-]`, at most 64 characters) on the way
in, so `" ACME "` and `acme` reach one key. A handle **may not begin `org_`**,
which is how an id is spelled, so the two namespaces stay disjoint.

The claim is written **before** the record and released **after** it. A crash
between the two strands the handle rather than freeing one an organization still
holds: recoverable by hand (`orgs release-claim <slug>`,
`orgs create --adopt-stranded-claim`).

#### 3.2.3. Membership: `user_orgs`

```json
{ "user_id": "user_0195c3e2-…", "org_id": "org_0195c3e2-…" }
```

**Every account has a record.** Written by an administrator assigning or
creating an account, and by Clerk provisioning; never by an account naming an
organization for itself. An account created with no organization named gets a
new one of its own. An assignment resolves
the organization first, so a membership names a record that exists. Nothing
clears one but the account's delete (§3.1.6); `orgs delete` refuses while an
account is a member (§3.2.5).

#### 3.2.4. Ownership: `client_owners`

```json
{
  "client_id": "ev1_…",
  "owner": { "type": "org", "org_id": "org_0195c3e2-…" }
}
```

The tag is `type`, and `org` is its only value: only an organization owns
things. The same object is the `owner` on a campaign (§3.3) and on a vault
record (§3.4).

**Distinct from the client record's `organization`**, which is free text the
device sent about itself. An ownership points at a record. Merging them would
reinterpret every stored label as a membership nobody approved.

A fresh self-registration has no record. A registration with a pre-auth key that
names an owner writes one before the client record; a registration without one
clears whatever is there, since a device deleted and registered again comes back
under the same id. Rejecting or deleting the device deletes its ownership,
best-effort.

#### 3.2.5. Deletion

`orgs delete` is **refused while anything still names the organization**: a
membership, a directly owned device, an `org_benchmarks` entry,
a live descriptor catalog entry, a campaign or vault record it owns, or an
unexpired client pre-auth key whose `default_owner` it is. A private benchmark
counts by its key, so an unreadable one counts too; left under a deleted id, it
would still hold its benchmark id and dataset pin server-wide. `--detach` clears
the device ownerships first; a member is moved or deleted, and the rest is
cleared one record at a time. The refusal exists because ids are minted: a
stranded reference never resolves again, silently. An account owns nothing, so
`users delete` refuses nothing.

A relation can outlive its record when a create or a teardown fails partway;
the refusals count it, and `--detach` clears it like any other.

The record is deleted before the handle is released, as in §3.1.6: the record
is the existence authority.

### 3.3. Campaigns

A **campaign** is the stable id for work whose plan keeps being revised. A plan
manifest is an immutable ingestion, so changing what a run covers files a new
plan under a new `plan_id`. A campaign is the identity those revisions belong
to: a minted id that never changes, and a `current_plan_id` naming the plan
being executed.

**A campaign mints its plans.** Nothing attaches an existing plan to a campaign.
A campaign is created with its first plan, and each revision ingests a new plan
recording the campaign and the plan it supersedes.

```text
Campaign ──current──> P2 ──previous──> P1
```

**One plan, one campaign.** `campaign_id` is written on the manifest when the
plan is minted and never moved. (Two campaigns' plans may still *share a job*
where they describe the same cell: the plan is exclusive, not the work.)

**The chain is the history; the campaign holds the head.** Walking
`current_plan_id` back through each manifest's `previous_plan_id` is what a
campaign has run. The chain points backwards because a plan is written once.

```json
{
  "campaign_id": "campaign_0195c3e2-a4f3-7b8c-9d1e-2f3a4b5c6d7e",
  "name": "Nightly LFM2 regression",
  "owner": { "type": "org", "org_id": "org_0195c3e2-a4f3-7b8c-9d1e-2f3a4b5c6d7e" },
  "current_plan_id": "plan-0195c400-1111-7000-8000-000000000002",
  "labels": { "study": "lfm2-regression", "device": "s26" },
  "created_at": "2026-09-04T12:00:00Z",
  "updated_at": "2026-09-18T09:30:00Z"
}
```

No index: the minted id is the handle. The record lives with the plans it names.

A session campaign has no `current_plan_id` until its first session. Some
older records also omit this field. Only ingestion sets it, so it always names
a plan this campaign minted, though possibly one an older build deleted.

`owner` is **required**: an unowned campaign is one no scoped caller could
administer. It names an organization. A plan has no
owner; its campaign does, so handing a campaign over rewrites this record and no
plan. It also deletes the campaign's `campaign_group_members` row when its group
has another owner ([§1.1](#11-where-records-live)).
Who may read and administer a campaign is
[Campaigns: Who may do what](api/campaigns.md#who-may-do-what).

`labels` are free `key: value` pairs for grouping and filtering, on the rules of
an AWS resource tag: at most 50, one value a key, a key of 1 to 128 characters
and a value of 0 to 256, each of letters, digits, spaces and `_ . : / = + - @`,
with no space at either end, compared as written. Absent on a record nobody
labelled. Nothing on the server reads a label.

`state` is `"archived"` on a campaign its administrator took out of use, which the
console's listings hide by default and which takes no new plan. Absent while the
campaign is active, so older records read as active. It is a column beside
`labels`, outside the body, so a rolled-back build that rewrites the body keeps
it.

`session_of` names the account on a **session campaign**: the campaign that
holds the sessions of that account in the organization that owns it
([session campaigns](api/campaigns.md#session-campaigns)). Other campaigns omit
`session_of`. The API's campaign record does not show it. The SQL store writes
it to the `session_user_id` column. An older binary can replace the body
without removing the marker. The `session_org_id` column holds the owner's
organization. A unique index permits one campaign per account and organization.
Concurrent first requests use the same campaign. Session filing requires the
PostgreSQL record store configured in `[database]`. Filesystem and S3 record
stores reject the request before creating a campaign. A PostgreSQL deployment
can still use filesystem or S3 object storage for artifacts.

**A pointer with an owner, not a container.** A campaign holds no jobs and gates
nothing but new plans while archived. `queue-maintenance` neither reads nor writes it, and deleting a
campaign leaves its plans on their own lifecycle.

**The two writes, and their order.** Filing a revision writes the plan manifest
first and advances the campaign second. A failure between them leaves a plan
that names the campaign. Creating a campaign keeps the same order. If the
campaign write reports a failure, the route reads the campaign back. It treats
a plan in the campaign's current head or history as committed. Otherwise, it
preserves the plan: a timed-out write can still land after the read. Reconcile
the write outcome before cancelling or refiling. For a confirmed staging
orphan, refile first to preserve its live jobs
([recovery](operations.md#35-recover-from-a-failed-campaign-filing)).

#### 3.3.1. Ownership

`owner` takes the one owner shape (§3.2.4). The administration rules are in
[Campaigns: Who may do what](api/campaigns.md#who-may-do-what) and drawn in
[topology.md §7.3](topology.md#73-campaigns-and-vault-resources-one-ownership-rule-read-twice).

#### 3.3.2. Concurrency

An edit replaces the whole record with a **compare-and-swap on the record
read**: it lands only if the stored record still equals the one it read, and
otherwise writes nothing: the update matches the row only where it still holds
what was read. Every edit moves `updated_at`, so a record never returns to an
earlier value and the contents serve as the version. A create operation writes without a version check.

A filing into a campaign (a plan through
[`POST /api/v1/campaigns/{campaign_id}/plans`](api/campaigns/file_plan.md) or
`campaigns ingest`, a variant edit, a document revision, a re-run, a
recalculation or a revert) re-reads the record and advances it only if it still
names the plan the filing supersedes and has the same owner. Of two filings at
once, one advances and the other is cancelled. A rename, relabel or archive that
lands between the read and the write is kept, and the filing writes again on top
of it, up to three tries in all; a filing that loses all three is cancelled and
answers `409`. A delete is unconditional: a filing that advances between the
delete's last read and the delete leaves its plan running with no campaign.

A write that asks for the state the record is already in writes nothing to it and
does not move `updated_at`, so it is safe to retry.

### 3.4. The vault

A **vault resource** is a private artifact a plan can name: one uploaded file of
a customer's own checkpoint or an internal build. The record is an index entry
plus a gate over one blob. The reasons are [vault.md](vault.md); the routes are
[Vault](api/vault.md).

**The blobs and the records are kept apart, and the split is the security
boundary.** The blobs are on the object store; the records are tables (§1.1).

```text
vault-resources/
  {principal_id}/blobs/{sha256}
                        ← the bytes of one file, uploaded for that principal.
                          Written only whole and only if the bytes hash to
                          {sha256}.
vault-staging/
  {principal_id}/{uuid} ← S3 only: the bytes of one blob while mgmt computes
                          their digest. No record names one.
vault (resource_id)     ← name, owner, object_key, sha256, bytes, artifact,
                          origin, created_at. Written once, never edited.
vault_imports (owner_id, import_sha256)
                        ← resource_ids: the records one import of a public
                          model wrote, or the archive record of one
                          HuggingFace directory source. A later write
                          replaces the entry.
```

The `owner` is the one owner shape (§3.2.4). The `artifact` is the plan variant
the file was uploaded as, with every file of it as
`{resource_id, filename, sha256}`, so each record of one upload carries the same
artifact and knows its own file by its id. A record written before uploads went
through mgmt has no `artifact`.

The `origin` is the public source the file is a copy of. mgmt writes it only
when mgmt itself fetched the bytes; an uploaded file has none, because mgmt
cannot check where uploaded bytes came from. An origin names its source at one
full 40-character commit, and the record's `sha256` names the stored bytes. Two
kinds:

- `{"source": "huggingface", "org": …, "repo_name": …, "commit": …, "path": …}`
  is a HuggingFace repository. `path` is one file in it, absent if the record
  holds the whole repository packed into one archive.
- `{"source": "github_release", "owner": …, "repo": …, "commit": …, "asset": …}`
  is one release asset of a GitHub repository, built at that commit.

**A record's key is always its own owner's blob**
(`pipette_core::vault::blob_key`): the first segment under
`vault-resources/` is the owner's principal id. `VaultObjectKey` refuses a key
that is absolute, carries a `..` segment, or already begins with
`vault-resources/`, so no record names an object outside the prefix. The prefix
holds every principal's artifacts, so existence there is not entitlement.

**A blob is written only whole, and only as its digest says.** A reader never
sees a partial blob or one its key misnames. An upload a dying process leaves
open, and a staging object whose delete failed, are reclaimed by the bucket
lifecycle rule ([operations.md §5.2](operations.md#the-vault-prefix)). The
`sha256` on the record is therefore checked when the blob was written, and the
client still verifies what it downloaded, which catches a blob replaced behind
mgmt's back.

**A blob is deleted after the records.** A resource delete removes the blobs no
remaining record of that owner names, so a failure leaves a blob no record names,
never a record without its blob. One race does leave such a record: a record
written for the same file while the delete runs can outlive the blob, until the
file is uploaded again. A blob no record names stays until
`pipette-mgmt vault prune` takes it
([cli.md](cli.md#pipette-mgmt-vault-listshowdeleteprune)).

**An import entry maps an import to its records**, by a digest of the model's
origins and file list. A retry of the same import reuses the records and
downloads nothing again, but only if each record the entry names still exists.
A replaced entry's records stay in `vault` as duplicates.

**A source entry maps one HuggingFace directory source to its archive record**,
by a digest of the repository, commit, prefix and file list. The archive of a
commit is the same each time. An import of a different model with that source
uses the blob of that record. That import downloads nothing for the source. Each
import that stores the archive replaces the entry, so the entry names the newest
record. If that record or its blob does not exist, the import downloads the
source again.

#### 3.4.1. Concurrency

**A record is immutable**: written once under a minted id and deleted when no
longer wanted. A plan carries the id in a URL, so a record that could be
repointed or handed over would make that URL mean something else later;
different bytes or a different owner are a new record. One writer per key and no
second write, so no compare-and-swap.

**Two uploads of one blob** write the same bytes under the same key; whichever
completes last stays, and it is the same file.

**An import that reuses a blob does not lock it.** An import can find a gguf
blob or an archive that the owner holds, and then write a new record that names
that blob. A delete of the last other record that names the blob can run between
those two steps. The delete then removes the blob, and the new record names a
blob that does not exist. The import checks the blob again before it writes the
record. That check makes the window short, but the window stays open.

### 3.5. Model params

A **model-params row** is one model's parameter counts in millions. The rows are
the model parameter table
([warehouse.md](warehouse.md#model-parameter-table)): the scorer reads them for
the counts a warehouse row stores, and a filing reads them for its
`uncatalogued_model` warning. A row is added, edited and deleted on its own, so
a model gets its counts without a release.

The `model_params` table has a column per field (`total_millions`,
`active_millions`, `note`, `updated_at`, `updated_by`). The key is the
normalized model name (`acmelm-4.5b-text`) or a vault resource id, confined to
`[a-z0-9._-]`. Both counts are positive and
`active` is at most `total`, equal for a dense model. `note` is optional text of
at most 500 characters on where the counts come from; nothing reads it but a
person.

```json
{
  "key": "acmelm-4.5b-text",
  "total_millions": 4512,
  "active_millions": 4512,
  "note": "summed tensor counts of model.safetensors at 93f895af: 1,728,801,536",
  "updated_at": "2026-10-10T18:00:00.000000Z",
  "updated_by": "user_0195c3e2a4f37b8c"
}
```

**Seeded once.** The migration that creates the table inserts the
entries of the `model_params_mapping.toml` file the rows replace, each under its
normalized key with a `null` `updated_by`.
[`models import`](cli.md#models-import-rows-from-a-file) adds rows from such a
file, and leaves a key that has a row alone.

**Read when scoring.** A scoring pass loads the rows once and stores each row's
counts on the warehouse rows it writes. An edit reaches the rows scored after
it; `fix-model-param` rewrites the ones stored before. A read of a plan's
results fills an empty count from the rows and rewrites nothing
([Model parameters](api/model-params.md)).

**Last writer wins.** A write replaces the whole row and a delete is idempotent.

## 4. Submission contract

New submissions are written to a flat inbox:

`submissions/incoming/{job_id}.json`

Neither `incoming/` nor `processed/` is partitioned: both are flat keyspaces over
`job_id`. The scorer drains `incoming/` and reads `benchmark_id` and `client_id`
from each payload.

Every body enters at `incoming/`, whatever its `message_type`. A
`message_type: "failure"` body carries no measurement, but it carries the
identity of the cell nothing could measure, so the scorer records one warehouse
row per metric that cell intended to produce
([warehouse.md](warehouse.md#failure-rows)). A synthetic `"system"` failure
that `queue-maintenance` writes takes the same path.

The stored JSON is immutable after write.

When scoring succeeds:

- derived metrics are written to the warehouse
- for eval benchmarks, eval sample results are written
- the submission moves from `incoming/{job_id}.json` to
  `processed/{job_id}.json.gz`

If scoring fails, the submission stays in `incoming/` and is retried on the
next run. Each run pages through `incoming/` and the `score-queue/` stages past
the last id it listed, so jobs that keep failing never hold back the ones after
them. The server refuses an eval body with no completions, or with a corpus
digest that is not its entry's, but one stored before those checks, or one
the scoring service refuses, or whose score never finalizes, never scores.
Each failed pass of a queued job, `score-eval`'s of a `to_do` job and
`process-submissions`' finalize of a `to_finalize` one, is counted in
`score-queue/failures/{job_id}.json` as `{ attempts, error }`, cleared when the
step succeeds. A pass that cannot connect to the service, or gets a `502` or
`503`, counts nothing and pauses; a timeout or `504` is counted, as it may be
the job's own size, and pauses. At 12 attempts, about an hour of the
five-minute crons, the submission moves to `score-queue/parked/` (from
`to_finalize/`, without its score), the log says `eval failed every scoring
pass; parked` at warn with the job, benchmark and client ids and the stage, and
no pass retries it. The job still reads as `scoring`. List `parked/` to find
them; to retry one, move its body back to `to_do/` and delete its `failures/`
entry.

The processed submission preserves the original payload, less the runtime
output, which is stored beside it ([§4.2](#42-runtime-output)).

`processed/` is an operational archive, not the durable scored-results store.
It may be retained, pruned or deleted independently of the warehouse.

Files in `processed/` are gzip-compressed (`{job_id}.json.gz`, level 6); read
them with `zcat`. Files in `incoming/` stay plain `.json`, so ingress is a
single fsync.

A stored submission, eval (the body fields are the device protocol's,
[httpapi.md §2.7](httpapi.md#27-post-benchmarks)):

```json
{
  "job_id": "job-660f9500-...",
  "benchmark_id": "eval_ifstruct_release_v1_0",
  "benchmark_type": "eval",
  "client_id": "ev1_a3f8...",
  "device_name": "Jetson Orin Nano 8GB",
  "device_form_factor": "embedded",
  "device_os_name": "Linux",
  "device_os_version": "Ubuntu 22.04",
  "device_chip_model": "NVIDIA Jetson Orin Nano",
  "device_ram_bytes": 8589934592,
  "model_name": "llama-3.2-1b",
  "model_quant": "q4_0",
  "model_params_total_millions": 1000,
  "runtime_name": "llama.cpp",
  "runtime_version": "b5000",
  "submitted_at": "2026-03-10T12:05:00Z",
  "completions": [
    {"id": "a1b2c3d4e5f6", "completion": "The answer is B"},
    {"id": "f6e5d4c3b2a1", "completion": "The answer is D"},
    {
      "id": "51cd2cdc9277",
      "completion": "",
      "failed": true,
      "failed_reason": "[2026-03-10T12:04:51Z] llama-server crashed mid-completion: exit signal: 11 (SIGSEGV)"
    }
  ]
}
```

A `completions[]` entry may carry the optional `failed` (default `false`),
`failed_reason`, `stop_reason` and `completion_tokens` (default `null`)
([canonical enum](scoring-service.md#per-sample-stop_reason-canonical)). All of
them default on parse, so a stored body from a client that predates them still
reads. See [scoring-service.md](scoring-service.md) for what the scorer call
forwards and strips.

The server injects `client_id`, `submitted_at`, `job_id` and `benchmark_type`
into the stored JSON. The `device_*` hardware fields are the client's.
`model_descriptor` and `runtime_descriptor` are stored as JSON strings whose
contents are JSON, as sent. Standard deviation is reported per timing field
(e.g. `prefill_time_ms_stddev`); see [benchmarks.md](benchmarks.md) for
per-type fields and propagation.

### 4.1. Unverified submissions

With `[unverified_submissions] enabled = true`
([config.rs](../crates/pipette-core/src/config.rs)), a submission
from a **pending** (validly signed but unapproved) client is held. The payload
is validated like an approved one and written to:

`submissions/unverified/{client_id}/{job_id}.json`

The keyspace is partitioned by `client_id`, then flat over `job_id`. The stored
JSON is immutable and carries the caller's real `client_id`, `job_id`,
`submitted_at` and `benchmark_type`, injected as for an approved submission.
The three
[`requested_*_flags`](warehouse.md#requested_model_flags--requested_runtime_flags--requested_benchmark_flags)
are null: this path binds no claim, so there is no lease to read the authored
`spec` from.

A held submission is invisible to the scorer, the warehouse, the eval sample
results and the `fix-*` family. The only consumers of this tree are the operator
`unverified` subcommands ([cli.md](cli.md)), none of which takes the mutate
lock:

- `promote --client-id <id>` re-stages a client's held submissions into
  `incoming/` once the client is approved, through the routing the live path
  takes. Each object is deleted from the unverified tree only after its
  re-stage write succeeds. A held object whose job already has a record, a
  job source or a job queue entry is refused and stays held: its `job_id` was
  never checked against a lease.
- `delete --client-id <id>` discards a client's held submissions.
- `prune --older-than <age>` removes held objects across all clients by the
  backend's modification time (S3 `LastModified`, filesystem `mtime`), not the
  payload's `submitted_at`.

Listing cost scales with the archive, so run `prune` (or resolve clients)
regularly.

### 4.2. Runtime output

What the runtime printed while it ran, as a client captured it: the subprocess
the client spawned, or the app itself when the runtime runs in-process.

`submissions/runtime-output/{job_id}/{client_id}.json.gz`

```json
{"runtime_stdout": "…", "runtime_stderr": "…"}
```

Each key is present when the client captured that stream, and `""` records that
the process printed nothing to it.

This is the one part of a submission not kept in its body. Several paths read
whole bodies and need none of the output, and two full streams would grow a
throughput body of a few kilobytes to 2 MiB. So the write that stores a body in
`incoming/` first moves both streams here, and a body in `incoming/` or
`processed/` carries neither.

- **One object per client:** a job can hear from several clients. A retriable
  failure denies the job to one client and returns it to the queue, and another
  may then finish it. Each keeps its own output.
- **Written first:** the object is written before the result it belongs to, the
  `incoming/` body or the job's denial, so a result that came with output
  never exists without it. A crash between the two leaves an object with no
  result, which is harmless. A resubmission under the same lease replaces the
  object only if it carries output of its own.
- **Only when there is output:** a submission with neither stream writes no
  object.
- **Retriable failures keep theirs:** such a failure records no result, and its
  denial keeps only the last 4 KiB of its reason. This object keeps the
  rest.
- **Held bodies keep it inline:** a body under `submissions/unverified/` is
  stored whole. `unverified promote` moves the output here, and `unverified
  delete` and `prune` drop it with the body.
- **Capped:** each stream keeps at most its last 1 MiB, cut at ingest behind a
  leading `…`, because a runtime writes its final error last.
- **No expiry:** nothing deletes these objects on a schedule.
- **Not in the warehouse:** every metric row repeats its job's fields, so output
  there would be copied once per metric and rewritten on every run.

Read it with `pipette-mgmt runtime-output <job_id>` ([cli.md](cli.md)).

### 4.3. The outcome index

The table `submission_outcomes` holds each job's outcome
(`failed` for a `message_type: "failure"` body, `finished` for any other), so
`queue-maintenance` and plan filing read a job's outcome from a row rather than
from a body of tens of megabytes. A row outlives a record pruned from
`processed/`. A read of an outcome or a run uses these rules:

- A job with a pending marker (see below) reads its record in `submissions/`.
  An error from that read fails the read.
- A job with a row gets the outcome and the run from the row. The read does not
  read the record.
- A job with no row and no pending marker has no record.

A write that puts a body in `submissions/` uses three steps:

1. In one SQL transaction, the writer increments the generation of the job in
   `submission_outcome_repairs`, marks the job pending, and deletes the outcome
   row.
2. The writer writes the body.
3. If the generation is unchanged, the writer writes the outcome row and clears
   the pending marker. If another writer changed the generation, the writer
   increments the generation again and keeps the job pending.

If step 2 or step 3 fails, the submission write fails and the client resends
it. A failed write leaves the job pending. If the caller is cancelled after
step 1, the writer continues steps 2 and 3. If a conditional create finds a
body in `incoming/`, the writer puts back the row that the body had, or keeps
the job pending if it had none.

A move of a record between `incoming/`, the `score-queue/` stages, and
`processed/` keeps the submission body. The move leaves the row and the pending
marker as they are.

Each queue-maintenance run repairs at most 500 jobs that a writer marked pending
at least 15 minutes before. The run reads at most four records in parallel. It
writes the outcome row from each record and clears the pending marker. If no
record exists, the run clears the pending marker and writes no row. An
unreadable record keeps the job pending for a later run.

The generation check applies only to the database. A write that finishes after
repair clears an absent record publishes its row. An object-store PUT request
that finishes after its writer process exits can leave a record without a row.
Run `db backfill-job-cells` after every writer uses
outcome repair, to fill the rows that older writers did not write. Until the
command writes the row of a job, that job has no record for a read. The command
writes rows only for jobs that have a job source. Keep migration `0023` if you
roll back to an older build.

A `finished` row also holds `run_flags`. These are the flags that the record
proves the run held. The function `recorded_run_flags` gives them from the
normalized `device_*` fields and from `client_version`. A `failed` row holds no
flags. A row written before migration `0007` holds none until
`db backfill-job-cells` fills it
([cli.md](cli.md#pipette-mgmt-db-backfill-job-cells---dry-run)). A read of
the run of a `finished` row with no `run_flags` fails, because the flags of
that run are unknown. The error names the job and the command. If you change
the flags that `recorded_run_flags` derives, set `run_flags` to NULL on the
`finished` rows. Then run `db backfill-job-cells` again. Until the command
finishes, the [job-cell lookup](#44-the-job-cell-index) skips those runs. A
plan that you file during that time runs their cells again.

### 4.4. The job-cell index

The table `job_cells` holds the cell digest of each job that
ingestion minted. The cell digest is the content digest without the eligibility
clauses and `required_flags`, so it names what a job measures, whoever runs it.
Ingestion writes the row beside the job source. The write is best effort. A
lookup does not find a job that has no row; `db backfill-job-cells` writes the
missing row. A row is write-once, and nothing deletes one.

The column `scope` names who may reuse the run of the job. Ingestion writes it
from the organization that owns the campaign that minted the job, as
`org:<org_id>`. A row written before migration `0010`, or by
`db backfill-job-cells`, has no scope.

A lookup by cell digest and scope joins `job_cells` to `submission_outcomes`
and `job_sources`. It gives each `finished` run that has `run_flags` and the
scope of the lookup, in
descending `job_id` order. A minted id holds a UUIDv7, so this order follows
the mint time to the millisecond. The order of other ids is their text order.
It leaves out a job that a plan reran (`plan_job_spans.rerun_of`), and a row with
no scope. It gives at most the 32 newest runs of each cell. A cell gets a job
for each device that ran it, so this limit bounds the read. A cell whose only
answering run is older runs again.
Ingestion reads the lookup to satisfy a cell from an earlier run
([plan-ingestion.md §7](plan-ingestion.md#satisfying-a-cell-from-an-earlier-run)).
A job minted before migration `0007` has no row until `db backfill-job-cells`
writes it.

### 4.5. The descriptor catalog

The catalog is `descriptor_entries` and `descriptor_members` (migrations
`0013`, `0016` to `0018`, `0020` and `0046`), and the importer's runs are
`catalog_import_runs` (`0015` and `0019`). Names, scopes, tombstones and
precedence are [cli.md](cli.md#pipette-mgmt-catalog) and
[api/descriptor-catalog.md](api/descriptor-catalog.md). The store compares the digest of
each member with the digest of its typed runtime or model, so a change to the
serialized form of a runtime type or a model type needs a migration of
`descriptor_members`.

Migration `0050` adds `descriptor_family_logos`. Each row gives the logo of
one model family in one scope. The key is the scope and the lowercase family,
so two spellings of a family that differ only in case share one logo. The row
keeps the family as the operator wrote it. The check of `0050` admits only a
logo URI under `https://pipette.liquid.ai/logos/`. A rollback of `0050`
deletes every family logo.

Migration `0051` also admits a base64 data URI of a PNG, SVG or WebP image as
a logo URI, up to 65,536 characters. It adds `logo_sha256`, the hex SHA-256 of
the logo URI, as a stored generated column with an index. PostgreSQL
computes the digest for existing logos and updates it when a writer changes
the URI. A catalog read gives the digest, and a client fetches the logo with
it. A rollback of `0051` deletes every data URI logo
and every logo URI over 2,048 characters.

### 4.6. The run evidence index

`run_evidence` (migration `0021`) holds, per descriptor digest and client, the
last success and the last failure. The scorer keeps it current and
`db backfill-run-evidence` rebuilds it
([cli.md](cli.md#pipette-mgmt-db-backfill-run-evidence---dry-run)); why it never
selects an entry is [descriptor-catalog.md](descriptor-catalog.md).

### 4.7. The plan job spans

`plan_job_spans` (migration `0042`) is the only record of plan membership; its
rules are in the migration and `crates/pipette-store-sql/src/plan_job_spans.rs`.
pipette-duckdb reads the `plan_job_rows` view (`0043`) through its reader role,
and its published `internal.plan_jobs` keeps its name and columns
([the warehouse contract](warehouse.md#what-pipette-mgmt-reads-from-pipette-duckdb)). The
rollback rules for `0043` and `0042` are in
[cli.md](cli.md#pipette-mgmt-db-migrate---to-version---dry-run-and-db-check).

## 5. Backend configuration

Four config sections choose where data lives
([`crates/pipette-core/src/config.rs`](../crates/pipette-core/src/config.rs) is
the key reference, [`examples/config.toml`](../examples/config.toml) the
annotated example):

- `[database]` (required): PostgreSQL for every record and the job queue
  (§1.1). A config without it fails to load.
- `[storage]`: the object store for the public catalog, submissions, the
  warehouse, eval sample results, vault blobs (unless `[vault_storage]` names
  another), the dataset cache and the batch locks (§2).
- `[auth_storage]` (required): holds no record `serve` reads; `serve` probes it
  for conditional `PUT` (§6). The retiring record stores keep identities, keys
  and their claims there.
- `[eval_packages_storage]`: the scores service's `scores-packages/`, which
  mgmt only reads. If absent, mgmt reads them from `[storage]`.

`[todo_storage]` is a retired key. A config that has `[todo_storage]` fails to
load. Delete the section from every config.

```toml
# Local filesystem
[storage]
backend = "local_fs"
data_dir = "./data"

[auth_storage]
backend = "local_fs"
data_dir = "./data"

# S3 / S3-compatible: separate buckets per section.
[storage]
backend = "s3"
bucket = "my-data-bucket"

[auth_storage]
backend = "s3"
bucket = "my-auth-bucket"

# Records and the job queue on PostgreSQL; the PG* environment variables fill
# absent keys
[database]
```

S3 credentials are read from the environment (`AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY`, IAM roles), never from the config file.

## 6. Architectural decisions

### `[storage]` and `[auth_storage]` require conditional PUT

Four mechanisms rest on a create-if-absent write being *refused* when the object
exists:

* the storage mutate lock, `locks/mutate.lock` in `[storage]`,
* the exactly-once pre-auth key spend and the duplicate-job content key, on the
  retiring record stores (in `[database]` both are an insert that does nothing
  on conflict, §3), and
* the synthetic failure record, written to `submissions/incoming/{job_id}.json`
  in `[storage]` by `queue-maintenance`.

The synthetic failure carries the highest cost: it and a client's real
submission share one key, and an endpoint that ignores `If-None-Match` lets the
failure overwrite a measurement no later run can reconstruct. The others cost a
duplicate job, a doubly registered pre-auth key or a dropped row.

The lock and the content key also need a compare-and-swap (`If-Match` on the
version) to take over from a crashed holder or a gone job, so that of two
writers only the one whose version still matches wins.

Real S3 honors both headers. S3-compatible endpoints (MinIO, Ceph, R2, older
gateways) vary, and an ignored header answers `200`, which the caller reads as
winning the race: two commands interleave a read-modify-write over one Parquet
partition, or one pre-auth key registers two clients, and nothing reports it.

So a process that depends on these writes probes its backend at startup and
**refuses to start** unless they are honored. The probe writes a randomized key
under `probe/` twice with `If-None-Match: *` and requires the second write to be
refused; where the compare-and-swap is needed too, it rewrites the object with
different bytes and requires an `If-Match` against the superseded version to
fail `Precondition`. An endpoint that returns no ETag is fatal there. Any other
error propagates. The probe object is deleted on every path, so the credentials
need `s3:DeleteObject`.

On a **versioned** bucket each probe leaves two to four noncurrent objects under
`probe/`, and the locked batch commands probe on every invocation. Expire them
with a lifecycle rule on `<prefix>/probe/` covering noncurrent versions and
expired delete markers, or set `probe_backend_capabilities = false` once the
backend is known to conform (the skip is logged).

**Validate iff you depend on a write being exclusive.** The locked batch
commands (`process-submissions`, `score-eval`, `fix-*`, `requeue-eval`) probe
`[storage]` for both writes before taking the lock. `serve` and the `campaigns`
commands that file a plan probe `[storage]` for both, because ingestion claims
and takes over content keys. `serve` also probes `[auth_storage]` for
create-if-absent alone. The auth store's compare-and-swap is best-effort (it
persists a repaired client record and logs every outcome), so an endpoint that
ignores `If-Match` is accepted there, at the cost of a repair that can overwrite
a concurrent client-record change. Read-only commands and the `clients` admin
commands skip the probe. On `local_fs`, exclusive creation is a kernel guarantee
and the probe is a no-op.

This probe shows that the endpoint refuses a conflicting write at
startup, not that it does so correctly under concurrency.

### mark_processed is not atomic on S3

S3 has no rename, so `mark_processed` copies and then deletes. A crash between
the two leaves the submission in both `incoming/` and `processed/`, so it is
scored again on the next run and its rows are appended again; reads keep only
the latest scoring run
([warehouse.md §1](warehouse.md#1-warehouse-contract)), so the duplicate is
invisible to them.

### Credentials in environment, not config

S3 credentials come from environment variables or IAM roles, never the config
file: no secrets in version-controlled config, and every AWS credential source
(env vars, instance profiles, ECS task roles, SSO) works through the standard
`object_store` / AWS SDK chain.

### Record writes take no locks

A SQL statement gives each guarantee that an object-store write gave:

| Guarantee | Object store | SQL |
|---|---|---|
| exclusive create (a claim, a spend, a write-once source) | `PutMode::Create` | `INSERT … ON CONFLICT DO NOTHING`. Zero rows means "already there" |
| compare-and-swap (content keys, a self-healed client) | etag or version | `… WHERE revision = $read`. Zero rows means a lost swap |
| read-modify-write (permissions) | read, swap, retry | one transaction, the write conditioned on the read |
| idempotent delete | `DELETE` of a missing key | `DELETE`. Zero rows is fine |

Every write runs at `REPEATABLE READ`. A transaction that loses a race to one
that committed first fails with SQLSTATE `40001`, and `retry` runs it again from
its first statement, so it sees the winner's row: a racing claim reads as taken,
a lost swap as lost. Nothing outside the database happens inside a retried
transaction. The race test of each store requires the outcome the object store
gives. The job claim is the one exception, at `READ COMMITTED`
([queue.md](queue.md#claiming-a-job)).

A record write is one transaction (a client and its permission set go in one),
and no transaction spans the database and the bucket. Flows that span both keep
an order that converges: ingestion writes the source, the link and the
membership before the job reaches the queue
([plan-ingestion.md §8](plan-ingestion.md#8-ingestion-flow-atomic-ish)), and
`clients delete` deletes the identity before it purges the client's queue state.

### A drop that a rollback build needs ships a down script that restores it

A migration adds to the schema, so an older binary runs on a newer schema after
a rollback and `db check` passes it. When a migration drops what a supported
rollback build still uses, its down script restores it, and the rollback runs
that script first. For example, `0044` drops `plan_jobs`: the builds from
PIP-904 on do not use it. A build before that writes it, so a rollback to such a
build first runs the down script of `0044`
([cli.md](cli.md#pipette-mgmt-db-migrate---to-version---dry-run-and-db-check)),
which fills the table again from the spans. A build without migration `0043`
reads plan membership from `plan_jobs` and is no rollback target.

### pipette-duckdb reads the records from the database

pipette-duckdb joins the records to the results. It attaches the database
read-only, as a role that reads only the record tables, rather than mgmt
exporting a copy: no mirror goes stale, and memberships, ownerships and plan
membership join as columns without a JSON parse. The role is the one
pipette-duckdb reads the database with.

### Open

- **Whole-manifest writes.** `put_plan` takes the whole manifest, so each status
  refresh reads and compares the spans that cover the plan, and rewrites the
  body's `progress_snapshot`. A store method that writes only the status and the
  snapshot would remove that work.
- **`[auth_storage]` is required.** `serve` probes it for conditional PUT,
  although no record that `serve` reads lives there.
- **Listings sort on an expression** (`{id}.json`), so each page sorts the
  keyspace again. That is fine at thousands of rows; for more, a stored sort-key
  column under a unique constraint would remove the sort.
