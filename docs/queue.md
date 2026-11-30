# Job queue

This document specifies the job queue, where a plan's jobs wait to be run,
and the claim, heartbeat and failure protocol that hands them to devices.

The job queue is a set of PostgreSQL tables in `[database]`, next to the plans,
the job sources and the job-plan membership ([Tables](#tables)). It was on the
object store, where every claim and every `queue-maintenance` run listed whole
keyspaces, a filter by plan read every queued job, and a change to several keys
needed a hand-made crash-safe order. In the database each transition is one
statement or one transaction, and a job's delete takes its markers with it.

Related facts live elsewhere:

- the wire contract of each device route: [httpapi.md §2](httpapi.md#2-endpoints)
- how a device should drive it: [client-integration.md](client-integration.md)
- which client may run which job: [plan-ingestion.md §5](plan-ingestion.md#5-capability-matching)
- the tables: the migrations in
  [`crates/pipette-store-sql/migrations/`](../crates/pipette-store-sql/migrations/)
- the lease, deadline and loss settings: `Config` in
  [`crates/pipette-core/src/config.rs`](../crates/pipette-core/src/config.rs)
- the `queue-maintenance` and `plans` commands: [cli.md](cli.md)

## Processes

[architecture.md](architecture.md) lists the processes. Plan ingestion, the
campaign routes of `serve` or the `campaigns` commands, is the only writer that
promotes a new job into the queue
([plan-ingestion.md §8](plan-ingestion.md#8-ingestion-flow-atomic-ish)).

**Multiple `serve` replicas** need no coordination. Every queue transition is
a database write, submission keys are unique `job_id`s, and each ingest mints
its own `plan_id` and `job_id`s. `serve` replicas never write the eligible
index.

A job is a row of `queue_jobs`. A row with no lease holder is **available**,
and a row with a holder is **leased**. A claim and a reclaim run at
`READ COMMITTED` and lock the job row with `FOR UPDATE SKIP LOCKED`, so a claim
skips the rows that other claims hold ([One lease per client](#one-lease-per-client)
gives the reason). Every other store write runs at `REPEATABLE READ`
([storage.md §6](storage.md#record-writes-take-no-locks)).

## Tables

The definitions are the migrations in
[`crates/pipette-store-sql/migrations/`](../crates/pipette-store-sql/migrations/).
A body is `text`, not `jsonb`, so the store can report a corrupt body rather
than refuse to store it.

| Table | One row per |
|---|---|
| `queue_jobs` | queued job: its body, deadline, lease holder, lease start and expiry, session reservation flag, reindex flag and revision, and columns derived from the body (matcher clauses, model and runtime keys, family and sizes, and a session's `max_duration`) |
| `queue_tmp` | body staged before its promote |
| `queue_eligibility` | worker and job it may claim |
| `queue_denials` | job and client that reported a retriable failure of it |
| `queue_lost_leases` | lease that ended without a result |
| `queue_client_last_grant` | client: the model and runtime keys of its last grant |
| `queue_reindex_requests` | pending reindex request of a client |
| `queue_workers` | worker that the last `queue-maintenance` run indexed |
| `client_liveness` | client: the time of its last signed request |
| `plan_index_gc_candidates` | plan-index key a run found orphaned; a run that finds it again deletes it |

The delete of a `queue_jobs` row cascades to its eligibility, denial and
lost-lease rows, and the delete of a client to its liveness and last-grant
rows. No foreign key goes from `job_plans` to `queue_jobs`: a membership marker
outlives the job row, and `queue-maintenance` collects it later.

The store binds every lease expiry and deadline cut to the whole second, so a
claim and a later recycle that pass the same raw time name the same row. Reads
and deletes of available jobs match only rows with no lease holder, so a job
out on lease never reads as queued and retiring a job never deletes a lease.

## Jobs

A job is a JSON body: a server-owned envelope (identity, eligibility, expiry)
around the `spec` that the device runs. [plan-ingestion.md §1](plan-ingestion.md#1-division-of-responsibility)
lists what the server reads of each field, and
[httpapi.md §2.9.2](httpapi.md#292-response-200-ok) what a device receives.

- The job id is server-minted at ingestion. The one requirement is the job-id
  charset (`JobId::try_new`), which excludes `.` and `/`. `job-{UUIDv7}` is the convention: listings and logs
  then read in arrival order.
- The lease length is server configuration, not part of a job. The claim
  response reports it as `time_window`.
- At least one of `clients` or `requires` must be non-empty. `any_of` alone
  only narrows, so it makes no job claimable.

**The job row carries the deadline the server acts on.** `expires_at` is a
timestamp, or `never`. The row keeps it while the job is out, the expiry pass retires the job by it, and the
claim response reports it. The body's copy drives nothing and keeps the value
ingestion stamped on both.

**A promoted body is immutable.** A writer stages a complete body in
`queue_tmp`, and the promote moves it into `queue_jobs` in one write. The claim
path never promotes a job and never deletes one: it only sets the lease of an
available row. `queue-maintenance` is the only writer that changes a job's
`expires_at` after the promote, and only while the job has no lease: each run
keeps a waiting job at the earliest horizon of the plans that hold it, and
re-dates a lapsed one ([Expiration](#expiration)).

### The eligible index

`queue-maintenance` materializes the matching rules
([plan-ingestion.md §5](plan-ingestion.md#5-capability-matching)) as
eligibility rows in `queue_eligibility`, one per client and job. Only
`queue-maintenance` writes eligibility rows. `claim` and `reclaim` trust each
row without another match check. A read takes the deadline from the job.

- The index covers the **workers** only: approved clients that hold
  `perform_work`, the two checks `claim` makes.
- Each job carries a reindex flag, `queue_jobs.needs_reindex`. These events set
  the flag:
  - the job enters the queue
  - a recycle returns the job to the queue
  - a re-date changes the job's deadline
  - the store records a client denial
  - a client reindex runs while the job is out on lease
- Each run reads the bodies of the flagged available jobs only. It matches each
  job against every worker, replaces the job's eligibility rows, and clears the flag, in
  one transaction per job. If a claim or re-date occurs between the read and the
  write, the job keeps its flag for the next run.
- The first run indexes a promoted job after at least one of its plans leaves
  `creating`. Until then, the job keeps its flag. The next run indexes a job
  with no plan marker.
- The run compares the workers with the set that the last run indexed
  (`queue_workers`). It deletes the eligibility rows of a worker that left, and matches a
  worker that joined against every available job. So a change in the workers
  (an approval, a grant, a revocation) reaches the index within one cron
  interval, whichever code path made it.
- A job out on lease keeps its flag until it returns to the queue. The run
  defers the match check until the job returns. Most leased jobs finish, so
  their eligibility rows need no update.
- The run deletes a job's eligibility rows when the job permanently leaves the
  queue.

The cost is up to one cron interval between a change and the index. Jobs run for
many minutes, so that latency is acceptable.

A run reads each flagged available body once. Retirement, escalation for a
closed roster, and the index pass share that body. Failed retirement or
escalation keeps the flag for a retry. A denial write sets the flag and
advances the job revision. A denial that arrives during the index pass retains
its retry.

Retirement does not check an indexed job again. A build that makes the
retirement rules stricter must ship a migration that flags every available
job. `flag-reindex` flags clients, not jobs, so it does not cause this check.

Plan starvation follows the eligible index. An available job is starved if
no eligible row belongs to a client without a denial for that job. The run
reads only starved bodies to group their requirements before it chooses the
plan status. If a job leaves availability before that read, the run excludes
it from starvation. The run treats that job as matched for the plan status.

The run uses the cached body and the worker snapshot for a job that the index
withholds or that changes during the index pass. The run excludes denied
clients. After a client changes, the starvation check can follow the index
and not the client snapshot for one run.

A client rebuild reads each distinct set of stored matcher clauses. It
matches each set once and inserts eligibility rows for those jobs in a batch.
It reads no job bodies. The run still lists every available job.

The matching stays in Rust (`job_matches_client`); SQL only stores its result.
The stored clauses are the generated column `queue_jobs.match_clauses`: the six
top-level matcher fields (`requires`, `any_of`, `excludes`, `exclude_clients`,
`not_all_of`, `clients`), with absent keys and JSON nulls kept. It is SQL NULL
when the body is not valid JSON or a matcher value does not fit in `jsonb`
(other fields may hold escapes such as `\u0000` that `jsonb` refuses). A client
rebuild then leaves the job out, and the job keeps its reindex flag. A
migration that adds or changes a generated column rewrites `queue_jobs` under
a lock, so time it on a copy with production's row count and body sizes before
it ships.

### The reindex gate

A device-profile or capability change (`PATCH /clients/me`, or registration)
voids the client's standing in the queue until `queue-maintenance` re-evaluates
it.

- The change **relinquishes every lease the client holds**, before the new
  profile is persisted. A lease was granted against the old profile, and a
  client must not continue a job it may no longer match. A benchmark can return
  to the queue with no denial. A delivered session ends immediately, and
  maintenance records `lease_lost`. A lease whose job already has a submission record is deleted
  instead, so a finished job never becomes claimable again.
- While the gate is up, every plan operation is refused **without changing a
  lease**: `claim` answers `204`; `heartbeat`, `reclaim` (both paths) and
  plan-attached submissions answer `404`. The client learns of the gate from
  `reindex_pending` ([httpapi.md §2.4](httpapi.md#24-patch-clientsme)).
- Each request writes its own `queue_reindex_requests` row, and `PATCH` writes
  two: one before it relinquishes the leases, one after the new
  record is durable. A rebuild reads the record fresh and deletes exactly the
  rows it captured before it started. So a rebuild never consumes a request
  newer than the record it evaluated, and back-to-back changes need no
  serialization.

A client can hand back a benchmark job by reporting a retriable failure,
which writes a denial. A session failure is final. A refused
heartbeat is a protocol violation: the client ran work while its own profile
update relinquished it. The gate costs at most one cron interval.

## Claiming a job

`POST /plans/claim` ([httpapi.md §2.9](httpapi.md#29-post-plansclaim)) checks
two things before it selects a job.

1. **Lapsed leases.** The claim settles each lapsed lease of the client as
   `queue-maintenance` does ([Heartbeat timeout](#heartbeat-timeout-dead-device)).
   The server deletes a lease if its job has a record. Any other lease counts as lost,
   and its job goes back to the queue, or retires once its losses reach the
   limit. A heartbeat on a settled lease finds no lease,
   so it cannot give the client a second live lease.
2. **An existing lease.** The server can return the live lease with
   `time_window` set to its remaining life. This recovers a lost benchmark
   claim response when the job's loss limit allows it. The expiry stays the same,
   so repeated claims cannot extend the lease. For a session, the first
   re-poll consumes the one allowed loss and returns `204`.
   The server checks vault access before it counts a hand-back as lost. A vault
   refusal releases the lease. Each permitted hand-back
   counts the lease as lost, once per lease, and a job out of
   losses is withheld with `204` ([Heartbeat timeout](#heartbeat-timeout-dead-device)).

A device that crashes or disconnects on every run needs no operator action.
Each idempotent hand-back counts one lost lease against the job. The server
withholds the job, then retires it at its loss limit
([Heartbeat timeout](#heartbeat-timeout-dead-device)).
The claim cannot grant a second live lease: one transaction handles the claims
of a device one at a time.

Otherwise the server selects among the client's eligibility rows. It skips a
leased job, a job the client denied (a `queue_denials` row), and a job past its
`expires_at`, even one `queue-maintenance` has not swept yet. It also skips a
session job if the client lacks `host_sessions` or `perform_work`. The
server checks both permissions together in the grant transaction.
The client keeps an existing session lease if an operator revokes
`host_sessions`. Queue maintenance withholds eligibility rows for jobs held only
by creating or missing plans ([Committed filings](#committed-filings)). A grant, or a lease
already held, whose job names a vault resource the client may not fetch is
released and denied to the client. A failed grant check releases the job
without a denial. Heartbeat and reclaim refuse an out-of-reach job with
`403` and release its lease
([Vault](api/vault.md#who-may-do-what)).

A session reservation becomes deliverable after the claim checks pass.
Releasing a reservation puts the job back in the queue. Releasing a delivered
session, including on device deletion or loss of vault access, expires its
lease immediately for retirement.

**Selection order.** A session job goes first, ahead of every benchmark job,
whatever its deadline. A session job is a job whose `spec.benchmark` is
`session` and whose `spec.max_duration` is a positive integer number of seconds.
The device finishes its current benchmark. It can claim the session after that. Among the session jobs, and among the other
jobs, the order continues by deadline. Soonest-expiring first, `never` last, by the deadline of
each job. A job several plans hold goes by the most urgent of them: its
deadline is the earliest of their horizons ([Expiration](#expiration)). One
ingest stamps many jobs with the same deadline. Within a tier, a family's
smaller runs go first (**Smaller runs first**, below). Next, a job goes sooner
the fewer other clients lease a job of its model. The count covers only the live leases of jobs the claiming
client is eligible for, so a device that runs the same model for another
device type does not count. A client rebuild writes no rows for leased jobs, so
after one the count misses the jobs other devices already run until they finish
or return to the queue. A job with no model counts zero. Among jobs whose
models tie, the order is:

1. A job whose model and runtime the client holds.
2. A job whose model the client holds, but not its runtime.
3. A job whose runtime the client holds, but not its model.
4. Any other job.

So devices that hold one model spread across the models of their campaign. On
a tie a device keeps the model it holds instead of downloading another. It
moves when its model has no claimable job, or when more devices run its model
than another one. The count starts from the leased rows and probes the
client's eligibility for each. On 2026-11-11, over 15,000 queued jobs all
eligible for one client and 10 other devices leasing, it moved the pick from
97-100 ms to 104-108 ms; for a client eligible for 1,875 of them, about one
phone campaign, from 14.4-15.5 ms to 15.0-16.3 ms. Random order within each group reduces simultaneous attempts
by idle clients to claim the same `job_id`. The client holds what its claim
body advertises. Without that body, it holds the model and runtime of its last
granted job (`queue_client_last_grant`), unless it reported a failure of that
job, or lost its lease and did not reclaim the job: after either, it may no
longer have the job's files. A claim grant and a reclaim both write the row.
Only the last grant is kept, because the server cannot know what the client
deleted before it.

A job's model key and runtime key are generated columns of `queue_jobs`: the
md5 of the `jsonb` text of `spec.model` and of `spec.runtime`. `jsonb` sorts
object keys, so whitespace and key order do not change a key. An advertised
descriptor gets its key from the same SQL function, so the two match exactly.
A body that `jsonb` cannot represent gets no keys, and its job stays claimable
with no preference; an advertised descriptor with no key matches no job.

**Smaller runs first.** Within one deadline and before
the download preference, a job goes sooner the fewer smaller runs of its family
are still in the queue, available or leased. So a device takes a family's
smallest runs first, and takes a larger one only when it has nothing ranked
sooner; no device waits for the order. A family is the jobs of one campaign
that differ only in their sizes, the benchmark parameters that scale a run's
work: they share the model and runtime, their flags (the attempt limit
included), the benchmark type and every other parameter. Their eligibility
clauses may differ. A run is smaller than another when none of its sizes is
larger and one is smaller, so two runs where neither is smaller rank alike. The
sizes of each type:

| Benchmark type | Sizes |
|---|---|
| `prefill_throughput` | prompt tokens, batch size |
| `decode_throughput`, `end_to_end_latency` | prompt tokens, decode tokens, batch size |
| `max_memory_usage` | prompt tokens |
| `vl_throughput`, `vl_max_memory` | image width and height, images, text tokens, decode tokens (absent: 1) |
| `asr_throughput`, `asr_max_memory` | audio milliseconds, text tokens, decode tokens; the sample rate and channels must match |
| `decision_latency`, `decision_max_memory` | image width and height (absent: 0), images, text tokens, questions, batch size |
| `eval`, `vlm_eval`, `asr_eval`, `vl_spec_decode` | none: in no family |

Ingestion stores the family and the sizes with each job whose type has sizes.
The family key is the cell digest of the job with its sizes left out of the
benchmark's parameters and its campaign id added. Every other job and every
job queued before migration 0035 is in no family and ranks first. The claim
counts, for each candidate, the rows of its family whose sizes are all no
larger and not all equal. The comparison is one SQL expression over six
positions, which the planner inlines, so a type has at most six sizes. It
orders and never filters, so the backlog counts do not change. On 2026-11-10,
over 15,000 queued jobs in families of 15, all eligible for one client, it
moved the pick from 20 ms to 78 ms; for a client eligible for 1,875 of them,
from 4 ms to 11 ms. Known limits:

- A job that another campaign joins keeps the family of the campaign that
  queued it, so it ranks only that campaign's larger runs.
- The row of a filing that never leaves `creating` ranks its family's larger
  runs later though no device can claim it, until the teardown of stranded
  filings removes it (`plan_creating_max_age_secs`).

### One lease per client

A client holds at most one live lease. Each claim is one transaction:

```mermaid
flowchart TD
    A[claim] --> L[lock the client]
    L --> S{each lapsed lease of the client}
    S -->|record repair pending, or losses at the limit| X[commit, settle it outside, claim again]
    S -->|its job has a record| D[delete the job row]
    S -->|otherwise| R[record a lost lease, return the job to the queue]
    D --> H{a live lease left?}
    R --> H
    H -->|yes, vault not checked yet| V[commit, check vault access outside, claim again]
    H -->|yes, checked| C[record a lost lease]
    C -->|losses reach the limit| W[204, the lease lapses]
    C -->|below the limit| B[hand the same job back]
    H -->|no| P[pick one eligible job, skip rows other claims lock]
    P -->|none| E[204]
    P -->|one| G[lease it, record the last grant]
```

The lock is `pg_advisory_xact_lock` on the client id, so two concurrent claims
of one client run one after the other, and the second gets the job the first
leased. A reclaim takes the same lock and leases no job while the client holds
a live lease on another. The deadline comes from the job row. After the
commit, a grant made while a reindex of the client became pending is reverted
and the answer is `204` ([The reindex gate](#the-reindex-gate)); a job whose
vault resource the client may not fetch goes back and the claim picks again.

The claim sets the row's lease holder to the client, its `lease_expiry` to
now plus the lease length, and its `leased_at` to now. The row lock serializes
competing claims for the same job. When no candidate remains, the answer is
`204`. The idle cadence after a `204` is the client's ([client-integration.md §5](client-integration.md#idle-polling-cadence)).

Why the claim runs at `READ COMMITTED` without a retry: idle devices poll one
deadline tier of jobs, so their claims race for the same rows. At
`REPEATABLE READ` a claim that reads a row changed after its snapshot fails
with a serialization error even with `SKIP LOCKED`. N devices on M jobs
conflict about N²/M times, and the store's 8 retries run out. Why no unique
index on the lease holder: a client may claim a new job while its lapsed lease
waits for a recycle, and an index cannot test `lease_expiry > now()`. The
per-client lock replaced client suspension, which detected a client that held
two live leases; the lock makes that impossible.

### Committed filings

Ingestion promotes a job into the queue before its plan leaves `creating`.
`queue-maintenance` reads the plan manifests and job memberships before it
builds the eligible index. The run excludes a job if all its memberships name
plans with missing manifests or `creating` status. The job keeps its reindex
flag. The first run after a plan
leaves `creating` evaluates the job. The run immediately indexes a job that an
active plan also holds. The next run indexes a job without membership markers.

The run also removes any eligibility rows it finds for a withheld job. A lease
already held by a device remains valid until the usual lease or teardown path
handles it.

### Teardown and a late joiner

A plan's teardown of a job is one transaction: it deletes the plan's
`job_plans` marker, counts the markers left, and deletes the job row when none
remain. A plan that joins the job inserts its marker and, in the same
transaction, writes the job row (it bumps the revision). Both run at
`REPEATABLE READ`, so a join the teardown did not see conflicts with its
delete and one of the two retries. Without that write both would commit, and
the joiner would hold a marker on a deleted job. A join that finds no job row
reports the job gone.

### Lease naming

A lease is named by four values: the job, the job's `expires_at`, the client
and the `lease_expiry`. `lease_expiry` is when this client's hold lapses.
`expires_at` is the job's own deadline. A recycle and a lease delete change
the row only if all four values still match, so a writer that holds a stale
lease changes nothing. A heartbeat changes the row only if the client still
holds the job. For a session, the lease must also be live.

### Heartbeat, recycle and reclaim

The client heartbeats at half the `time_window`. Each heartbeat sets
`lease_expiry` to the current time plus the lease length. It keeps
`leased_at`, the start of the lease. A lease's total
life has no cap, by design: a running benchmark may finish. Against a device
that renews a job without reporting, an operator revokes its `perform_work` or
unapproves it; either refuses its heartbeats, so the lease lapses.

A session job has a hard limit. The server returns `409` for a heartbeat if
the time since `leased_at` exceeds `spec.max_duration`. A device
treats `409` as the end of its lease. The lease then lapses, and the job
retires at its first lost lease. A submission after the hard limit is accepted
before the ordinary lease expires, so the device can report the end of the
session. At expiry, heartbeat, reclaim, and submission fail even if maintenance
has yet to remove the lease. A lease
that an older build granted has no `leased_at`, and the server applies no hard
limit to it.

`queue-maintenance` clears a lapsed benchmark lease and keeps the job's
`expires_at`, so the job can become claimable again. It retires a session
at its first lost lease.

`reclaim` can renew a benchmark lease the caller still holds, even after
expiry if maintenance has yet to clear it. It can also re-acquire an available
benchmark job with the claim's eligibility and denial checks. For a session,
reclaim only renews a live lease within its hard limit.
[httpapi.md §2.10](httpapi.md#210-put-plansjob_idheartbeat) and
[§2.11](httpapi.md#211-post-plansjob_idreclaim) give what each answer means.

### Device liveness

What a reader gets as `last_seen_at` is
[Devices: What a device row carries](api/devices.md#what-a-device-row-carries).
The `client_liveness` stamp takes the database clock, so all replicas agree; a
failed stamp is logged and never fails the request; a client's delete cascades
to its row, and a stamp that arrives after it writes nothing.

### Device backlog

The backlog the same section describes is counted from the eligible index, one
query per request and one for a whole device listing.

### Staged body cleanup

If ingestion stops between `write_tmp` and `promote_avail`, a staged body remains
in `queue_tmp`. `queue-maintenance` deletes it; see
[operations.md §3.1](operations.md#31-job-queue-maintenance).

## Results

The client reports the outcome through `POST /benchmarks`
([httpapi.md §2.7](httpapi.md#27-post-benchmarks)), echoing the `job_id`.

**A plan-attached submission is bound to the lease.** The storage key
`submissions/incoming/{job_id}.json` is not partitioned by client, so the server
accepts a result only from the client that holds the job's lease. A client whose
lease lapsed and was reassigned is refused, so its late result never overwrites
the new owner's; it must `reclaim` first. Under its own lease a client's
resubmission supersedes its earlier body. Only the server's synthetic failures
write the key exclusively, so they never replace a body the client wrote. An
ad-hoc submission (no `job_id`) gets a fresh server-minted id and no binding.

**A terminal submission** (a success, or a non-retriable failure) deletes the
job's row, so it is never handed out again. The delete of the job's row also
deletes its eligibility, denial and lost-lease rows. The database writes no such row for a job that it
does not hold.

A **retriable** benchmark failure keeps the job queued for other clients
([Consequences of Failure](#consequences-of-failure)). The server records
every session failure as final, even when the client sends `retriable: true`.

A device that freezes or crashes stops heartbeating, and its lease lapses one
`time_window` after the last heartbeat.

### Consequences of Failure

#### Client-reported failure

A failure submission carries `retriable`
([httpapi.md §2.7.2](httpapi.md#272-failure-variant)).

*Non-retriable.* The job cannot succeed anywhere. The submission is the job's
terminal result, and the job is torn down as above. An `attempt_timeout` or
`out_of_memory` also ends each larger run of the job's family
([Claiming a job](#claiming-a-job)), no smaller in any size and larger in one,
that is queued and not leased, since it would fail the same way. Before the
teardown, the same request writes a
synthetic `"system"` failure for each: `failure_source` `smaller_run_failed`,
the reported `failure_code`, and the reason `not run: <benchmark> of this model
failed with <code> in <job id>`. Then it deletes the job. A leased one runs on.
A device can lease one of them between the read and its delete; the delete
then misses it, the job runs, and that result becomes the job's latest run
over the written failure.
A failure in this step is logged at `WARN` with the job id, leaves the rest
queued, and does not fail the submission.

*Retriable.* Something is wrong with this device, not the job. The server
writes a `queue_denials` row that records the
`failure_reason` (its last 4 KiB), the `client_version` and `runtime_version`
(256 bytes each), and the time. It logs a `WARN` with the full reason, removes
the client's lease, and **keeps the job available** for other clients.

`queue-maintenance` then asks whether any eligible client remains:

- **A `clients`-only job** (no `requires`) has an enumerable roster: `clients`
  minus `exclude_clients`. When every client in it has denied the job,
  `queue-maintenance` retires the job with a synthetic `"system"` failure, a
  `failure_source` of `all_clients_denied`, and a summary of the denials as its
  reason. Until that run the job is unclaimable but harmless. A flag exclusion
  (`excludes`, `not_all_of`) does not close the roster, because the client can
  change its profile back.
- **A job with `requires`** stays open: a matching client can register at any
  time. Its deadline bounds it.

A job that no *possible* client can match is retired the same way, with
`failure_source` `unmatchable`
([plan-ingestion.md §5](plan-ingestion.md#bodies-that-can-never-match)).
[plan-ingestion.md §9](plan-ingestion.md#synthetic-failure-records) describes
every synthetic record.

#### The all-denied failure reason

The reason groups the roster by the reason each client gave, largest group
first, with a count and up to three client ids per group. Reasons that differ
only in timestamps, hex addresses or long numbers are one group. A denial with
no reason reads `no reason recorded`, and an unreadable one `reason unreadable`.

```text
All eligible clients reported failure (10 clients, 2 distinct reasons):
- 8 clients (ev1_a, ev1_b, ev1_c, +5 more): llama-server failed to load model: out of memory
- 2 clients (ev1_x, ev1_y): llama-server crashed mid-completion: exit signal: 11 (SIGSEGV)
```

The per-denial `WARN` keeps each reason in full.

#### Heartbeat timeout (dead device)

A lapsed lease returns the job to the queue, and the client stays eligible. One
timeout means "device unavailable", not "job failed": the device may have run
the benchmark the whole time. To submit, it must `reclaim` first; when the job
was completed or re-claimed meanwhile, the reclaim fails and the result is
dropped.

Each **lost lease** still counts against the job. `queue-maintenance` writes a
`queue_lost_leases` row for the job, client and `lease_expiry`, and when a
job's rows reach `plan_lost_lease_limit` (default 3) it retires the job instead of
recycling it, with a synthetic failure of `failure_source` `lease_lost` that
names the clients. This bounds a job that crashes or disconnects every device
that runs it. The count belongs to the job, so it bars no client. The bound
holds whether the job's eligibility comes from `clients` or `requires`, so a job
only one device can run survives `plan_lost_lease_limit - 1` flakes on that
device. A `serve`
outage longer than a lease adds one loss to every leased job. A limit of `0`
turns the count off.

A session job retires at its first lost lease, whatever
`plan_lost_lease_limit` is, `0` included. The claim and `queue-maintenance`
both apply this limit. When they settle a lost session lease, the session ends.

A claim retry counts one loss per live lease. If that loss reaches the job's
limit, the server returns `204` and lets the lease lapse. For a session job,
the first retry reaches the limit.

A device away for longer than `time_window` (a slow reboot, maintenance, a long
outage) finds its lease already recycled, or the next claim recycles it. The queue treats the device as available again.

#### Expiration

A waiting job's `expires_at` is the earliest horizon, `never` last, among the
plans that hold it whose horizon has not passed. Each `queue-maintenance` run
moves an available job's row to it, earlier or later, and a leased job's once
it is back in the queue; a job with no such plan keeps its row. An available
job whose `expires_at` has lapsed is settled against the plans that hold it
([plan-ingestion.md §7](plan-ingestion.md#the-duplicate-job-merge)).

- **A member plan still holds a later horizon:** the job is **re-dated** onto
  the earliest such horizon, and stays claimable. The plans
  whose horizons passed count the job `failed`.
- **No member horizon remains**, or the job has no member at all: the job is
  abandoned. `queue-maintenance` writes a synthetic `"system"` failure with
  `failure_source` `expired` and deletes the job's row, which takes its
  eligibility, denial and lost-lease rows with it. A job that already has a
  submission record is not expired; the leftover row is deleted and the record
  kept.

A `never` job never expires. Stop it with `plans cancel`
([plan-ingestion.md §9](plan-ingestion.md#cancellation-and-teardown)). Delete
its job row by hand only when no plan holds it any more
([plan-ingestion.md §7](plan-ingestion.md#the-duplicate-job-merge)).

**The deadline bounds assignment, not running.** `claim` and `reclaim` treat a
lapsed job as gone (`204` and `404`). `heartbeat`, and a `reclaim` that finds
the caller still holding the lease, never fail on it, so a running benchmark
finishes. A leased job that crosses its deadline is expired only after its lease
lapses and it returns to the queue.

## Open

- Ingestion could insert a job's eligibility rows in the transaction that
  queues it, which would remove the wait of one `queue-maintenance` interval
  before a new job is claimable. It would need the fleet snapshot that
  ingestion already reads for the plan status.
- The test kit could start an embedded PostgreSQL when `TEST_DATABASE_URL` is
  unset. The queue tests run on PostgreSQL only, so without the variable they
  skip.
