# Client Integration Guide

This guide is for authors of **client software** that runs benchmarking jobs
handed out by the job queue. It describes the client's obligations, its lifecycle,
and how it should behave at each protocol edge. The parts a correct client must
get right that the endpoint reference alone does not spell out.

It assumes a client that already knows how to run a benchmark and submit a result
(the ad-hoc path). What is new here is the **claim loop**: the client *claims*
jobs and runs them, instead of being driven manually.

The authoritative wire contract lives in [httpapi.md](httpapi.md) (endpoints and
error tables), [authentication.md](authentication.md) (identity and signing),
[queue.md](queue.md) (the job lifecycle), and
[plan-ingestion.md §5](plan-ingestion.md#5-capability-matching) (which client
matches which job). This guide does not restate those; it says how a client
should *use* them.

A Rust client parses the server's answers on this protocol as the types
`pipette_plan_types` exports, the same ones the server serializes: the
registration receipt, the device's own record, the claimed job, the submission
receipts, the job read and the error envelope.

## 1. Prerequisites

Before a client can claim work it must satisfy three things.

- **Identity.** The client holds an Ed25519 keypair and a `client_id`, obtained
  once via `POST /clients/register` (see [authentication.md §3](authentication.md#3-registration)).
  The private key is the only secret and never leaves the client. Losing it means
  a new identity. There is no recovery. Registration is idempotent on the public
  key, so a client that registered but failed to persist its `client_id` can
  re-register with the same key to recover it.
- **A synchronized clock.** Every authenticated request is signed over an
  `X-Timestamp`, and the server rejects any timestamp outside a **5-minute
  window** from its own clock ([authentication.md §2](authentication.md#2-request-authentication)).
  A client whose clock has drifted beyond that window fails *every* authenticated
  request with `401`: the symptom is total, not intermittent. Clients must keep
  their clock synchronized (e.g. via NTP).
- **A fresh nonce per request.** Every authenticated request carries an
  `X-Nonce` covered by the signature, and the server accepts each signature
  once ([authentication.md §2.2](authentication.md#22-replay-protection)).
  Generate a new one for every request, including retries. Resending stored
  headers after a timeout is rejected as a replay with `401`; a retry must be
  re-signed.
- **Approval, then permissions.** New clients start in the `pending` state and
  are approved out-of-band by an operator. A pending client cannot **claim**
  (`POST /plans/claim` returns `403` until approval), so it never enters the
  claim loop. Approval is not the whole gate: an approved client must also
  hold the permission the route requires: `perform_work` to claim, heartbeat,
  reclaim, or report a claimed job, and `submit_results` to submit an ad-hoc
  result. Registration seeds `submit_results` alone, so a lab device is granted
  `perform_work` by the same operator action that approves it
  ([authentication.md §5](authentication.md#5-permissions)). A refusal names
  what is missing (`client lacks the perform_work permission`), and the client
  reads its own set from `permissions` on `GET /clients/me`. Until that grant
  lands the device counts as no one's worker: a plan whose jobs only it matches
  reads `pending_clients`, so the gap is visible to the operator before the
  device ever polls. (Its *ad-hoc* submissions are a separate matter: rejected with `403`
  by default, or, when the server sets `[unverified_submissions] enabled =
  true`, accepted and held unscored until an operator promotes them, see
  [httpapi.md §2.7.4](httpapi.md#274-unverified-held-submissions). This never
  applies to plan-attached submissions, which require a claim the pending
  client cannot obtain.) Approval is manual and may take arbitrarily long, so
  the client is best off stopping and waiting for a restart rather than polling
  for it (see §2).

## 2. Startup

At startup a client makes sure the server holds its current device profile and
capability set and then enters the claim loop.

```mermaid
stateDiagram-v2
    [*] --> Register: no stored identity
    [*] --> PatchProfile: identity present
    Register --> ClaimLoop: registered with complete profile
    Register --> PatchProfile: profile incomplete
    PatchProfile --> WaitReindex: reindex_pending == true
    PatchProfile --> ClaimLoop: reindex_pending == false
    WaitReindex --> WaitReindex: GET /clients/me (gate still up)
    WaitReindex --> ClaimLoop: gate lifted
    ClaimLoop --> Running: claim -> 200 (job leased)
    ClaimLoop --> ClaimLoop: claim -> 204 (idle wait)
    ClaimLoop --> Stopped: claim -> 403 (not approved, or no perform_work)
    Running --> ClaimLoop: result submitted / aborted
    Stopped --> [*]: log, then await the operator's approval or grant and restart
```

**Refresh the device profile and capabilities at startup, with one exception.**
Both drive job matching
([plan-ingestion.md §5](plan-ingestion.md#5-capability-matching)), so a
returning client (one with a stored identity, whose hardware or installed
runtimes may have changed since it last ran) should `PATCH /clients/me` at
startup. A client registering for the first time that supplied a complete
profile and capability set in the registration call may proceed straight to the
claim loop; the patch would be a redundant no-op. When in doubt, patch
unconditionally: the server voids the client's queue standing only when the
matching input actually *changed*
([queue.md](queue.md#the-reindex-gate)).

- `reindex_pending: false` (the common case, the same description resubmitted):
  proceed straight to the claim loop.
- `reindex_pending: true` (an OS upgrade, a GPU swapped, a runtime installed or
  removed): any lease the client held is gone. **Discard any local in-flight
  work**, and poll `GET /clients/me` until `reindex_pending` reads `false`
  before claiming. This costs at most one cron interval. See
  [httpapi.md §2.4](httpapi.md#24-patch-clientsme).

Note `capabilities` is set-granular on PATCH. Report the **full** current set;
a present value replaces the stored set wholesale (see
[httpapi.md §2.4.1](httpapi.md#241-request-body)). Section 3 covers how to
choose that set and how it carries across registration and PATCH.

**Prefer to stop rather than poll for approval.** If `claim` returns `403`, the
client is either not approved or not granted `perform_work`: the `error`
message says which. Nothing in the protocol forbids retrying (a client may keep
calling `claim`, and it will simply keep returning `403`), but both states are
manual operator actions that can take arbitrarily long, so polling spins
indefinitely against something only a human can change. The recommended
behavior is to log the server's message alongside the command that fixes it
(`pipette-mgmt clients approve <client_id>`, or
`pipette-mgmt clients permission add <client_id> perform_work`) and exit, to be
restarted afterwards. Busy-polling is legal but wasteful.

## 3. Choosing a capability set

Section 2 says *when* to report capabilities. This section says *what* to put in
them. The stakes are asymmetric: an over- or under-reported capability set is
never a protocol error. It is accepted, stored, and then quietly changes which
jobs the client is offered, so the failure mode is not a `400`, it is a client
that polls forever, or one that keeps claiming work it cannot run.

A device fact goes in its `device_*` field, never in `capabilities`
([plan-ingestion.md §5](plan-ingestion.md#reserved-capability-namespaces)).
That keeps one spelling per device property, so a job's `os:ios` never misses
a client that reported its OS somewhere else. `capabilities` is for what the
client *has installed or can do*.

### What earns a flag

The useful test is not "is this true of my client?" but:

> **Would a plan author write this flag in a job's `requires`?**

Capability flags are a *matching vocabulary shared with the people who author
plans*, not telemetry and not an inventory. That framing resolves both
directions of error:

- **Under-reporting is silent.** A flag a job requires and the client does not
  report makes the client ineligible, and the only symptom is `204`, which is
  deliberately indistinguishable from "no work right now" (§5). Nothing tells
  the client it disqualified itself.
- **Over-reporting is a broken promise.** Every flag is client-attested;
  approval gates *who* is trusted, not *what* they claim, and the server
  verifies nothing. A client that reports `runtime:mlx` without MLX installed
  will be handed MLX jobs and will fail them, consuming a claim and a denial
  per attempt. Report what the client can execute *now*. Discovered at startup
  from the actual installation, not a hardcoded list of what the build was
  meant to ship with.
- **A flag no job names is usually dead weight.** Harmless, but it does
  nothing; a capability only has effect if some plan selects on it. The
  exception is a flag a client cannot add later. A build already in the field
  never reports a new flag. The builds a client can run
  (`client_version:<version>`) and schema revisions (`job_schema:<n>`)
  therefore ship before any plan requires them. For those flags, the client
  must report early.

### Established flag conventions

| Flag | Meaning | Report when |
|---|---|---|
| `runtime:<name>` | the client can run this inference runtime | the runtime is installed and usable |
| `runtime:<name>:<build>` | the client is pinned to one specific build | the client cannot run any other build of that runtime |
| `runtime:<name>:<component>=<version>` | the version of one component of a composite runtime | the runtime is assembled from several independently versioned sources (see below) |
| `job_schema:<n>` | the client understands revision *n* of the job body | for **every** revision it can parse. This is how incompatible job-format changes are rolled out ([plan-ingestion.md](plan-ingestion.md#schema-revisions-ride-on-capability-flags)) |
| `client_version:<version>` | a client build this client can run. The harness, not the inference runtime it drives. A plan's `client_versions` pins jobs to some of them | for **every** build the client can run that names a published release: the running build, and each one it can install and launch. A build that names none reports nothing in this namespace |

Anything else is a legal free-form flag, but coordinate it with the plan authors
before reporting it. A flag has no effect until some plan's `requires` names it,
and the two sides must agree on the exact string, so inventing vocabulary
unilaterally accomplishes nothing.

No flag implies another, so report every level of `runtime:` you support
([plan-ingestion.md "Runtime versions"](plan-ingestion.md#runtime-versions)).

For `client_version:`, the set changes whenever a build becomes installable or
stops being installable, and every change trips the reindex gate (§2). A client
that tracks published builds should not re-report after each publish: refresh
the set at startup or on a slow cadence, and only while it holds no lease.

### Composite runtimes get a flag per component

Some runtimes have no single version number. MLX on Apple platforms is really a
pinned set of three independently versioned sources (`mlx-swift`,
`mlx-swift-lm`, and `swift-transformers`), any of which can move without the
others. No one string identifies the build, so a single `runtime:mlx:<build>`
flag either hides the component a plan author actually cares about or forces
them to guess which one it names.

The recommended pattern is to publish a flag per component, appending
`<component>=<version>` to the runtime name, *in addition to* the general and
simplified flags:

```json
"capabilities": [
  "runtime:mlx",
  "runtime:mlx:0.31.6",
  "runtime:mlx:mlx-swift=0.31.6",
  "runtime:mlx:mlx-swift-lm=f5f18ed9d",
  "runtime:mlx:swift-transformers=1.3.3"
]
```

`runtime:mlx:0.31.6` is the simplified form, conventionally the core
component's version, so an author can pin a version without knowing the
runtime is a composite. A job can also pin the one component that matters and
keep matching as the others move. The `=` is for human readers, not syntax: `=` rather than a fourth
colon keeps `runtime:mlx:swift-transformers=1.3.3` apart from a simplified build
named `swift-transformers`. Report all five, since no flag implies another, and
derive them from the *resolved* dependency graph (`Package.resolved`), not the
ranges the manifest requests.

### Spelling is part of the contract

Flags compare as whole strings. They must be canonical (lowercase, no
whitespace) and outside the reserved and `tag:` namespaces, else a `400`
([httpapi.md §2.2.1](httpapi.md#221-request-body)). Version values are part of
the spelling: `v1.3.3`, `1.3.3` and SHAs of different lengths are unrelated
flags, so fix the version format with the plan authors up front.

- **Agreed spelling is mandatory in practice.** Nothing rejects
  `runtime:llama.cpp`, `runtime:llamacpp`, or `runtime:llama_cpp`. They are
  simply three unrelated flags, and a client that picks the wrong one matches
  nothing while looking perfectly healthy. Emit flags from a shared constant
  agreed with the plan authors rather than assembling them per client from
  whatever the runtime happens to call itself.

### How registration and `PATCH /clients/me` relate

They carry the same field and validation, and the PATCH replaces the set
wholesale; `[]` clears it, while `null` or an absent key leaves it
([httpapi.md §2.4.1](httpapi.md#241-request-body)).

Because the PATCH is a wholesale replace, **whatever it sends becomes the
truth.** The practical consequence is that registration and the startup patch
must not be built by two different pieces of code: have one routine produce the
complete current profile and capability set, and feed its output to both the
registration body and the PATCH body. The classic bug is a registration that
enumerates installed runtimes paired with a startup patch that sends a narrower
set, which silently deletes the difference on the client's very next boot.

The server compares capabilities **as a set**, so that single routine is safe
to call unconditionally: resubmitting the same flags in a different order is a
no-op and does not trip the reindex gate.

### When matching does not go as expected

A wrong capability set produces no error. `GET /clients/me` shows what the
client reported, and
[Device administration: Capability matching](api/devices.md#capability-matching)
how the effective set is built. An operator can run
`pipette-mgmt plans status <plan_id> --explain`, which names the clause that
blocks the match.

## 4. The work loop

Once past startup, an idle client repeats: claim a job, run it while
heartbeating, submit the result, repeat.

```mermaid
flowchart TD
    CLAIM["POST /plans/claim"] -->|"200 (job leased)"| RUN["run benchmark;<br/>heartbeat every time_window/2"]
    CLAIM -->|204| WAIT["idle wait (§5)"] --> CLAIM
    CLAIM -->|403| STOP["log the server's message<br/>(not approved, or no perform_work); stop"]
    RUN --> HB{"PUT .../heartbeat"}
    HB -->|200| RUN
    HB -->|404| RECLAIM["POST .../reclaim"]
    HB -->|409| ABORT["abort: superseded"]
    RECLAIM -->|200| RUN
    RECLAIM -->|"404 / 409"| ABORT
    RUN -->|"benchmark finished"| SUBMIT["POST /benchmarks<br/>(echo job_id + model_*/runtime_*)"]
    SUBMIT -->|202| CLAIM
    SUBMIT -->|404| RECLAIM2["POST .../reclaim"]
    RECLAIM2 -->|200| SUBMIT
    RECLAIM2 -->|"404 / 409"| DROP["drop result"]
    SUBMIT -->|409| DROP
    ABORT --> CLAIM
    DROP --> CLAIM
```

Key obligations while running:

- **One job at a time.** The protocol grants a client at most one lease. A client
  must not claim again while it knows it holds a live lease. A retry after a
  lost response can recover a benchmark lease if the job's loss limit allows
  it. The first retry for a session uses its one allowed loss and returns `204`. See
  [queue.md](queue.md#claiming-a-job). Never have two `claim` or `reclaim`
  requests in flight. Retry a claim only after the earlier request has
  returned or its connection is closed.
- **Heartbeat at half the `time_window`.** The claim response reports
  `time_window` as an ISO 8601 duration (e.g. `PT10M`). The client heartbeats at
  half that interval. Each successful heartbeat extends the lease by the full
  lease length from now, and the lease lapses that long after the last success.
  A claim handed back while you already held the job reports only the remaining
  life as `time_window`.
- **Run one of the builds the claim names.** `client_versions` lists the builds,
  from your own `client_version:` flags, that the job admits. Run the job on one
  of them, and send that build as the submission's `client_version` (§10). A job
  with no version clause lists every build you report. `[]` means no single
  build you report satisfies the job: report a retriable failure (§6) rather
  than run another build, since a client with other builds may run it. A client
  that reports no `client_version:` flag always gets `[]` and runs as it is. A
  response without the field comes from an older server, which pins no build.
- **Echo the claim's identity.** The submission must carry the claim's `job_id`.
  Its `model_descriptor` / `runtime_descriptor` are serialized from the same
  `spec.model` / `spec.runtime` the claim delivered, so they match without extra
  work. A plan-attached submission is accepted only from the client that currently
  holds the lease.
- **Advertise your cache to download less (optional).** When a download
  completes, keep the claim's `spec.model` or `spec.runtime` with the cached
  files, exactly as the claim carried it. Remove it when you delete the files.
  Send the descriptors you keep as `cached` in the claim body
  ([httpapi.md §2.9.1](httpapi.md#291-request-body)). Among jobs with the same
  deadline the server then prefers one that needs files you already hold, at
  the step [queue.md](queue.md#claiming-a-job) gives it.
  Never add a local token to a descriptor that you send. A client that sends no
  body gets a preference for the model and runtime of its last job, unless that
  job failed.

## 5. Error handling and retries

The single most important distinction for a robust client is between a
**definitive** protocol answer and a **transient** failure.

- **Definitive** answers (`403`, `404`, `409`, `204`) are the server telling the
  client the true state of the world. They drive the state machine above. The
  one exception is `409` on `PATCH /clients/me`: the record changed while the
  request was in flight, so resend it.
  A `413` ([httpapi.md §1.2](httpapi.md#12-request-size-limits)) is definitive
  too: the body exceeded the route's size limit, and resending it unchanged
  fails identically.
- **Transient** failures (`5xx`, connection refused/reset, DNS/TLS errors,
  timeouts) mean the request did not reach a verdict. The client must **retry**,
  not transition. Treating a transient failure as a definitive answer is the
  classic way to lose a job that was fine.

Retry transient failures with exponential backoff: start at ~1–2 s, double to a
~30–60 s cap, with jitter.

| Endpoint | Transient failure (5xx / network) | Definitive answers |
|---|---|---|
| `POST /plans/claim` | back off and retry at the idle cadence | `204` → idle wait; `403` → **stop** (not approved, or `perform_work` not granted, the message says which) |
| `PUT /plans/{job_id}/heartbeat` | **retry with short backoff. Do not abort.** You have up to `time_window/2` of slack before the lease lapses; if you cannot succeed within it, proactively `reclaim` | `404` → try `reclaim`; `409` → stop the run (another client holds the lease, or the session passed its hard limit); `403` → abort and re-poll `claim` (not approved, `perform_work` not granted, or the job names a vault resource this client may not fetch; the message says which) |
| `POST /plans/{job_id}/reclaim` | brief retry | `200` → resume + heartbeat; `403`/`404`/`409` → abort and re-poll `claim`. The server also returns `409` if the session passes its hard limit |
| `PATCH /clients/me` | retry with backoff | `409` → resend the same PATCH (it re-reads the record); `401` after a resend → the client was deleted |
| `POST /benchmarks` | retry with backoff. **Safe when plan-attached, not when ad-hoc** (see below) | `202` → done; `403` → **stop** (the permission this body needs is not granted); a success refused with `the job names a vault resource this client may not fetch…` is instead answered by reporting the job's failure (`retriable: true`, so the job goes back to the queue for a device that may fetch the model); `404` → `reclaim` then resubmit; `409` → drop the result (superseded) |

The heartbeat row is the one that matters most: a `503` or a dropped connection
is **not** lease loss. A definitive `404` (lease reaped) is not the end of the
run either. It is a prompt to `reclaim`, and the run dies only if that reclaim
in turn fails with `404` or `409`. Stop the run on `409` or `403`. For `409`,
another client holds the lease or the session passed its hard limit. For
`403`, the client lacks queue access or cannot fetch the job's vault model.

A session lease ends at its ordinary expiry. Heartbeat, reclaim, and
submission cannot recover it, even before maintenance removes it. The
server accepts a final session result past the hard limit while the ordinary
lease is live.

### Retrying a submission

The submit row's two run modes behave differently, and only one of them is safe
to retry blindly.

- **Plan-attached** (the body echoes a claimed `job_id`) is safe. The `job_id` is
  bound to your lease, so a retry either lands under that still-live lease,
  superseding your own earlier body, or comes back `404`. A `404` can mean
  the first attempt completed the job. For a session, it can also mean the
  lease expired before a result reached the server.
  Follow the row's advice once (`reclaim`), and when the reclaim `404`s too,
  drop the result and re-poll `claim`.
- **Ad-hoc** (no `job_id`) is **not idempotent.** The server mints a fresh id for
  every request that arrives without one, so a retry after a `202` you never saw
  records a *second, independent* result for the same run. Both are scored, and
  both land in the warehouse as separate rows for the same cell.

So bound ad-hoc retries to a small fixed number of attempts, not the open-ended
backoff the transient column otherwise prescribes, and accept the occasional
lost result rather than a double-counted one. A run that matters is better sent
plan-attached, where the lease makes the retry safe.

### Idle polling cadence

When `claim` returns `204` (no work), wait approximately **5 minutes plus 0–60 s
of jitter** before retrying; the jitter avoids synchronized polling bursts across
the fleet. The interval may be configurable, but neither hammer the server nor
sleep so long that throughput suffers. A `204` does not say why there is no
job ([httpapi.md §2.9](httpapi.md#29-post-plansclaim) lists the causes). The
client treats every `204` the same way and polls again after the idle interval.

## 6. Retriable vs. non-retriable failures

The server records every session failure as final. The retry guidance in
this section applies to benchmark jobs.

Every failure submission carries a required `retriable` flag
([httpapi.md §2.7.2](httpapi.md#272-failure-variant)). Set it by asking one
question:

> **Could another device that is eligible for this job plausibly succeed?**

- **Yes, or unsure → `retriable: true`.** This is the safe default. The failure
  looks specific to *this* client: out of disk, a transient local fault, a
  transient failure fetching the model or benchmark definition. The server
  records a denial for this client and keeps the job available to others.
- **Definitely not → `retriable: false`.** The job is broken independent of the
  device and would fail the same way anywhere, so re-running elsewhere is
  pointless. This is the narrow shortcut for clearly unworkable jobs: the claim
  response is invalid JSON or internally contradictory, the referenced benchmark
  does not exist (a permanent `404` from `GET /benchmarks/{benchmark_id}`), the
  model artifact is malformed. A non-retriable failure is the job's terminal
  result and tears the job down.

Mapping a specific runtime's exit codes and error output onto this question is
left to the client author: runtimes differ too much for a general rule. When in
doubt, choose `retriable: true`: a wrongly-retriable job is bounded by its
`expires_at`, whereas a wrongly-non-retriable job is discarded for the whole
fleet on one device's say-so.

The pipette worker's own mapping, which sends more failures as non-retriable,
is `classify_run_error` in the clients repo's pipette-cli worker.

The failed [policy](api/campaign-groups.md#policies) of the campaign's group
re-runs a final failure only when the policy is on and lists its code, up to
the re-runs it gives that code; a retriable failure never reaches it.

Report a failure as [httpapi.md §2.7.2](httpapi.md#272-failure-variant)
describes, echoing the claim's `job_id`, with a `failure_code` from its list.

## 7. Crash recovery and persistence

The protocol makes a client that persists nothing correct. **Claim is
idempotent for benchmark leases** when the job's loss limit allows it: a client
still holding a live lease gets the same job back. A plan-attached submission
is bound to its lease: a repeat under the live lease supersedes the earlier
body, and a repeat after the job completed answers `404` (§5). So a client that
crashes and re-runs is never double-scored and never stranded. After the server
reaps a benchmark lease, a live process can re-acquire the job with
`POST /plans/{job_id}/reclaim` if it is still available. For a session, reclaim
only renews an existing lease, and a session uses its only allowed loss on the
first retry.

Only an eval gains from a checkpoint: a speed benchmark's statistics need every
repetition, so a partial run is re-run whole. A client may checkpoint eval
samples locally, as pipette does (the clients repo's
`docs/pipette-cli/eval-checkpoint.md`). The checkpoint must survive an unclean
crash, and work resumed after the reindex gate relinquished the lease is
refused anyway.

## 8. Concurrency

A lease is scoped to one `client_id`, and a `client_id` holds at most one lease.
A host that can genuinely run *N* benchmarks in parallel therefore registers *N*
separate identities (N keypairs, N `client_id`s), one per concurrent slot.

This is a rare case and is not optimized for: most target devices (phones,
single-board computers, and the like) either cannot run more than one benchmark
at once or have memory bandwidth that a single benchmark already saturates. A
client that runs one benchmark at a time needs one identity and can ignore this
section.

## 9. Job configuration fields

Everything a client needs to execute arrives in the claim's `spec`
([httpapi.md](httpapi.md#292-response-200-ok)): `benchmark`, `model`, `runtime`,
and the optional `model_flags` / `runtime_flags` / `benchmark_flags` groups.
`spec.benchmark_flags` is where the HTTP timeout, doom-loop detection settings,
the readiness wait and the attempt limit live.

`attempt_timeout_seconds` is described on `BenchmarkFlags`; unset, the client's
default applies.

`repetitions` is how many measured reps a cell takes, on every
`prefill_throughput`, `decode_throughput`, `end_to_end_latency`,
`vl_throughput` and `asr_throughput` cell. Unset, the client's default of 5
applies. Every other cell refuses the field. A long-context cell can set fewer
reps to save device time.

`spec` is one type (`pipette-plan-types`' `ClientRunSpec`), so a client
deserializes it whole rather than field by field, and the flag groups' embedded
`benchmark_type` / `runtime_type` / `model_type` discriminants validate the cell
on arrival. Consequences worth designing for:

- **A spec you cannot read is terminal, not transient.** Absent, unparseable,
  naming a benchmark that disagrees with the envelope's `benchmark_id`, or pairing
  a model and runtime that are incompatible. All mean the job is mis-authored.
  Report `retriable: false` rather than letting the lease lapse: retrying it here
  or on another device fails identically, and a lapsed lease just re-serves the
  same unrunnable job until it has lost `plan_lost_lease_limit` leases, or
  until it expires when that limit is `0`.
- **A gated model's access token may travel inside `spec.model`.** Ingestion
  imports a gated model from a plan document into the vault and drops its token.
  A job that ingestion queued after the import step holds a `vault_*` arm
  instead. A job that ingestion queued before the import step can still carry a
  token. Treat the token as a secret: never log a raw spec, and strip
  `auth_token` before printing one. If a client injects its own host token, do so
  only when the field is absent, so an explicitly supplied token wins.
- **A `vault_*` source is fetched from mgmt, signed as yourself.** `vault_url`,
  `vault_archive`, `vault_remote_archive` and `vault_wheelhouse` name a private
  artifact mgmt serves to the principal that owns it
  ([Vault](api/vault.md)); the `url` beside them is
  `/vault/resources/{resource_id}/content`, **relative to the mgmt server** the
  way a dataset descriptor's `url` is, and the fetch carries your client
  signature exactly as a claim does. There is no token in the spec
  and nothing to add: what entitles you is that your device's owner owns the
  artifact. A source's `custom_label` is the artifact's name for a reader:
  it changes no fetch, and the descriptor you report keeps it. See *Fetching a vault artifact* below.

### Fetching a vault artifact

The pair of routes is the same shape as a corpus (`GET /benchmarks/{id}` for the
descriptor, then `GET /datasets/{id}` for the bytes): read the record first,
pull the bytes only if you need them, verify what arrived.

1. **Read the record.** The spec's `url` is a `VaultPath`; `resource_id()` is
   the id, and joining the path to your mgmt base URL is the fetch.
   `GET /vault/resources/{resource_id}` answers `{sha256, bytes, …}`
   under the same owner match as the bytes. A `403` here is the same `403` the
   content route would give, so there is no point trying the download.
2. **Consult your cache.** The `sha256` is the artifact's identity. If a
   content-addressed cache already holds those bytes, use them and skip the
   download; a spec may also carry its own `sha256`, which must agree.
3. **Fetch.** `GET /vault/resources/{resource_id}/content` streams the file
   with `Content-Length` (the file's, as stored) and `ETag` (the record's
   `sha256`, quoted). Stream to disk; a checkpoint is gigabytes.
4. **Verify.** Hash what you wrote and compare it to the record's `sha256`. A
   download that arrived complete and hashes to something else means the file
   was replaced behind the record. Refuse to run on it.

How each refusal maps to a disposition:

| Status | Meaning | Report |
|---|---|---|
| `403` | Your device's owner does not own this artifact, or your device belongs to nobody | `retriable: true`, so the job goes back to the queue: a device whose owner owns the artifact may fetch it |
| `404` | No such resource, or the record names a file that is no longer stored | `retriable: false` |
| `5xx` | mgmt or its store | retriable, with the usual backoff |
| digest mismatch | the file changed behind the record | `retriable: false`, and say so in `failure_reason`: this is an operator's repair |

Ingestion already refuses a plan whose vault reference names no resource or the
wrong principal ([plan-ingestion.md §6.2](plan-ingestion.md)), so the `403` and
`404` you can still meet are the ones that arise *after* filing: an artifact
deleted, or a device handed to another owner.

### Settings the submission reports

A submission reports what the run **resolved to**, not what the claim handed it.
The server records the authored side itself, from the lease it issued, so never
echo the claim's flags as the run's. A client that does destroys the comparison
([warehouse.md §1](warehouse.md#requested_model_flags--requested_runtime_flags--requested_benchmark_flags)).

- **`benchmark_flags`**: the harness settings the run applied, including the
  readiness ones it decided itself. A claim's `spec.benchmark_flags.readiness`
  may carry `max_wait_secs` and `skip_thermal`, and a host may waive or default
  either. The submission is the only record of what the run applied, so a run
  that skipped the thermal criterion sends `"skip_thermal": true` whatever the
  claim said, and a readiness deadline the client defaulted sends the seconds
  it used. The timeouts (`http_timeout_seconds`, `attempt_timeout_seconds`) are
  sent as the plan set them and omitted when it set none, so a run on the
  client's default keeps grouping with older rows under
  `benchmark_flags_sha256`. Omit a setting the harness has no notion of
  ([warehouse.md § benchmark_flags](warehouse.md#benchmark_flags)).
- **`model_flags` / `runtime_flags`**: send JSON, which the server canonicalizes
  so equal settings group together; a plain string groups only with a
  byte-identical one ([warehouse.md § model_flags / runtime_flags](warehouse.md#model_flags--runtime_flags)).
- **`client_configuration`**: the environment forwarded into the runtime, as
  `{"envs": [...]}`, names only except `GGML_*`, beside `runtime_flags` and
  never inside it, and absent when the client had no entry for the runtime
  ([warehouse.md § client_configuration](warehouse.md#client_configuration)).

## 10. Reporting your own version

Send `client_version`, the version of **your** build (not of the runtime you
drove), on every submission, success and failure alike. Use the spelling your
`client_version:<version>` flags carry (§3), so the build a claim named is the
build the row records. Omit the field rather than send a blank one. See
[warehouse.md § client_version](warehouse.md#client_version).

## 11. Runtime output and extras

Send what the runtime printed as `runtime_stdout` and `runtime_stderr` on every
submission, keeping the tail of each within 1 MiB
(`pipette_plan_types::submission::RuntimeOutput::capped`) and with credentials
removed: the server stores the text as sent. Send `""` for a captured stream
that stayed empty, omit one you did not capture, and convert invalid UTF-8
lossily. Send anything else worth recording
as `client_extras`, a JSON object in a string of at most 16 KiB. See
[storage.md §4.2](storage.md#42-runtime-output) and
[warehouse.md § client_extras](warehouse.md#client_extras).

## 12. Device telemetry

Send `device_hardware_readings`, `device_os_throttling_readings` and
`readiness_gate_waits` on a success submission, each a JSON array of what the OS
returned around each measured rep, posted as returned rather than converted.
None of them ever refuses a submission; an oversized array keeps its last
elements (`keep_last_elements` in `pipette-plan-types` cuts the same way). See
[warehouse.md § device_hardware_readings](warehouse.md#device_hardware_readings--device_os_throttling_readings--readiness_gate_waits)
for what the server keeps and why.

| Field | Holds |
|---|---|
| `device_hardware_readings` | what the device's sensors report, in the records the OS returns them in |
| `device_os_throttling_readings` | what the OS or firmware reports about its own throttling: states, levels, bitmasks, headroom |
| `readiness_gate_waits` | what the readiness gate reported before each rep |

The server checks only that each is an array. This shape lets a query find one
platform's readings next to another's:

- **One element per rep and sample point.** `iteration` is the zero-based
  measured rep. `sample_point` is `before_rep`, taken when the gate releases the
  rep, or `after_rep`, taken when its timed work ends.
- **One key per facility read at that moment**, named for the platform family
  and the facility, spelled out: `linux_sysfs_thermal_zones`,
  `android_thermal_hal_temperatures`. A facility that failed or does not exist
  is an absent key.
- **The value is what the facility returned**: nothing rounded, renamed or
  dropped, and no code mapped to a name.
- **`readiness_gate_waits` has one element per rep:** `iteration`,
  `poll_count`, and the gate's own report of its last poll.

The clients repo's
[device-conditions.md](https://github.com/Liquid4All/pipette-clients/blob/main/docs/methodology/device-conditions.md)
gives the Windows and iOS keys. Until the other platforms have a reader, their
keys are:

| Key | Field | Holds | Replaces |
|---|---|---|---|
| `linux_sysfs_thermal_zones` | hardware | each zone's `type` and `temp` in millidegrees, with the zone (`thermal_zone<N>`) | `device_linux_thermal_zones_*` |
| `raspberry_pi_vcgencmd_get_throttled` | throttling | the line `vcgencmd get_throttled` prints | nothing; the Pi 5 gate reads it |
| `android_thermal_hal_temperatures` | hardware | the HAL's `Temperature` records, codes unmapped, `BCL_*` kept | `device_android_thermal_sensors_*` |
| `android_power_manager_thermal_status` | throttling | the `THERMAL_STATUS_*` code | `device_android_thermal_status_*` |
| `android_power_manager_thermal_headroom` | throttling | `{forecastSeconds, headroom}` | `device_android_thermal_headroom_*` |
| `apple_thermal_pressure_level` | throttling | the macOS `com.apple.system.thermalpressurelevel` state, 0 to 4 | nothing; the macOS gate reads it |

On macOS the iOS keys apply too: `apple_process_info_thermal_state` replaces
`device_apple_thermal_state_*`, and `apple_iohid_temperature_sensors` replaces
`device_apple_soc_temp_c_*`. Every legacy pair has a key, so dropping the twelve
legacy fields loses nothing.

## 13. Time on the device

Send `device_time_ms` on every submission of a claimed job: whole milliseconds
on a monotonic clock, from the claim (app launch for a phone run that
pipette-ios-proxy drives) to the moment the result is ready, before the submit.
Omit it if you did not measure it. See
[warehouse.md § device_time_ms](warehouse.md#device_time_ms).
