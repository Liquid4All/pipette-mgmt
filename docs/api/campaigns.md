# Campaigns

A **campaign** is the stable id for work whose plan keeps being revised. A
`plan_id` names one immutable ingestion, so revising a run mints a new one and
every reference to the old plan goes stale; a `campaign_id` never changes, and
`current_plan_id` names the plan being executed under it. A dashboard, a bookmark
or a scheduled report holds the campaign and follows the pointer. See
[the campaign record](#the-campaign-record).

**A campaign mints its plans.** [`POST /api/v1/campaigns`](campaigns/create_campaign.md)
creates a campaign with its first plan, filed from a plan document.
[`POST /api/v1/campaigns/{id}/plans`](campaigns/file_plan.md) ingests a
revision as a new plan that belongs to the campaign. The new plan supersedes
the plan that the campaign ran. The route then moves the campaign onto it.
Each of these routes also files a revision and moves the campaign onto it. The
revisions differ:

- [`POST /api/v1/campaigns/{id}/variants`](campaigns/edit_variants.md): the
  document of the plan that the campaign runs, with variants added or removed.
- [`PUT /api/v1/campaigns/{id}/document`](campaigns/revise_document.md): a
  whole new document in place of that plan's document.
- [`POST /api/v1/campaigns/{id}/rerun`](campaigns/rerun_jobs.md): that plan's
  document, filed again to run some of its jobs again or mark them failed.
- [`POST /api/v1/campaigns/{id}/recalculate`](campaigns/recalculate_jobs.md):
  that plan's document, filed again to score some of its evals again.
- [`POST /api/v1/campaigns/{id}/revert`](campaigns/revert_campaign.md): a copy
  of the document of an earlier plan of the campaign.

No route points a campaign at a plan that somebody chose. A plan thus never
has two campaigns:

```text
Campaign ──current──> P2 ──previous──> P1
```

The [console app](../../ui/README.md#pages) draws the same records, and
[`pipette-mgmt campaigns`](../cli.md) is the operator surface.

**A pointer, not a container.** A campaign holds no jobs and schedules nothing.
Cancelling a plan is [`POST /api/v1/plans/{plan_id}/cancel`](plans/cancel_plan.md).
The exceptions are a [variant edit](campaigns/edit_variants.md), a
[document revision](campaigns/revise_document.md), a
[re-run](campaigns/rerun_jobs.md), a
[recalculation](campaigns/recalculate_jobs.md) and a
[revert](campaigns/revert_campaign.md), which cancel the plan
they replace. A campaign delete removes the pointer. Every plan that it named
keeps its manifest, its jobs and its lifecycle. The API refuses the delete while
a plan that the campaign filed still runs. Cancel those plans first.

**Every route takes an active user.** A campaign is an operator's record, and a
device can hold no permission that reaches one
([permissions](users.md#permissions)).

## The campaign record

`Campaign` ([the OpenAPI document](../httpapi.md#15-the-openapi-document))
carries `campaign_id`, `name`, `owner`, `created_at`, `updated_at` and:

- `current_plan_id`: the plan the campaign runs. Only a filing sets it, so it
  names a plan this campaign minted, though possibly one an older build
  deleted. A [session campaign](#session-campaigns) has no `current_plan_id`
  until its first session. Some older records also omit this field.
  Each plan's `previous_plan_id` leads back
  through what the campaign ran
  ([`GET …/plans`](campaigns/list_campaign_plans.md)).
- `labels`: free `key: value` pairs to group and filter by, on the rules of an
  AWS resource tag: at most 50, a key of 1 to 128 characters and a value of 0
  to 256, each of letters, digits, spaces and `_ . : / = + - @`, with no space
  at either end, compared as written. Absent when nobody labelled the campaign.
  Nothing on the server reads a label.
- `state`: `"locked"` on a campaign whose plan stays as it is, or `"archived"`
  on one taken out of use. Neither takes a new plan
  ([states](campaigns/update_campaign.md)). Absent while active.
- `state_note`: why the campaign is locked. Present only while locked.

A campaign's plans can carry [tags](campaigns/create_plan_tag.md): a name and a
message on one plan, made once and never moved.

A write replaces the whole record, and only if the record is still the one the
server read, so a write never reverts a field it does not set, such as the plan
a filing moved to. A [rename, relabel or archive](campaigns/update_campaign.md)
or a [hand-off](campaigns/set_campaign_owner.md) that meets another write
answers `409` and writes nothing: send it again. A write that asks for the
state the record already holds writes nothing to it and leaves `updated_at`, so
it is safe to retry; a hand-off still takes the campaign out of a
[group](campaign-groups.md) of another owner. A filing moves the campaign only if it still runs the plan the
filing replaces and still has the same owner; otherwise the server answers `409`
and cancels the filed plan; the message says if that cancel failed. An archive
that lands while a plan is filed does not stop the filing.

## Who may do what

There are **no new permission names**. Reading a campaign is a plan read and
repointing one is the authority to decide what work runs, which the vocabulary
already spells. An operator who can file plans today can run campaigns today,
with nothing re-granted.

The **ownership rule** is the whole of the write model. Only an organization
owns a campaign:

- A campaign is run by its organization's members, whoever
  created it: each reads it, files into it and revises it with `submit_plans`,
  and cancels its plans with `cancel_plans`. Its **record** is renamed,
  handed over and deleted by a member holding `submit_plans` on a person's
  account, as it did the campaigns it once owned itself, and by the
  organization's administrators (`manage_orgs` **and** membership). A service
  account administers none. A vault resource is uploaded and deleted by every
  member ([the vault's who may do what](vault.md#who-may-do-what)).
- `manage_any_orgs` administers every campaign and reads its record, and `read_any_plans` reads every one with its plans.

**A plan has no owner; its campaign does.** The plan grants reach a plan through
the campaign that filed it, as that campaign's owner stands now
([permissions](users.md#permissions)):

- `read_plans` reads the plans of every campaign the caller reads: its
  organization's.
- `cancel_plans` cancels the plans of every campaign its organization owns, on
  membership alone.
- `read_any_plans` and `cancel_any_plans` reach every plan.

Who filed a plan (`submitted_by`) grants nothing. So handing a campaign over
hands over every plan it filed ([`PUT …/owner`](campaigns/set_campaign_owner.md)), and
no route moves or edits a plan. `manage_any_orgs` administers every campaign
without reading or cancelling its plans, which take `read_any_plans` and
`cancel_any_plans`; revising one reads and ends the plan it runs, so it takes
both. Nobody reaches a deleted campaign, so its plans are left to
the `_any_` grants. A plan filed outside every campaign, which an older build
allowed, is its filer's.

A campaign outside the caller's scope is a **`403`**, where a plan or an
organization outside one reads as `404`. Those two are addressed by values a
caller can guess (a handle somebody typed, a plan id from a shared listing), so
confirming existence maps the deployment one probe at a time. A campaign id is a
minted UUIDv7 under a `campaign_` prefix, so a caller that can name one was given
it, and the refusal tells them the true thing: a write to the record of one its
organization owns is refused as needing `submit_plans` or `manage_orgs`, and
any other as belonging to another owner.

## Session campaigns

A **session campaign** holds the interactive sessions of one account. Each
account has one session campaign in its organization, and that organization
owns it. When the account files its first session, the server creates a
campaign named `sessions`. The account does not choose its session campaign.

Session filing requires the PostgreSQL record store configured in `[database]`.
The filesystem and S3 record backends reject session filing.

A session is a plan in a session campaign. The organization's plan read
permissions apply to that plan.

- A member who holds `read_plans` reads the sessions of every member of the
  organization.
- `read_any_plans` reads every session.
- The account that opened a session cancels it while it holds
  `open_sessions`. `cancel_any_sessions` cancels every session
  ([sessions](sessions.md#who-may-do-what)).

The `submitted_by` of a session plan identifies its opener. An account with
`open_sessions` can read and cancel the sessions it opened.

These routes return `409` for session campaigns.

- the routes that file a plan document or a revision: `POST …/plans`,
  `POST …/variants`, `PUT …/document`, `POST …/rerun`, `POST …/recalculate`
  and `POST …/revert`, dry runs included
- the reads that start a revision: `GET …/variants` and `GET …/document`
- `POST …/tags`
- the writes to the record: `PATCH`, `PUT …/owner` and `DELETE`
- the plan cancel of a session plan, `POST /api/v1/plans/{plan_id}/cancel`

The `pipette-mgmt campaigns` commands reject attempts to file a plan in a
session campaign. Operators can still edit the campaign record through the CLI.

The [campaign overview](campaigns/get_campaign_overview.md) reports `false`
for the following fields. The console hides the corresponding actions.

- `may_administer`
- `may_edit_variants`
- `may_rerun`
- `may_tag`

**The campaign listings leave it out.** [`GET /api/v1/campaigns`](campaigns/list_campaigns.md),
with or without `plan_id`, and the campaigns of an
[organization overview](orgs/get_org_overview.md) show no session campaign.
`pipette-mgmt campaigns list` also omits session campaigns.
[`GET /api/v1/campaigns/{id}`](campaigns/get_campaign.md) returns a session
campaign by ID under the existing read permissions.

**No policy files a session again.** A session campaign joins no
[campaign group](campaign-groups.md), so no group policy reads its plans or
re-runs its jobs. The queue also keeps each session failure final
([results](../queue.md#results)).

## Filing a plan document

What the filing routes share: the plan document ([request body](#request-body)),
the report and the dry run ([response](#response-201-created)), and the errors
([errors](#errors)). These routes take a plan document as their body:

- [`POST /api/v1/campaigns`](campaigns/create_campaign.md) creates a campaign with
  its first plan.
- [`POST /api/v1/campaigns/{campaign_id}/plans`](campaigns/file_plan.md)
  files the next plan of a campaign.
- [`PUT /api/v1/campaigns/{campaign_id}/document`](campaigns/revise_document.md)
  replaces the document of the plan that a campaign runs.

A [variant edit](campaigns/edit_variants.md), a [re-run](campaigns/rerun_jobs.md),
a [recalculation](campaigns/recalculate_jobs.md) and a
[revert](campaigns/revert_campaign.md) also file a plan, and refer to these
subsections. [The plan document](#the-plan-document) and
[what the server checks](#what-the-server-checks) describe the format, the
expansion and the validation rules, and [plan statuses](plans.md#plan-statuses)
the plan lifecycle.
[`POST /api/v1/plans/validate`](plans/validate_plan.md) checks a
document without filing it.

The server validates the job bodies of a plan as a unit and stages them into
the queue as one plan, where [`POST /plans/claim`](../httpapi.md#29-post-plansclaim) hands
them out. It stores the plan document, with each imported model as its vault
arm, and [`GET /api/v1/plans/{plan_id}/document`](plans/get_plan_document.md)
returns it.

**The server derives attribution from the credential.** It records the user
that signed the request as the plan's `submitted_by`, and the request cannot
name another account. A plan the `pipette-mgmt campaigns` commands filed
records no submitter.

**A gated model is
[imported](../plan-ingestion.md#the-import-of-a-gated-model), and the server
stores no token.** A model in a plan document can carry an `auth_token`. The server downloads that model from
HuggingFace with the token into the vault ([the vault](vault.md)), and stages
each job body and stores the document with the vault arm in place of the model.
The campaign's owner owns the records, so only the owner's devices can fetch
the model, and a later plan of the same owner that names it downloads nothing.
The vault arm is `vault_url` for a gguf model and `vault_archive` for a
directory model, naming the owner in `principal_id`. The rewritten bodies are
checked as any vault reference is, so the filer needs the owner in its reach
([naming a resource in a plan](vault.md#who-may-do-what)): a member of the
owning organization, or a holder of `submit_any_plans`. A model with a
field its type does not know is not imported, since the rewrite would drop the
field, and its token is refused. A plan of another owner
imports the model again, under that owner. An import that completed keeps its
records when a later step fails, and a retry reuses them. A revision expands
the stored document, where each imported model is already its vault arm, so it
imports nothing and its jobs carry over.

A download can take a long time. A proxy closes an idle connection after its
timeout, for example 60 seconds on an AWS load balancer. To keep the connection
open, send `Accept: application/x-ndjson` (newline-delimited JSON). The server
then answers with a progress stream ([response](#response-201-created)).
The stream sends a line at intervals of 15 seconds or less. Without the header,
the server sends no bytes until the import completes.

A caller that closes the connection during an import stops the import, and the
server files no plan. The server keeps each gguf file that it stored
completely. A retry does not download that file again. A retry downloads a
directory model again.

A filing is **not idempotent**: the same document filed twice creates two
plans. Those two plans **share** their jobs: the server merges duplicate work
(see [shared jobs](#shared-jobs)).
So the second filing costs a plan manifest rather than a second run of every
benchmark cell.

### Request body

The body is the text of a scheduler plan document, in UTF-8, with
`Content-Type: application/toml`. The server reads only the essence of the
type, ignores its case, and ignores its parameters, such as `charset`. Any
other type, JSON included, or no `Content-Type`, gets `415`.

[The plan document](#the-plan-document)
describes the format, and the OpenAPI document's `SchedulerPlan` schema
([the OpenAPI document](../httpapi.md#15-the-openapi-document)) lists every field.
Each filing route's request example is such a document, and the repository's
[`examples/plans/scheduler/`](../../examples/plans/scheduler/) holds more.
The server parses the document, applies the capability rules, and expands each
cell into a job body
([what the server checks](#what-the-server-checks)).
It then validates and stages the job bodies, in the order of the expansion. A
`400` that names a job by index names the job at that position in the
expansion. A dry run returns the expansion in that order.

The metadata travels in the query string, which the request signature covers.
An unknown parameter gets `400`, so a misspelt `dry_run` stages nothing:

| Parameter | Required | Description |
|-----------|----------|-------------|
| `note` | no | Free text on why the plan was filed. The server trims the value; an empty or whitespace-only value counts as no note. The trimmed value must be at most 4096 characters and must not contain a NUL character. To change the note after filing, use [`PATCH /api/v1/plans/{plan_id}`](plans/update_plan.md) |
| `dry_run` | no | `true` to expand and validate the document and stage nothing. The default is `false` |

The server stores a document after it rewrites the catalog names and the gated
models. [`GET /api/v1/plans/{plan_id}/document`](plans/get_plan_document.md)
returns the stored document to each caller that can read the plan at the full
fleet-detail tier. In a document whose models carry a token, the server replaces
each imported model with its vault arm and adds a header comment. The stored
document holds no token. Layout and comments outside the replaced models stay
unchanged.

A model, or the draft of a speculative model, can carry an `auth_token`. The
server imports the model ([filing a plan document](#filing-a-plan-document)). The server refuses a
`runtime_flags` entry that sets `HF_TOKEN`, `HUGGING_FACE_HUB_TOKEN` or
`PIPETTE_HF_TOKEN` to a value with `400`. The bare name of the variable, which
inherits the value on the device, is allowed. Set `PIPETTE_HF_TOKEN` on each
device that runs a gated model.

The server does not check a document for other secrets. It stores each other
value as written, so do not put a secret of any other kind in a document.

```bash
curl -X POST "https://mgmt.example/api/v1/campaigns/campaign_0195c3e2-…/plans?note=afm-smoke" \
  -H "Content-Type: application/toml" \
  --data-binary @examples/plans/scheduler/afm-mlx.toml
```

The example leaves out the [signature headers](../httpapi.md#1-authentication).

### The plan document

The `SchedulerPlan` schema of
[`POST /api/v1/campaigns`](campaigns/create_campaign.md)'s request body lists
every field, with each model, runtime and flag shape. A document declares
which clients may run each cell, not where it runs, so it has no transports.
What the schema cannot say:

- **Expansion.** Each `[[variants]]` block is a matrix of benchmarks × models
  × runtimes, and its `benchmarks` overrides the top-level list. Each cell is
  one job body, and the expansion sorts the bodies by their content, not by
  variant. Two cells that render one body, such as two
  variants that differ only in a flag the capability rules inject, make one,
  also under `merge_duplicates = false`. So do two cells that differ only in
  a model's `auth_token`, both with one: the body keeps the first token in
  sort order. A cell with a token and one without make two bodies, and the
  one without runs from HuggingFace with the device's token.
- **Eligibility.** Every variant names `requires`, `clients`, or both. A job
  admits each client its `clients` names (a device id, `ev1_…`) and, when
  `requires` is not empty, each one whose flags meet `requires` and the
  injected `any_of` groups; a variant with no `requires` runs on its roster
  alone. `exclude_clients`, `excludes` and `not_all_of` take clients out
  ([the capability vocabulary](devices/get_capability_vocabulary.md)).
- **`client_versions`** pins a variant to app builds: one more `any_of` group
  of `client_version:<v>` flags, which a device reports for every build it
  can run. The `clients` roster ignores it, so pin a
  device by a `tag:` flag in `requires` to pin its build too. A negative
  clause reads the device's whole set: one that reports a version `excludes`
  names is not offered the job, whatever else it reports. Copy an iOS
  runtime from the build's release manifest as written: on the proxied iPhones
  a runtime without `private_thermal = true` is in no internal build, and
  `private_memory` defaults to `private_thermal`.
- **`:required`** after a `client_versions` value or a `tag:` flag (in
  `requires`, or on every member of an `any_of` group) makes a revision keep
  only runs that held the flag
  ([carrying jobs into a revision](#carrying-jobs-into-a-revision)). The job
  matches the plain flag. A negative clause or a roster refuses the suffix, as
  does an `any_of` group that marks some members and not others. On any other
  flag the suffix is part of the flag.
- **`expires_at`** is an RFC 3339 timestamp or `never`. Without one, each job
  expires 30 days after the filing. A shared job takes the earliest
  `expires_at` of the plans waiting on it ([shared jobs](#shared-jobs)).
- **`merge_duplicates`** is a boolean, `true` by default. `false` gives this
  plan its own run of every cell, for a plan whose point is a second,
  independent run, such as one that measures variance. A later plan can still
  join the jobs it mints.
- **`custom_label`** on a vault source must be the `name` of the record its
  path names. It travels to the device and into a result's descriptor, and no
  part of a job's identity depends on it. The vault's answer to an upload
  carries the entry with its label; the vault arm an import writes carries
  none.

### What the server checks

Two passes, each stopping at the first failure; a refusal files nothing (only
a completed model import keeps its vault records; see
[what a failed filing leaves](#errors)). A revision checks its whole document
again, under the reviser's reach.

**The document.** It must parse as a `SchedulerPlan`: each model fits a
runtime of its variant and each runtime a model, every variant names
`requires` or `clients`, each `client_versions` value is a canonical flag
(non-empty, lowercase, no whitespace) listed once, and `expires_at` and
`merge_duplicates` are well formed. Each `runtime_flags`, `model_flags` and
`benchmark_flags` entry selects at least one cell of its variant, and no two
select the same one. An entry selects by `benchmark_type`, which is the type of
the benchmark's definition in the catalog the filer reaches. A private id does
not have to start with its type. An id outside that catalog is typed by its
prefix, and the job-body checks refuse it. Then come the `runtime_flags` token rule
([request body](#request-body)) and the `plan_max_jobs` ceiling. Last, the
capability rules inject the hardware policy for each runtime kind (for example
the supported iPhones for the Apple Foundation Model on iOS) and refuse a
variant that contradicts it, requires two flags of one reserved namespace such
as `os:`, or describes a body no client could ever match. A variant whose
`clients` roster is still live gets a `plan_warnings` entry instead, as does a
variant whose `exclude_clients` denies every listed client, or whose roster
ignores its `client_versions`.

**The job bodies.** Each must:

- Carry well-formed eligibility clauses, negatives included, with at most one
  flag of a reserved namespace in `requires` and in each `not_all_of` group.
- Expire after the time of filing. The server checks again after an import,
  which can take hours.
- Carry a `spec` with `model`, `runtime` and a `benchmark` in the catalog the
  filer reaches: the public one, plus its own organization's private
  benchmarks (every organization's with `submit_any_plans`). A private id out
  of reach is refused as an unknown one is, and an id two organizations hold
  is refused for everyone. The message suggests the nearest id.
- Be runnable where this build can parse the spec: the runtime loads the
  model, the `runtime_flags` fit the runtime and the model, a decision entry's
  `runtime_flags` are a decision cell's with `parallel` set and its images run
  on a `gguf_vision` model, and an eval cell's engine honors the
  context bound its catalog entry sets. On a free-text entry with no bound, a
  vLLM cell must not pin `max_model_len` at or under `parameter_max_tokens`,
  where every request would get vLLM's HTTP 400.
- On a vlm_eval benchmark whose entry has a recipe, name a model, projector
  and `enable_thinking` that the recipe covers, judged by the model's
  HuggingFace origin. No other entry for the same task and dataset version (a
  public one, or one private to the same organization) may also cover the
  model. A model or `model_flags` this build cannot read is refused.
- Name vault resources that pass the checks in [errors](#errors), and models
  whose import succeeds.

A model that has no entry in the model parameter table is never refused here:
it is an `uncatalogued_model` warning.

### Response `201 Created`

The ingest report, `PlanFiled`, minus the per-input merge detail
`campaigns ingest` prints. `plan_warnings` answers the filer about its own
document, so every tier reads it here;
[`GET /api/v1/plans/{plan_id}`](plans/get_plan.md) shows them at the full tier
only. A `fleet` warning covers one requirement set that no *working* client
(approved, holding `perform_work`) matches.

**The `fleet` warning text follows the caller's tier.** A user holding
`read_clients` or `read_any_clients` reads it whole. Every other caller reads
the withheld tier: the server rebuilds each `fleet` message from the number of
job ids (`1 job matches no working client`) and drops the requirement set. A
kind this build does not know gets the same treatment, since it may describe
the fleet. A warning of another known kind describes the caller's own jobs, so
every caller reads its message as ingestion wrote it. Read `fleet_detail` to
tell the two forms apart; [fleet disclosure](devices.md#fleet-disclosure) lists
every surface that carries the tier.

**This response reports the count, not the itemization.** `merged_job_count`
answers why the plan holds fewer jobs than it sent cells. The per-input
`merges`, which `pipette-mgmt campaigns ingest` prints on the server host, is
what the response drops.

**The narrower shape is not a redaction.** The `job_ids` map carries the shared
`job_id`. A job id is a UUIDv7, so its first 48 bits are the time the server
minted it. A submitter that parses the ids sees which indices landed on a job
minted before the request. That is the same overlap the `merges` array names. To
withhold it, the server would have to answer with per-plan alias ids, which
changes every endpoint that takes a `job_id`.

A warning does not fail the submission. The jobs stay in the queue. A client
that matches them can register afterward. Track the plan with
`pipette-mgmt plans status`.

**A dry run answers `200 OK`.** The server expands the document and runs
every check that a submission runs before it downloads a model. It stages
nothing: no manifest, no job and no source.

For each model that carries an `auth_token`, the server asks HuggingFace for
the commit and the file list, with the token. The dry run downloads no file and
writes no vault record. A dry run refuses a token for the same reason as a
submission. The status and the message are the same. A dry run takes no import
permit. A submission answers `429` when the service holds every import permit.
The dry run of the same document answers `200`. Each request to HuggingFace
takes a request permit, as a submission does. When HuggingFace answers `429`,
the dry run answers `429`, as a submission does.

The body is `PlanDryRun`. A dry run runs no fleet match and reads no model
parameter table, so it carries no `warnings`.

**A progress stream answers `200 OK`.** Send `Accept: application/x-ndjson` to
get it. The header opts in if one of its media ranges is
`application/x-ndjson`, in any letter case and with any parameters. A wildcard
range, such as `*/*`, gets the plain answer. The server reads the body before
the stream starts, so a refusal before or during that read keeps its status
([errors](#errors)).

After the read, the server sends `200` at once, with
`Content-Type: application/x-ndjson`. Each line of the body is one JSON object,
one of the OpenAPI document's `…IngestEvent` schemas
([the OpenAPI document](../httpapi.md#15-the-openapi-document)), whose `event` field names its kind. The server sends at most one `progress`
line for each file in each second, and one when the file completes; an earlier
line can drop when the caller reads slowly, but the completing one always
arrives. A `keepalive` follows 15 seconds with no other line. The last line is
one `result`, carrying the plain answer's status and body, or one `error`,
carrying its status and message.

```json
{"event":"progress","hf_ref":"LiquidAI/LFM2-700M-GGUF@3f1c…","file":"LFM2-700M-Q4_0.gguf","bytes_done":33554432,"bytes_total":469762048}
{"event":"keepalive"}
{"event":"progress","hf_ref":"LiquidAI/LFM2-700M-GGUF@3f1c…","file":"LFM2-700M-Q4_0.gguf","bytes_done":469762048,"bytes_total":469762048}
{"event":"result","status":201,"body":{"fleet_detail":"full","plan_id":"plan-018f4c2e-7a10-7c3d-9b21-4d6f9a2c5e88","job_count":1,"merged_job_count":0,"job_ids":{"0":"job-550e8400-e29b-41d4-a716-446655440000"},"warnings":[]}}
```

Ignore an `event` that you do not know. If a stream ends with no `result`
line and no `error` line, the connection closed before the end. The plan can
still exist, because the server can complete its writes after the connection
closes. On a campaign, read its revisions
([`GET …/plans`](campaigns/list_campaign_plans.md)) before you file the plan again. A
line never holds a token.

### Errors

Each route that files a plan answers these errors. Its own page lists the
errors of its campaign checks.

| Status | Condition |
|--------|-----------|
| 400 | The query string carries a parameter this route does not know, such as `submitter` or a misspelt `dry_run`. Nothing is staged |
| 400 | A plan document is not valid UTF-8, is not a valid scheduler plan, or breaks a capability rule. The message names the variant at fault |
| 400 | A plan document sets a HuggingFace token variable to a value in `runtime_flags`. The message names the variant and never the token |
| 400 | A plan document names `auth_token` outside the token of a model, for example in a comment. This applies also when other models of the document carry a token. The server stores no token, so it refuses the document before an import. The message never quotes the token |
| 400 | A plan document expands to more cells than `plan_max_jobs` (default 5000). The server counts the cells before it expands the document. Nothing is staged |
| 400 | The trimmed `note` is over 4096 characters or contains a NUL character |
| 400 | A job failed validation ([what the server checks](#what-the-server-checks)). The plan is rejected as a unit and **nothing is staged**. Validation stops at the first offending job, so the message names that one job by its index in the expansion |
| 400 | A job names a vault resource that does not exist, or one outside the filer's reach, answered exactly as one that does not exist ([the vault's who may do what](vault.md#who-may-do-what)), or one with no `principal_id` beside it or whose owner is not that `principal_id`, or whose object has been removed, or pins a `sha256` the record does not (`sha256` beside `url`, `model_sha256` beside `model`, and so on), or carries a `vault_*` source with no mgmt-relative path, or a `custom_label` that is not the `name` of every record it names ([the vault](vault.md), [what the server checks](#what-the-server-checks)). The message names the resource |
| 400 | HuggingFace refuses the import of a job's model: the token has no access, or the repository, the revision or a file does not exist. The import also refuses a file that does not match its pin, a gguf file not in Large File Storage (LFS), a file over `vault_blob_limit_bytes`, and a file that is not what its role needs ([what the server checks](#what-the-server-checks)). The message names the job and the model, and never the token. Nothing is staged |
| 401 | Missing or invalid auth headers. A device (`ev1_…` in `X-Client-Id`) gets `401`, because only a user signs these routes |
| 403 | A user is pending an operator's approval, or is disabled |
| 403 | A user holds no `submit_plans`: `user lacks the submit_plans permission` |
| 409 | A filing into an existing campaign met other edits to the campaign on each of three tries to advance it. The plan does not become the head, and the server cancels it. File it again |
| 413 | The body is over `plan_body_limit_bytes` (see [request size limits](../httpapi.md#12-request-size-limits)). Nothing is staged: the body is never parsed |
| 415 | The `Content-Type` is missing, or is not `application/toml` |
| 429 | The plan must download a gated model, and every one of the `hf_import_max_concurrent` import permits is held. Nothing is staged or downloaded. Retry later |
| 429 | HuggingFace answered `429` while it served a job's model, because it limits the requests of the token. The message names the job and the model, and gives the wait if HuggingFace sent one. It never holds the token. Nothing is staged. Retry after the wait |
| 500 | The store failed while reading the benchmark catalog, writing the manifest or staging a job. Nothing it staged is claimable: its `tmp/` files are reaped, and `queue-maintenance` [tears down](../plan-ingestion.md#8-ingestion-flow-atomic-ish) its manifest, stuck in `creating`, once that is older than `plan_creating_max_age_secs` (default 6 hours) |
| 500 | The campaign write reported a failure, but the read back could not confirm that the campaign runs the new plan. The message names the campaign and the plan. Nothing is cancelled. Reconcile the write outcome before you cancel or refile ([what a failed filing leaves](#errors)) |
| 502 | HuggingFace failed while it served a job's model: a `5xx`, a lost connection, or bytes that do not match the listing. Nothing is staged. The log names the job. Retry later |

With `Accept: application/x-ndjson`, the server sends `200` after it reads the
body ([response](#response-201-created)). A refusal decided before then
keeps its plain status: a `401`, `403`, `404`, `413` or `415`, a `400` for the
query string or while the body is read, and a revision's `409` for a campaign
that runs no plan or one with no stored document, or, on a variant edit, a plan
other than `base_plan_id`. Every other failure, of this table or a route's own, is the
last line of the stream: an `error` line with the same status and message.

The authentication, status and permission checks read the headers alone, so they
precede the body. An unauthenticated caller or a device gets `401`. A pending or
disabled user, or a user that holds no `submit_plans`, gets `403`, whatever the
body's size. The server never reads a plan-sized body for a caller that it
refuses.

A `400` names the offending job:

```json
{"error": "rejected job \"2\" (index 2): spec.benchmark decode_throughput_512_10 not in the benchmark catalog; did you mean decode_throughput_512_100?"}
```

**What a failed filing leaves.** Every check runs before the first write,
except the import's vault records, which an import writes as it completes. A caller that disconnects during an import stops
it, and nothing is filed. After the import, a route that files into an
existing campaign reads it again: `404` if a delete removed it meanwhile, `409`
if its owner or its current plan changed, `403` if the caller may no longer
file into it. From then
on the filing runs to completion, disconnect or not. The plan is written
before the campaign moves onto it, so a failure between the two leaves a plan
that names the campaign and never took effect. Queue maintenance writes no eligibility row
for a job that only a `creating` plan holds
([queue.md: Committed filings](../queue.md#committed-filings)). A `500` during
staging leaves earlier promoted jobs in the job queue, unclaimable, until
`queue-maintenance` cancels the `creating` plan and retires its jobs, after
`plan_creating_max_age_secs`. A promoted job of a committed plan is claimable
from the next `queue-maintenance` run.

The route reads the campaign after its write reports a failure:

- If the campaign runs the plan, or its history reaches the plan, the filing
  succeeded.
- If the campaign does not run the plan, or the read back fails, the route
  answers `500` with a message that names the campaign and the plan. It cancels
  nothing. Read the campaign again. If it runs the plan, the filing is complete.
  A negative read does not prove that a timed-out write will never land.
  Reconcile the outcome before cancelling or refiling
  ([operations.md §3.5](../operations.md#35-recover-from-a-failed-campaign-filing)).

### Shared jobs

A cell that a live job of any plan already runs joins that job rather than
minting one: the job runs once, and each plan counts it as its own. Two bodies
share a job when they are equal after the import, with the six eligibility
clauses compared as sets, so a merge never changes who may run a job. The job
id, `expires_at`, `merge_duplicates`, a model's token and a vault source's
`custom_label` take no part. Two spellings of one number (`1` and `1.0`)
differ, so both run: a missed merge, never a wrong one.

A waiting job's deadline is the earliest `expires_at` of the plans waiting on
it, so devices take it in the order of the most urgent of them. A joining
plan's `expires_at` counts from the next `queue-maintenance` run. Each plan
stops waiting at its own `expires_at`: once that passes with no result, the
plan lists the job in `expired_jobs` and counts it `failed`, and the job stays
queued under the earliest `expires_at` of the plans still waiting on it.

A cell the fleet already measured need not run again. A cell takes the newest
successful run of the same cell whose recorded device meets its clauses, from a campaign of the same
owner organization. The plan lists that job, which
counts `finished`, and `merged_job_count` counts it. A job a later plan
re-ran or marked failed answers nothing. `merge_duplicates = false` skips both
this and the merge.

### Carrying jobs into a revision

A [variant edit](campaigns/edit_variants.md), a
[document revision](campaigns/revise_document.md), a
[re-run](campaigns/rerun_jobs.md), a [recalculation](campaigns/recalculate_jobs.md)
and a [revert](campaigns/revert_campaign.md) supersede the plan that the
campaign runs. Before it looks for shared jobs, the revision takes each job of
that plan whose body it still describes:

- A **finished** job, failed or not, is listed and counted as the superseded
  plan counted it. Nothing runs it again.
- A **queued or running** job is joined, so cancelling the superseded plan
  does not stop it. A queued job gives way to a finished run of the same cell
  that answers it ([shared jobs](#shared-jobs)): the revision then lists that
  run, and leaves the queued job to the superseded plan. A job a client is
  running stays, unless its deadline has passed, and the revision takes its
  result.
- A job past its deadline, gone with no record, or one the superseded plan
  lost to a lapse is not carried. The cell is placed afresh.

**A change of eligibility moves where a cell runs next, not a run it already
has.** A cell whose clauses changed takes the superseded plan's successful run
of the same body when that run still answers them. With the routing flags left
out (`tag:` and `client_version:` flags not marked `:required`, and the
`clients` and `exclude_clients` rosters), either the clauses are unchanged and
the old body had no roster, or the new clauses add no exclusion and the
recorded device is known to hold each flag they require. Anything else runs
again. So moving a build pin keeps the runs on other builds, and a `:required`
pin keeps only runs on the builds it names.

**A change of the attempt limit keeps the runs known to have passed it.** For
the rule above, bodies that differ only in
`benchmark_flags.attempt_timeout_seconds` are the same body, so a cell whose
limit changed finds the superseded plan's successful run too. The cell takes
the run when the run is known to have passed the cell's limit. Two bodies
vouch for a run: the one it was requested with, and the one the superseded
plan lists its job under, which is another body once a revision took the run
for a changed cell. The run is kept when one of the two sets the cell's limit,
or sets none where the cell sets none, or sets a limit that is not above the
cell's. So raising a limit keeps each run whose requested limit, or the limit
its plan holds it under, is not above the new one. With `carry_across_limit`,
on the routes that take it, the cell takes the superseded plan's successful
run, or one a plan on offer brings (below), whatever limit that run had. The
new plan lists the job under the cell's
body, so a later revision needs the option again only for a limit that neither
body covers: each of the two sets no limit where the cell sets one, a limit
above the cell's, or a limit where the cell sets none. A run also answers when
a plan on offer (below) lists its job for the very body of the cell, which is
how a revert brings back the runs that its target held. Where several runs
could answer a cell, the cell first takes one that its plan holds under
exactly the cell's limit, or one that a plan on offer lists for its body. A cell that
takes no run runs again. A failed run answers only with `inherit_failed`
(below). The dry run
counts the cells that run again in `requirements_rerun_job_count` and lists
their jobs in `dropped_job_ids`.

`carry_earlier` and `inherit_from`, on the routes that take them, let a cell
that the superseded plan has not answered take a successful run of the
campaign's earlier plans, newest first, then of the named plans in the order
named, by the same rules. A job that lapsed, or that a later plan of its
campaign re-ran or marked failed, is not on offer, and a named plan's live job
is joined as a shared job instead. A queued job of the superseded plan gives
way to such a run unless a client is running it. Carrying ignores
`merge_duplicates`. With
`carry_across_limit`, these plans' runs also answer whatever limit each had,
which is how a campaign under a limit takes runs filed without one.

**`inherit_failed` lets a cell take a failed run.** The run is the superseded
plan's, under other clauses or another limit, or a plan on offer's. It applies
where no finished run answers the cell, and the cell drew nothing or a queued
job no client is running. The failure must say that the cell would fail again.
A device's `attempt_timeout`, a skip after a smaller run's `attempt_timeout`,
and a mark answer a cell whose limit is not above the limit the run was
requested with, or the one the superseded plan holds it under.
A device's `out_of_memory`, `runtime_error` or `device_error`, and a skip after
a smaller run's `out_of_memory`, answer any limit. No other failure answers: an
expiry, a lost lease, a refusal by every client or by none,
`device_not_ready`, `harness_error`, or no code. Only the run's clauses vouch
for its device, so the cell must ask nothing they did not require. A skip is
taken only with the run it names. The new plan holds the failed job and names
the run it re-ran, as its plan did: a mark stays a mark, and a group policy
counts the re-runs the job's chain already spent. `carry_across_limit` does not
widen it. The dry run counts those of other plans in
`inherited_failed_job_count`, also counted in `inherited_job_count` or
`restored_job_count`, and marks each body that would take a failed run with
`"failed": true` in `held_jobs`.

**A model can take the runs of another that is the same file.**
`replace_model=<old>=<new>`, on the routes that take it, lets a cell that names
`<new>` take a finished success of the same cell under `<old>`, from the
superseded plan or a plan on offer, by the same rules. Each side is a model as
the server prints it: `org/repo@<commit>:file.gguf` for a HuggingFace file,
`/vault/resources/<id>/content` for a vault file, and the files of a model of
several joined by `+`. The run is not held: the cell is a fresh job that never
queues, answered at once with a copy of the run's record under `<new>`, as a
recalculation answers its cells. The server refuses the pair with `400` when it
reads the checksum of a file on both sides and they differ, and takes the
filer's word for a file it cannot read, such as a commit the Hub no longer has.
`change.replace_model` records whether every file was compared
([plan-ingestion.md §7](../plan-ingestion.md#carrying-a-campaigns-jobs-over)).
A locked campaign stays locked: unlock it, file the revision, and lock it
again.

A re-run withholds the jobs it names: each cell is a fresh job that joins
nothing, and `rerun_of` maps it to the job it runs again. A recalculation
withholds them too, and scores a copy of each named job's record under a fresh
job that never queues. A re-run's `fail` withholds its jobs as well, and
answers each cell with a failure under a fresh job that never queues, which
`rerun_of` maps to the job it marks failed. Each files the superseded plan's
own document, so each must place every cell again. A document that now
expands to other cells is refused with `400`, and nothing is filed. A job `fail`
names may still be queued or running: it is not joined, and stops with the
superseded plan
([marking a job failed](campaigns/rerun_jobs.md#marking-a-job-failed)).

### Catalog names

Catalog names in `runtimes`, and model selectors in `models`, resolve in the
campaign owner's organization and the global catalog before expansion. A name
may be qualified, `global/<name>` or `<org-slug>/<name>`, in the grammar of
[`GET /api/v1/descriptor-catalog/names`](descriptor-catalog/lookup_descriptor_names.md).
A filing route answers `400` for a name that is unknown or tombstoned.

A bare runtime name selects one member: the first in entry order that has an
offer rule which the variant's `requires`, or one of its listed clients, could
satisfy. The server checks only that member and answers `400` when the catalog
does not offer it to every admitted device. It never tries a later member, so
add a `requires` clause or name the member with `::flavor`. The server skips
the offer rule when a runtime name includes `::flavor`.

A model selector must be complete, `name::format::quantization`. Ingestion
never selects a quantization, because the quantization changes the
measurement. The server answers `400` for an incomplete model
selector, and for a selector whose member has no compatible runtime in its
variant. A hidden name adds a plan warning.

Administrative catalog permissions do not widen the scope. The offer check
reads the variant's `requires` and the flags of each listed client that
`exclude_clients` does not name; it does not read `excludes` or `not_all_of`,
so select a member with `::flavor` when those clauses narrow the devices.

The server also answers `400` for:

- a model selector whose member names a vault resource the filer cannot read;
- a model selector in `runtimes`, or a runtime name in `models`;
- an iOS app runtime name (`llamacpp_ios_pipette`, `mlx_ios_pipette`,
  `onnx_genai_ios_pipette`) when a listed client lacks its build flag
  `runtime:descriptor:<digest>`, or a variant with `requires` leaves it out;
  the refusal names the flag;
- any name on a server with no descriptor catalog.

For each replacement, the server writes the qualified name and the member key
in a `# catalog name at filing:` comment. The comments survive gated-model
rewrites; a variant edit rewrites the whole document and can drop them. At the
full fleet-detail tier, the
response returns the stored plan in `document`. The plan includes the catalog
and gated-model rewrites. The withheld tier omits `document`. A dry run returns
`document` and stores nothing. The server removes the model tokens from that
`document`.
