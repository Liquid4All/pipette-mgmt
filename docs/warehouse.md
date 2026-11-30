# Warehouse

The scored results: one Parquet row per metric of each scored submission, and
one row per sample of each scored eval. `process-submissions` writes both from
the submissions of [storage.md §4](storage.md#4-submission-contract); the
object-store layout is [storage.md §2](storage.md#2-logical-layout-and-invariants).

Where related facts live:

- the column list and types: `MetricRow` and `parquet_schema` in
  `crates/pipette-core/src/warehouse.rs`; `EvalSampleResult` in
  `crates/pipette-core/src/eval_sample_result.rs`
- the views and queries over the files: the pipette-duckdb repository
- adding a measured field and its metric: [adding-a-metric.md](adding-a-metric.md)
- the commands that write and repair the files (`process-submissions`,
  `score-eval`, `fix-*`): [cli.md](cli.md)
- what each benchmark type measures: [benchmarks.md](benchmarks.md)

## 1. Warehouse contract

Warehouse logical partition:

`warehouse/results/benchmark_id={benchmark_id}/client_id={client_id}/day={YYYY-MM-DD}/`

The warehouse is the canonical scored-results store for aggregate metrics,
partitioned by `benchmark_id`, `client_id` and the calendar **day** of
`submitted_at`. A partition is rewritten on every scoring run that lands a
result in it, so capping it to one day keeps that rewrite small.

**Legacy `month={YYYY-MM}` partitions are frozen**: the write path never creates
or rewrites one. Reads union both schemes. A `job_id`'s rows live in exactly one
partition.

```text
warehouse/
  results/
    benchmark_id=prefill_throughput_256/
      client_id=ev1_a3f8.../
        month=2026-03/          # legacy, frozen
          part-0001.parquet
        day=2026-06-01/         # new
          part-0001.parquet
```

Treat the partition, not a file, as the unit of access. `pipette-mgmt
process-submissions` (alias `score`) is the normal writer; the one-off `fix-*`
tools rewrite files in place across `day=` and `month=` partitions
([cli.md](cli.md)).

The scorer writes each `day=` partition **append-only**: a run's rows are
appended to the tail `part-NNNN.parquet`, which rolls to a new part at
`warehouse_max_rows_per_part`. Earlier parts are never read or rewritten.

**There is no write-time dedup.** If `score` crashes after the warehouse write
and before `mark_processed`, the job is scored again and its rows are
**appended again**. So "one scored metric set per `job_id`" is a logical
property:

- A reader keeps, per `job_id`, only the rows of the **latest scoring run**: the
  maximum `scored_at` (all rows of one run share it), dropping earlier copies
  wholesale. External readers over the raw Parquet apply the same rule. A row
  written before the `job_id` column existed reads it NULL; recover it with
  `regexp_replace(result_id, '_[0-9]+$', '')` (`result_id` is `{job_id}_{i}`,
  and a `job_id` never contains `_`).
- A count needs no `scored_at` reasoning: `count(DISTINCT job_id)` collapses
  the copies.

Most columns are copied verbatim from the submission. Three groups are not:

- `model_params_total_millions` / `model_params_active_millions` carry the model
  parameter table's values when the model resolves ([Model parameter table](#model-parameter-table)),
  else the submission's, including `null`. The stored body is never modified,
  so `processed/` may disagree with the warehouse; the warehouse value is the
  one to use.
- The `requested_*_flags` columns and their `_sha256` are stamped by the server
  from the job's authored `spec`
  ([below](#requested_model_flags--requested_runtime_flags--requested_benchmark_flags)).
- Every `parameter_*` column, and `benchmark_params` with its `_sha256`, come
  from the catalog entry the row is scored against, on a failure row too.

### What pipette-mgmt reads from pipette-duckdb

The results reads ([`GET /api/v1/plans/{plan_id}/results.csv`](api/plans/get_plan_results_csv.md)
and the plan page's `results=true`) do not read the warehouse files: mgmt keeps
no index from a plan to its warehouse rows. pipette-duckdb publishes mgmt's
`plan_jobs` beside the warehouse in its `internal` database (`[duckdb] database`),
so one query joins them, and the server reads it with the `[duckdb]` credential
([cli.md](cli.md#configuration-file)). mgmt reads nothing else from
pipette-duckdb, so this is the whole contract. A missing table or column
answers `502`.

- **The query API:** `POST {url}/api/query?db={database}`, with the `[duckdb]`
  user and password as HTTP Basic, and a body of `{"sql": "…"}`. The answer is
  `{"columns": [...], "rows": [[...], ...]}`, each row in `columns` order. The
  user must be able to read `database`.
- **`plan_jobs`:** `plan_id`, `job_id` and `ordinal`, one row per job a plan
  lists, carried-over jobs included.
- **`warehouse`:** `submission_id`, joined to `plan_jobs.job_id`, and
  `result_id`, `scored_at`, `benchmark_id`, `benchmark_type`, `metric`, `value`,
  `value_stddev`, `unit`, `failed`, `failed_reason`, `model_descriptor`,
  `model_descriptor_sha256`, `runtime_descriptor`, `runtime_descriptor_sha256`,
  `model_vault_descriptor`, `model_flags`, `runtime_flags`, `benchmark_flags`,
  `requested_model_flags`, `requested_runtime_flags`,
  `requested_benchmark_flags`, `eval_metadata`, `client_extras`, `client_id`,
  `device_name`, `submitted_at`,
  `device_time_ms`, `failure_source`, `failure_code`, `rescored_from`, `run_submitted_at`,
  `score_runtime_version`, `client_version`, `model_params_total_millions`,
  `model_params_active_millions`, and
  the `device_*` columns `device` lists
  ([result rows](api/plans/get_plan_results_csv.md#result-rows)). Every
  `parameter_*` and `observation_*` column is read too, into `parameters` and
  `observations`; none is required.

### Columns

Every metric row carries the common columns. Parameter and observation columns
are nullable and populated for the benchmark types that use them. The meanings
below say what a stored value is; which submitted values are refused is the
device protocol, [httpapi.md §2.7](httpapi.md#27-post-benchmarks).

#### Common columns

| Column | Type | Nullable |
|--------|------|----------|
| `result_id` | string | no |
| `job_id` | string | yes |
| `benchmark_id` | string | no |
| `benchmark_type` | string | no |
| `metric` | string | no |
| `client_id` | string | no |
| `device_name` | string | yes |
| `device_form_factor` | string | yes |
| `device_os_name` | string | yes |
| `device_os_version` | string | yes |
| `device_os_build` | string | yes |
| `device_os_security_patch` | string | yes |
| `device_cpu_arch` | string | yes |
| `device_os_family` | string | yes |
| `device_chip_model` | string | yes |
| `device_gpu_model` | string | yes |
| `device_gpu_vram_bytes` | int64 | yes |
| `device_npu_model` | string | yes |
| `device_npu_vram_bytes` | int64 | yes |
| `device_ram_bytes` | int64 | yes |
| `device_battery_level` | int32 | yes |
| `device_power_state` | string | yes |
| `device_power_save_mode` | bool | yes |
| `device_android_cpuset` | string | yes |
| `device_android_cpu_affinity_list` | string | yes |
| `device_android_cpu_affinity_excludes_top_tier` | bool | yes |
| `device_apple_thermal_state_before` / `_after` | list&lt;string&gt; | yes |
| `device_apple_soc_temp_c_before` / `_after` | list&lt;f32&gt; | yes |
| `device_android_thermal_status_before` / `_after` | list&lt;string&gt; | yes |
| `device_android_thermal_headroom_before` / `_after` | list&lt;f32&gt; | yes |
| `device_android_thermal_sensors_before` / `_after` | list&lt;struct&gt; | yes |
| `device_linux_thermal_zones_before` / `_after` | list&lt;struct&gt; | yes |
| `device_hardware_readings` | string | yes |
| `device_os_throttling_readings` | string | yes |
| `readiness_gate_waits` | string | yes |
| `device_time_ms` | int64 | yes |
| `model_name` | string | yes |
| `model_quant` | string | yes |
| `model_params_total_millions` | int32 | yes |
| `model_params_active_millions` | int32 | yes |
| `model_descriptor` | string | yes |
| `model_descriptor_sha256` | string | yes |
| `model_vault_descriptor` | string | yes |
| `model_flags` | string | yes |
| `model_flags_sha256` | string | yes |
| `runtime_name` | string | yes |
| `runtime_version` | string | yes |
| `runtime_descriptor` | string | yes |
| `runtime_descriptor_sha256` | string | yes |
| `runtime_flags` | string | yes |
| `runtime_flags_sha256` | string | yes |
| `runtime_cpu_variant` | string | yes |
| `runtime_speculative_enabled` | bool | yes |
| `benchmark_flags` | string | yes |
| `benchmark_flags_sha256` | string | yes |
| `requested_model_flags` | string | yes |
| `requested_model_flags_sha256` | string | yes |
| `requested_runtime_flags` | string | yes |
| `requested_runtime_flags_sha256` | string | yes |
| `requested_benchmark_flags` | string | yes |
| `requested_benchmark_flags_sha256` | string | yes |
| `benchmark_params` | string | yes |
| `benchmark_params_sha256` | string | yes |
| `client_version` | string | yes |
| `client_configuration` | string | yes |
| `client_extras` | string | yes |
| `value` | f32 | yes |
| `value_stddev` | f32 | yes |
| `unit` | string | no |
| `submitted_at` | timestamp_utc | no |
| `scored_at` | timestamp_utc | no |
| `score_runtime_version` | string | yes |
| `eval_metadata` | string | yes |
| `failed` | bool | yes |
| `failed_reason` | string | yes |
| `failure_source` | string | yes |
| `failure_retriable` | bool | yes |
| `failure_code` | string | yes |
| `rescored_from` | string | yes |
| `rerun_of` | string | yes |
| `run_submitted_at` | timestamp_utc | yes |

`value` and the device identity columns are nullable because a failure row
measures nothing ([Failure rows](#failure-rows)). `unit` stays required.

#### Per-benchmark parameter columns

| Column | Type | Used by |
|--------|------|---------|
| `parameter_prefill_tokens` | int32 | prefill_throughput, decode_throughput, end_to_end_latency, max_memory_usage |
| `parameter_decode_tokens` | int32 | decode_throughput, end_to_end_latency, vl_throughput, vl_max_memory (null when the entry sets none: one token), asr_throughput, asr_max_memory |
| `parameter_eval_id` | string | eval; vlm_eval's `parameter_lmms_task`; asr_eval's `parameter_asr_task` |
| `parameter_image_width` | int32 | vl_throughput, vl_max_memory, decision_latency and decision_max_memory (with images) |
| `parameter_image_height` | int32 | vl_throughput, vl_max_memory, decision_latency and decision_max_memory (with images) |
| `parameter_text_tokens` | int32 | vl_throughput, vl_max_memory, asr_throughput, asr_max_memory, decision_latency, decision_max_memory |
| `parameter_num_images` | int32 | vl_throughput, vl_max_memory, decision_latency, decision_max_memory |
| `parameter_audio_duration_ms` | int32 | asr_throughput, asr_max_memory |
| `parameter_audio_sample_rate_hz` | int32 | asr_throughput, asr_max_memory |
| `parameter_audio_channels` | int32 | asr_throughput, asr_max_memory |
| `parameter_draft_length` | int32 | vl_spec_decode |
| `parameter_dataset_subset` | string | vl_spec_decode |
| `parameter_batch_size` | int32 | prefill_throughput, decode_throughput, end_to_end_latency, vl_spec_decode, decision_latency, decision_max_memory |
| `parameter_temperature` | float64 | eval, vlm_eval, asr_eval, vl_spec_decode |
| `parameter_top_p` | float64 | eval, vlm_eval, asr_eval |
| `parameter_top_k` | int32 | eval, vlm_eval, asr_eval |
| `parameter_min_p` | float64 | eval, vlm_eval, asr_eval |
| `parameter_seed` | int64 | eval, vlm_eval, asr_eval |
| `parameter_presence_penalty` | float64 | vlm_eval |
| `parameter_repeat_penalty` | float64 | vlm_eval, asr_eval |
| `parameter_prompt_profile` | string | vlm_eval, asr_eval |
| `parameter_num_beams` | int32 | asr_eval |
| `parameter_beam_repetition_penalty` | float64 | asr_eval |
| `parameter_beam_length_penalty` | float64 | asr_eval |
| `parameter_questions` | int32 | decision_latency, decision_max_memory |

Parameter columns are **never namespaced by benchmark type**: one concept gets
one column wherever it appears, so a `GROUP BY parameter_prefill_tokens` spans
four types.

- `parameter_dataset_subset` is the catalog's `dataset.subset`, NULL for an
  unfiltered entry ([benchmarks.md §2.8.5](benchmarks.md#285-derived-metrics)).
- `parameter_batch_size` is the catalog's value, `1` when the entry omits it.
  NULL on rows written before the column existed, all of which ran at 1.
- The seven sampling columns are the catalog's values, NULL wherever the entry
  pinned nothing and the client's default applied. NULL means "unpinned", never
  a value: `parameter_temperature = 0` asked for greedy decoding, and `IS NULL`
  took the eval-id policy. The shipped eval entries now pin the `0.6` their
  earlier rows ran at unpinned, so group on the benchmark id, not the column, to
  span that boundary. `float64`, so `WHERE parameter_temperature = 0.6` matches
  the literal exactly.
- On a `vlm_eval` row a NULL sampling column is no client default: the entry
  left it at the greedy, neutral setting
  ([benchmarks.md §2.9](benchmarks.md#29-vlm-eval-accuracy)). The two penalty
  columns are NULL on every older row.
- `parameter_prompt_profile` is the prompt profile a `vlm_eval` entry names,
  as written (`internvl`): the model family whose VLMEvalKit prompts its
  samples were worded in. NULL where the entry names none, so every model got
  the dataset's own prompt, and on every older row. An `asr_eval` row always
  holds its profile (e.g. `minicpm_o`): the family whose request each clip became.
- An `asr_eval` row's decoding columns are the decoding it **ran**, not only
  what the entry pins: each knob the entry leaves unset holds its prompt
  profile's card value (a `minicpm_o` row's `parameter_repeat_penalty` is
  `1.02`, a `qwen25_omni` row's `parameter_top_k` is `1`, or `0` when the
  entry pins a temperature above `0`; a `gemma4` row's `parameter_temperature`,
  `parameter_top_p` and `parameter_top_k` are `1.0`, `0.95` and `64`), else the
  off value (`top_p` `1.0`, `min_p` `0.0`, `temperature` `0.0`), as pipette-plan-types'
  `AsrEvalBenchmark::effective_decoding` resolves them
  ([benchmarks.md](benchmarks.md#212-asr-eval-error-rate)). A beam search's
  sampling columns are NULL, as it samples nothing, and its unpinned beam
  penalties are the card's (repetition `1.2`, length `1.0`); a sampled row's
  three beam columns are NULL. Only
  `parameter_seed` stays NULL when unpinned, which is unseeded. A row whose
  profile mgmt has no card for holds only what the entry pins.
  `benchmark_params` still holds the entry's pinned fields alone, so a card
  value is never part of a benchmark's identity.
- `benchmark_params` holds the same parameters in one value: the catalog entry's
  `parameter_*` fields without the prefix, including those no column holds (an
  eval's `max_tokens`, and its `max_context` where the entry sets a context
  bound), as canonical JSON with the `benchmark_type` tag inside. `benchmark_params_sha256`
  is its hex sha256 by plan-types' `descriptor_digest`, so a client reproduces
  it. A key is absent wherever its column reads NULL, except an eval's
  `temperature`, which holds the eval-id rule's value. The corpus is not a
  parameter, so two `vl_spec_decode` entries that differ only in corpus share a
  sha; group by `benchmark_id` for that. A submission's declared
  `benchmark_params` is checked against the entry and not stored.

#### Per-benchmark observation columns

Measured workload facts: not parameters, not metrics. All nullable.

| Column | Type | Used by |
|--------|------|---------|
| `observation_vl_throughput_prefill_tokens` | int32 | vl_throughput |
| `observation_vl_throughput_image_tokens` | int32 | vl_throughput |
| `observation_asr_throughput_prefill_tokens` | int32 | asr_throughput |
| `observation_asr_throughput_audio_tokens` | int32 | asr_throughput |
| `observation_asr_context_sizing` | string | asr_throughput, asr_max_memory |
| `observation_asr_audio_tokens_source` | string | asr_throughput (asr_max_memory only if a client sends it) |
| `observation_asr_beyond_model_audio_limit` | bool | asr_throughput, asr_max_memory |
| `observation_max_swap_bytes` | int64 | all but eval |
| `observation_max_host_bytes` | int64 | all but eval |
| `observation_vl_spec_decode_turns` | int32 | vl_spec_decode |
| `observation_dataset_digest` | string | any type that serves a corpus (today: vl_spec_decode, vlm_eval, asr_eval) |
| `observation_dataset_digest_matched` | bool | any type that serves a corpus |
| `observation_output_digest` | string | any type that traverses a corpus (today: vl_spec_decode) |

**Naming rule.** An observation is namespaced by benchmark type when the fact
exists only for that type (`observation_vl_throughput_*`), and left bare when it
belongs to a mechanism several types share (`observation_max_*_bytes`, the
`observation_dataset_*` pair, `observation_output_digest`), so one query spans
every type that has it.

`observation_asr_context_sizing` and `observation_asr_audio_tokens_source` are
typed out of the submission's `client_extras` (which keeps them too), required at
intake on the types listed, and NULL on failure rows and every other type:

- **Compare an ASR peak only where `observation_asr_context_sizing = 'exact'`.**
  The context was sized from the audio tokens the runtime counted for this clip,
  so the KV cache holds the clip's audio and no more. An `upper_bound` row's
  context holds KV for audio the clip does not have, and a `pinned` row's is the
  plan's size: neither peak is the clip's own
  ([benchmarks.md §2.11](benchmarks.md#211-asr-peak-memory)).
- **`observation_asr_audio_tokens_source`** says how
  `observation_asr_throughput_audio_tokens` was counted: `calibrated` is the
  runtime's own count, marker-free; `measured` is the prompt with the clip less
  the same prompt without it, so it includes the audio markers.

`observation_asr_beyond_model_audio_limit` is typed out of `client_extras` the
same way and required at intake on both ASR types (a boolean; NULL on failure
rows and every other type):

- **`true` marks a speed or memory scenario, not a measurement of the model's
  documented use.** The clip is longer than the model's own documentation says
  it takes (Gemma 4: 30 s of audio). The row's timings and peak are what the
  runtime did with the whole clip, but its transcription quality is not
  established there, and the reference may give no count past the limit
  (Gemma 4 E2B and E4B cut the clip at 30 s). Keep such
  rows apart from the rest, or label them, when comparing models
  ([benchmarks.md §2.10](benchmarks.md#clips-longer-than-30-s)).

`observation_max_host_bytes` and `observation_max_swap_bytes` are the run's peak
resident memory and peak swap, copied onto every row of the submission. Read
them by these rules:

- **Never sum them.** The resident peak and the swap peak need not fall at the
  same instant. A non-zero swap term says the resident peak beside it was
  suppressed by reclaim, and roughly by how much.
- **`0` is a reading, NULL is none.** `observation_max_swap_bytes = 0` means
  the platform sampled swap and the run stayed resident. NULL means nothing
  sampled it: an `eval` run, a client that does not sample memory, or a run
  whose last read missed the process.
- **The observation is not the `max_host_usage` metric.** The metric is the
  measured run's alone, and on llama.cpp under Android and Linux it is the
  swap-aware peak, so it can read above the observation; the observation can
  read above the metric where a cell warms up first, since it covers the
  warm-up's process. Read the metric to compare peak-memory runs, and the
  observations to see what any run held and whether it swapped
  ([benchmarks.md §2.4](benchmarks.md#24-peak-memory-usage)).
- **torch-oai rows from earlier client builds** observed a cgroup peak that
  counts the page cache, so they read higher and are not comparable with newer
  rows; `client_version` tells them apart.

### `model_descriptor` / `runtime_descriptor`

The client's full model and runtime specifications, each a JSON string stored as
a `Utf8` column. The server treats each as **opaque** (partners define their own
runtimes and model formats) and only canonicalizes it: object keys sorted at
every level, insignificant whitespace stripped, so a pattern search over the
column is stable however the client ordered or spaced it. The scalar
`model_name`, `runtime_name` and `runtime_version` stay separate as cheap
grouping and display keys. Three exceptions read inside a descriptor: the model
parameter table ([below](#model-parameter-table)), the vault alias and the vault
label (both below).

`model_descriptor_sha256`, `runtime_descriptor_sha256`,
`benchmark_flags_sha256`, `model_flags_sha256` and `runtime_flags_sha256` are
the hex sha256 of the canonical string, computed mgmt-side, null when the value
is absent: a stable content id for grouping and joins. A descriptor's id is
taken without a vault source's `custom_label`
([plan-ingestion.md §4](plan-ingestion.md#4-the-server-mode-plan-format-summary)),
so a labelled descriptor and the same one unlabelled share an id; group a vault
model's rows by the id, not the string.

The recommended shape is a `pipette-plan-types` `Model` or `Runtime` variant,
which is the source of truth for the fields; a stored descriptor holds the
model's identity fields only, without the per-cell generation flags or an
`auth_token`.

**A synthetic failure** (a job the server retires with no client run) derives
its descriptors from the job body's `spec.model` and `spec.runtime`,
canonicalized the same way, with every `auth_token` omitted. Its scalar grouping
columns are null. These rows are **not reliably joinable to client-submitted
rows on descriptor identity**: the server canonicalizes the raw spec while a
client round-trips it through a typed model, dropping fields its schema does not
describe ([plan-ingestion.md §9](plan-ingestion.md#9-plan-lifecycle)).

**A vault model is recorded under its public alias.** When every vault file the
reported descriptor names has a `huggingface` origin, and the files of one
source come from one repository at one commit, the scorer stores the
HuggingFace descriptor of the same model in `model_descriptor` (pinning the
origin's commit as `revision`, with no `sha256`) and keeps the reported
descriptor, canonicalized, in `model_vault_descriptor`. A vault run and a
HuggingFace run at the same commit therefore share `model_descriptor_sha256`.
On every other row `model_vault_descriptor` is null. The alias's coordinates
come from the vault records, which only mgmt writes
([vault.md](vault.md)).

**A vault source is recorded with its label.** A vault source that arrives
without a `custom_label` is stored with the `name` its records share, if each is
an upload of the source's `principal_id`, in both descriptors. A label that
arrives is stored as it is. Every source in `model_vault_descriptor` is
unlabelled. Rows stored before the scorer filled the label are given one by
[`fix-vault-labels`](cli.md#pipette-mgmt-fix-vault-labels).

**Both read only the records the job names.** A descriptor is the device's
text, so when it names a vault resource that the body of the job it ran (a
copy's `rescored_from`, or a `replace_model` copy's own job) does not, the
scorer reads no record for that
submission: its rows take neither a label nor an alias, and keep the
descriptors as reported. A job with no stored source, such as a
`requeue-eval` copy, is judged by the first job up its `rescored_from` chain
that has one; a source that is not JSON, or a chain that ends or loops first,
names none. `fix-vault-labels` obeys the same rule per descriptor, starting
from the row's `rescored_from` or `job_id`.

### `benchmark_flags`

The harness configuration a run executed under: readiness gating, request
timeouts, loop detection. Canonical JSON beside the descriptors, with
`benchmark_flags_sha256`. Opaque, so a partner may carry its own harness's
settings under its own keys.

It is separate from `runtime_flags`: `runtime_flags` is what the *runtime* was
configured with, and every field of it changes the number measured.
`benchmark_flags` is what the *harness around* it did, which changes how far the
number can be trusted.

**Readiness resolved, timeouts as authored.** A client submits the readiness
block it *ran with*, never the one it was given. A client that ran ungated
because something waived the thermal criterion submits `"skip_thermal": true`,
not `null`; a client that pinned no readiness deadline submits its platform
default. A claim's `spec.benchmark_flags.readiness` may carry `max_wait_secs`
and `skip_thermal`, and a host may waive or default either, so this column is
the only record of what the run applied. Submit `http_timeout_seconds` and
`attempt_timeout_seconds` exactly as the plan specifies them. Omit each timeout
that the plan does not specify. Thus runs with client defaults remain in the
same `benchmark_flags_sha256` group as older rows.

A field a client has no notion of is absent, never "unset". A client with
nothing to report omits the field; a **top-level** empty object is stored as
NULL, so "nothing reported" has one spelling and one grouping bucket. A
*nested* empty object is a different claim and is stored as sent. A missing
`readiness` block means the cell does not gate (evals and peak-memory never
wait on the device).

**Why it matters.** Two submissions of one cell can differ by several percent
because one waited for the device to cool. Grouping on `benchmark_flags_sha256`
makes "compare only runs measured the same way" a join key.

The recommended shape is the cell's `pipette-plan-types` `BenchmarkFlags`, minus
the `runtime_type` / `model_type` / `benchmark_type` axis keys, with the
readiness block resolved:

```
{"readiness":{"max_wait_secs":300,"skip_thermal":false}}
{"http_timeout_seconds":1800,"readiness":{"max_wait_secs":300,"skip_thermal":true}}
{"doomloop":{"max_repeats":12,"window":40}}
```

### `model_flags` / `runtime_flags`

The model-generation and runtime-load configuration a run used:
`enable_thinking` and friends on one side, thread count, GPU layers and context
size on the other. Opaque, canonicalized, and hashed into `model_flags_sha256` /
`runtime_flags_sha256`, like the descriptors, with one difference:
canonicalization is **conditional on the value parsing as JSON**, because a
plain string (`--n-gpu-layers 999`) is a valid report too.

- A value that parses as JSON is stored canonical and hashed from that form.
- A value that does not parse is stored trimmed and otherwise verbatim, and
  hashed as-is.

A top-level empty object is stored as NULL, as for
[`benchmark_flags`](#benchmark_flags). Canonical JSON makes
`runtime_flags_sha256` a join key; a plain string groups only with a
byte-identical string. Rows written before these rules are brought up to date by
[`fix-canonical`](cli.md#pipette-mgmt-fix-canonical).

### `requested_model_flags` / `requested_runtime_flags` / `requested_benchmark_flags`

The flag groups the job **asked for**, beside the groups the run **executed
with**. Each holds one authored group from the job's `spec`, canonical as for
[`model_flags`](#model_flags--runtime_flags), with a `requested_*_flags_sha256`.
A group authored as a plain string takes the plain-string path, so both sides
compare byte for byte. Every `auth_token` is dropped at every depth.

**Server-stamped only**, from the lease the server issued, at the moment it
accepts the result; a client cannot supply them. That is what lets a reader
trust the column. score-eval reads `enable_thinking` back from
`requested_model_flags` and forwards it to the
[scoring service](scoring-service.md#post-score), not the client's report.

**NULL means "no request recorded", never "an empty request".** Four cases:

- an ad-hoc submission answers no job;
- a held submission binds no claim ([storage.md §4.1](storage.md#41-unverified-submissions)), and a later promotion does not fill
  the columns;
- the `spec` names no flags for that axis;
- a failure whose claim's `spec` the server could not read when it accepted it
  (a success is refused instead, see [httpapi.md §2.7.3](httpapi.md#273-errors)).
  The row looks like the third case; the server logs a warning for the `job_id`.

A synthetic failure reads the authored `spec` directly, so the fourth case
cannot reach it.

**The requested and the effective form differ by design.** An authored group
carries a `benchmark_type` / `runtime_type` / `model_type` discriminant that a
client strips, and a client resolves defaults the plan left unset (`skip_thermal`
`null` authored, true or false executed). The pair separates a mis-authored
plan, a silently resolved default and a stripped discriminant, which look the
same in one column. Group on `requested_*_flags_sha256` for runs asked for the
same setup, on the effective `_sha256` for runs that applied it.

### `client_configuration`

The environment the client forwarded into every runtime process it spawned,
from a `--config` file entry for that runtime type. It is resolved client-side
and appears in no plan, so the row is its only record: a knob like
`GGML_CUDA_ENABLE_UNIFIED_MEMORY=0` moves one box's numbers while every other
field stays byte-identical.

```
{"envs":["CUDA_DEVICE_ORDER","CUDA_VISIBLE_DEVICES","GGML_CUDA_ENABLE_UNIFIED_MEMORY=0"]}
```

Forwards are carried **by name only**, except in the `GGML_*` namespace, which
keeps `NAME=VALUE`: ggml's tuning knobs are part of the measurement, and any
other value could be a credential. The server does not parse the split.

**A measurement condition, not part of the cell**: it enters no cell identity,
dedup key or job-matching key. Stored exactly as sent, neither canonicalized nor
hashed, so a top-level empty object is stored rather than collapsed. NULL when
the client had no entry for the runtime it ran (every client without a
`--config` file and every mobile client). Unverifiable: the value is whatever
the client says.

### `client_version`

The version of the client build that ran the benchmark (the harness), stored
verbatim, NULL when not reported. It is not `runtime_version`: the harness
decides how to warm up, how many repetitions to time and how to gate, and those
change the number while every runtime and model coordinate stays fixed. Without
it a harness change looks like a device regression. Opaque: never parsed or
ordered. Unverifiable: a grouping key, not an authentication signal.

### `client_extras`

Whatever a client reports that no other field names, as a JSON object in a
string, stored exactly as sent on failure rows and measured rows alike, NULL
when absent. Neither canonicalized nor hashed; nothing groups, matches, dedups or
scores on it. A key that turns out to matter becomes a field of its own: the
ASR types' `asr_context_sizing`, `asr_audio_tokens_source` and
`asr_beyond_model_audio_limit` are read at intake and stored again as typed
observation columns (see
[Per-benchmark observation columns](#per-benchmark-observation-columns)). A
retriable failure writes no row, so its extras are not kept.

### `device_time_ms`

The milliseconds the device spent on the claimed job, counted by the client on
a monotonic clock from the claim to the moment the result or failure is ready
to submit. For a phone run driven by pipette-ios-proxy, the clock starts at app
launch. Stored as sent (`Int64`) on failure and measured rows, NULL when absent
and in files written before the column. A measurement condition: part of no cell
identity, dedup key or match, and no score uses it.

### `device_hardware_readings` / `device_os_throttling_readings` / `readiness_gate_waits`

Device telemetry as each OS reports it: what the sensors read, what the OS or
firmware said about its own throttling, and what the client's readiness gate
reported before each rep. Each is a JSON array in a string, NULL when absent and
on every failure row.

Opaque: neither canonicalized nor hashed, and part of no cell identity, dedup
key, match or partition. Nothing in the server reads inside an element, so a new
platform or key needs no server change. The shape a client sends is
[client-integration.md §12](client-integration.md#12-device-telemetry).

These three replaced twelve per-platform `_before` / `_after` pairs, because:

- every new OS was a schema change in plan-types, on the wire and in the
  warehouse, in two repositories;
- the clients' translation lost what the OS said: temperatures rounded to whole
  degrees, only the hottest Apple die sensor kept, Android's `BCL_*` sensors and
  the Linux zone number dropped, and a code with no name cost the whole series;
- the state fields were enums on the server too, so a token a newer client sent
  was a `400`;
- the gates read more than anyone stored: the macOS thermal pressure level, the
  Pi 5 firmware throttle bits, the Windows zones and GPU temperature, the iOS
  temperature estimate, and how long each rep waited;
- nothing in mgmt reads them: the scorer copies them into the row for analysts,
  so a shape the server imposes buys it nothing.

The benchmark flag `readiness` configures the gate; `readiness_gate_waits` is
what the gate did with it.

Open: rows carry vendor codes, so a query that wants names needs the vendor's
table, and a warehouse view that decodes the common ones would keep that out of
every query. Outside Windows, the gates' CPU and GPU load readings exist only
inside their `observed` lines; if they matter beyond the gate, each becomes a
hardware reading under its own facility key.

A value that is not a JSON array is dropped at ingest, so its column reads
NULL. One over 128 KiB (8 KiB for `readiness_gate_waits`) keeps its last whole
elements that fit. So every stored value parses as a JSON array, and each
element is as sent. The end is kept because heat builds over a run, and every
element names its rep, so what is left still says which reps it covers.
`vl_spec_decode` gates before every sample, so its `readiness_gate_waits`
routinely exceeds 8 KiB and keeps only its last waits.

### Legacy thermal columns

The twelve `device_*_thermal_*`, `device_apple_soc_temp_c_*` and
`device_linux_thermal_zones_*` columns are **legacy**, written only while a
client still sends them. The iOS app sends the three fields above; the CLI sends
`readiness_gate_waits` everywhere and the readings on Windows. The CLI
elsewhere, and the Android app, still send the twelve per-platform thermal
fields. mgmt keeps accepting them until those clients post the three fields and
the warehouse shows no `client_version` still sending them; the columns stay for
the history. The columns are a reported condition, not a controlled axis,
recorded verbatim to each vendor's API with **no cross-platform mapping**. A row
populates only its platform's families (`device_os_name` tells which).

Each family is a `_before` / `_after` pair bracketing each measured repetition:
`_before` the moment the readiness gate clears, `_after` when the rep's timed
work completes. The scalar families hold one element per repetition; the
sensor and zone families flatten every (iteration, sensor) pair into one list.
**A null list means the family was not captured; an empty list means it was
captured and the source reported nothing.** The two round-trip distinctly. No
"worst" value is stored: derive it from the series.

| Field family | Type | Notes |
|---|---|---|
| `device_apple_thermal_state_*` | `List<string>` | Apple `ProcessInfo.ThermalState`: `nominal`, `fair`, `serious`, `critical` (coolest to hottest). Every Apple OS |
| `device_apple_soc_temp_c_*` | `List<f32>` | Apple SoC die temperature in whole °C, from the hottest private IOHID `PMU tdie*` sensor. iOS (`PIPETTE_PRIVATE_THERMAL` builds) and macOS; null elsewhere or when unreadable |
| `device_android_thermal_status_*` | `List<string>` | `PowerManager.getCurrentThermalStatus()` (API 29+) |
| `device_android_thermal_headroom_*` | `List<f32>` | `getThermalHeadroom()` (API 30+): fraction of the thermal envelope in use, `1.0` at the `SEVERE` threshold, may exceed it; higher is worse |
| `device_android_thermal_sensors_*` | `List<Struct>` | Android thermal-HAL per-sensor readings (privileged) |
| `device_linux_thermal_zones_*` | `List<Struct>` | Linux `/sys/class/thermal` per-zone readings |

Both Android enums (`AndroidThermalStatus` for the device, `AndroidThrottlingSeverity`
per sensor) have the levels `none`, `light`, `moderate`, `severe`, `critical`,
`emergency`, `shutdown`, but are distinct upstream types with no mapping
between them, nor to Apple's: Android `critical` is not Apple `critical`.

`device_android_thermal_sensors_*` element:

| Field | Type | Notes |
|---|---|---|
| `iteration` | int32 | Zero-based measured repetition |
| `type` | string | Lowercased Android `TemperatureType` (`cpu`, `gpu`, `battery`, `skin`, `soc`, …; `unknown` when unmapped). The `bcl_*` sensors are excluded: their value is not °C |
| `name` | string | Vendor sensor name, e.g. `cpu-big` |
| `celsius` | int32 | Whole °C, as reported |
| `throttling_status` | string | Per-sensor `AndroidThrottlingSeverity` |

`device_linux_thermal_zones_*` element:

| Field | Type | Notes |
|---|---|---|
| `iteration` | int32 | Zero-based measured repetition |
| `type` | string | sysfs zone `type`, e.g. `x86_pkg_temp`, `acpitz`, `cpu-thermal` |
| `celsius` | int32 | Whole °C, converted from milli-°C |

Temperatures are stored as reported, with no range check. Caveats when reading
them: a device whose OEM never wired up thermal reporting reads `nominal` /
`none` throughout, indistinguishable from a cool run; the device-level signals
cover the whole device, other apps included; and headroom reads null where the
device does not support it. A scalar series is all-or-nothing, because its index
is the iteration: one rep that failed to read (a headroom `NaN`) leaves the
whole series null. Apple state and Android status are each OS's own advisory
band, not the hottest sensor; derive a temperature maximum from the sensor or
zone arrays.

### `rescored_from`

The `job_id` whose recorded completions this row's job copies to score again,
written by a campaign recalculation
([plan-ingestion.md](plan-ingestion.md#carrying-a-campaigns-jobs-over)) and by
[`requeue-eval`](cli.md#pipette-mgmt-requeue-eval). No device ran the new job,
so its device, model and runtime columns repeat the named job's, and so do its
`requested_*_flags`, except on copies `requeue-eval` wrote before it carried
them. A revision's `replace_model` writes such a copy too, of a run of any
benchmark, whose model columns name the model of the new cell; its record keeps
the model the device reported in `replaced_model_descriptor`
([plan-ingestion.md](plan-ingestion.md#carrying-a-campaigns-jobs-over)). It names
one level up: re-scoring A gives B pointing at A, and re-scoring B gives C
pointing at B. Server-stamped. NULL on every row a device ran, and on copies
written before the column existed.

### `rerun_of`

The `job_id` this row's job runs again, on a job a campaign re-run minted
([plan-ingestion.md](plan-ingestion.md#carrying-a-campaigns-jobs-over)). A device
ran the new job, so it is a run of its own, with `rescored_from` NULL. A
re-run's `fail` mints a job too, which no device runs: its failure rows, with
`failure_source` `marked`, name the job whose cell it marks failed. It names
one level up. The scorer reads it from the `rerun_of` map of the plans that
link the job, so a client cannot supply it. NULL on every other row, and on
rows scored before the column existed.

### `run_submitted_at`

The time that a device submitted the run that this row scores. On a row that is
not a copy it equals `submitted_at`, failures included. A copy
([`rescored_from`](#rescored_from)) is filed under the day it was written,
because the warehouse refuses writes to an old day, so its `submitted_at` is the
time of the re-score and `run_submitted_at` the time of the device run, even
through a copy of a copy. Server-stamped. NULL on:

- rows written before the column existed, copies included
- a copy that the server staged before copies carried the time, and that the
  scorer took after
- a copy whose chain of copies reaches a record that is gone or is not a
  success

A copy that `requeue-eval` wrote before `rescored_from` existed names no source,
so it reads as a device run: a newer copy of it gets the older copy's time, not
the device run's.

To place a row on the day of its run, use
`COALESCE(run_submitted_at, submitted_at)`. That gives the re-score day on a copy
with a NULL `run_submitted_at`, and the wrong day on a newer copy of a
`requeue-eval` copy that names no source. To place either, follow its
`rescored_from` chain to the row of the device run.

### Failure rows

A failed job holds a row per metric too. The scorer resolves the metrics the
job's benchmark **intended** to produce, writes one row for each, and leaves
`value` NULL. So "how often does this cell fail?" is the same group-by as "how
fast is this cell?":

```sql
SELECT client_id, benchmark_id, failure_source, count(DISTINCT job_id) AS failures
FROM read_parquet('warehouse/results/**/*.parquet', union_by_name = true)
WHERE failed IS TRUE
GROUP BY 1, 2, 3;
```

**Count distinct `job_id`, never rows.** One failure holds as many rows as its
benchmark has intended metrics: six for `vl_spec_decode` (nine when the
client resolved speculation on before failing), three for `vl_throughput` and
`asr_throughput`, two for `prefill_throughput`, `vlm_eval` and a
`decision_latency` entry with `parameter_batch_size` above 1, one for the rest. `count(*)` inflates by a factor that
changes with the type. `count(DISTINCT job_id)` also absorbs the append-only
duplicates. A re-scored copy is a new `job_id` for the same device run, so to
count runs keep `rescored_from IS NULL`; a re-run is a run of its own
([`rerun_of`](#rerun_of)). Add `metric` to the `GROUP BY` for a per-metric
breakdown, still counting distinct `job_id`. For rows written before the
`job_id` column, count `DISTINCT regexp_replace(result_id, '_[0-9]+$', '')`.

| Column | Type | Meaning |
|---|---|---|
| `failed` | boolean | `true` on a failure row, `false` on a measured row. NULL in a file written before the column existed |
| `failed_reason` | string | The client's `failure_reason`, the message the server wrote when it retired the job, or the reason a campaign re-run's `fail` gave. NULL on a measured row |
| `failure_source` | string | Which pass produced the failure: `client`, `expired`, `all_clients_denied`, `unmatchable`, `lease_lost`, `marked` for a job a campaign re-run marked failed, or `smaller_run_failed` for a queued job failed after a smaller run of its family failed ([queue.md](queue.md#client-reported-failure)). NULL on a measured row. A body stored before the field existed resolves from its `client_id`: the reserved `"system"` id reads NULL, any other reads `client` |
| `failure_retriable` | boolean | The client's `retriable` flag. `false` on every synthetic `"system"` failure. NULL on a measured row |
| `failure_code` | string | The client's `failure_code`, `unspecified` when it sent none. On an `all_clients_denied` failure, the code most of the clients' denials name (`unspecified` if none names one); on a `smaller_run_failed` failure, the smaller run's code; `unspecified` on every other synthetic `"system"` failure. NULL on a measured row and on rows written before the column |

**Read the flag as `failed IS TRUE` / `failed IS NOT TRUE`.** Rows written
before the column read NULL, so `failed = false` and `failed != true` drop them
all.

**Every pre-existing query must add `WHERE failed IS NOT TRUE`.** `avg`, `min`,
`max`, `sum` and `count(value)` ignore NULL and stay correct; `count(*)`,
`count(result_id)` and any per-cell row tally count the failure row and inflate
silently. The mixed query ("mean throughput, and how many results back it") is
the trap.

On a failure row, `value` and the six device-identity columns (`device_name`,
`device_form_factor`, `device_os_name`, `device_os_version`,
`device_chip_model`, `device_ram_bytes`) are NULL: a client-reported failure
sends no device fields, and no device ran a synthetic one. `benchmark_flags`,
`value_stddev` and `score_runtime_version` are NULL too. The `requested_*_flags`
are populated from the authored `spec`. `unit` stays required: resolving the
intended metric resolves its unit.

**No partition needs a rewrite for nullable columns.** The reader resolves each
column by name and type, never by the file's nullability flag. A column may
widen from required to nullable, never narrow back.

#### Which failures reach the warehouse

The day the body was **submitted** addresses a failure row, as it does a
measured row, so a body scored long after the fact targets an old day partition.
The backend closes a partition to writes once its data passes
`warehouse_lock_age_secs` (72 hours by default), at 24-hour granularity, counted
from midnight UTC of the partition's day. The default therefore leaves three day
partitions open: today and the two days before.

`process-submissions` records a failure only while its partition is open. Past
that it archives the body to `processed/` unrecorded and reports the count in
the run summary. A refused write would abort the whole chunk before any body is
marked processed, so one late body would stall every later run. Two
consequences:

- **The failure table starts at deployment.** Failure counts are not comparable
  across the window that held when the column shipped.
- **A held submission promoted late is archived, not recorded**: `unverified
  promote` re-stages through `incoming/`, and the same window applies.

### Model parameter table

The model parameter table maps normalized model names to parameter counts in
millions. It is the model-params rows ([storage.md §3.5](storage.md#35-model-params)). A row holds a `total`
and an `active` count: equal for a dense model, apart for MoE and
selective-activation models (`LFM2-8B-A1B`: 8340 total, 1500 active).
`total` stands in for the memory of the weights, and `active` for prefill and
decode throughput. For a vision-language model, `total` includes the language
model, the vision encoder and any projectors, and `active` is the text-token
decode path.

Keys are normalized: no `org/` prefix, no `:file.gguf` suffix, no `-GGUF`
suffix, no quant tag, and no quantizer marker (`-UD`, `-i1`, `.i1`).

**A row's counts resolve from its descriptors and nothing else.** The names
the parsed `Model` gives its weights are looked up, most specific first; a
**vault** model names its resource id (`vault_0195…`), so add its row under that
id. A row with a `model_vault_descriptor` also resolves under the public alias.
`model_name` is **not** consulted: a client may set it to anything, so a hit on
it proves only that two strings agreed. A descriptor this server cannot parse
resolves to nothing. `fix-model-param` applies the same rule, so a row carrying
only a `model_name` is not repairable.

An unresolved model takes the client's `model_params_*` values, NULL if it sent
none. That fallback is reported: in the `process-submissions` summary, by
`pipette-mgmt models unresolved` across the warehouse, and by `pipette-mgmt
models resolve` for names before any row exists
([cli.md](cli.md#pipette-mgmt-models-resolveunresolvedimport)).

### Per-run metadata: `eval_metadata`

Per-run context about an eval submission that does not fit on the metric axis,
as a JSON `{key: value}` object, denormalized onto every row of the submission.
Today it holds the count of samples whose `stop_reason` is `failure`, and only
when there is one:

```json
{"samples_failed": 3}
```

An `asr_eval` row carries the scorer's `samples_excluded` (the samples the
Open ASR Leaderboard's row filter left out), and `error_unit` where mgmt does
not know the task. There is no incomplete `asr_eval` row: a run is scored
only with an answer to every sample, and a partial one writes nothing.

```json
{"samples_excluded": 3}
```

A new key needs no schema change. NULL on non-eval rows and in older files.
Consumers that want accuracy over the samples that could be evaluated compute it
from `samples_failed`; see [scoring-service.md](scoring-service.md).

### Served dataset provenance

`vl_spec_decode`, `vlm_eval` and `asr_eval` benchmarks serve a corpus the
client downloads ([benchmarks.md §2.8.1](benchmarks.md#281-the-dataset-object),
[§2.9](benchmarks.md#the-samples-a-device-runs-the-corpus)).

- `observation_dataset_digest`: the sha256 of the corpus tar the client
  verified.
- `observation_dataset_digest_matched`: whether that equalled the digest the
  catalog pins. **For `vl_spec_decode` a mismatch is recorded, not rejected**;
  a `vlm_eval` or `asr_eval` body that reports another corpus is refused, so
  their scored rows always match.

So **a query that compares results across devices must filter it**:

```sql
SELECT client_id, value
FROM read_parquet('warehouse/results/**/*.parquet', union_by_name = true)
WHERE benchmark_id = 'vl_spec_decode_mmspec_test_gqa_k8'
  AND metric = 'accept_length'
  AND observation_dataset_digest_matched IS NOT FALSE;
```

`IS NOT FALSE`, not `IS TRUE`: NULL means the client reported no digest, and
excluding it drops every row from a client that predates the column.

### Schema evolution

Schema evolution is forward-compatible for nullable columns: an older file may
omit a newly added nullable column, and readers treat it as `null`. It is
**not** backward-compatible, and nothing refuses the mismatch: the writers
(`write_partition`, and the S3 store's tail rewrite) read a partition's tail
part through the image's own schema, so a column that image does not know (one
added later, or one removed or renamed since) is dropped silently when the tail
part is rewritten. A part never rewritten keeps it, and a `union_by_name` read
still shows it.

The schema is one for every benchmark type, so a deploy that adds columns is
**roll forward only** once it has scored anything: every file it appends to,
whatever the type, gains the new columns. An older image appends to such a file
without error but strips the new columns from the tail part it rewrites, and it
cannot read a partition holding a benchmark type it does not know (for the ASR
types, `asr_throughput` or `asr_max_memory`). Rolling back past such a deploy
means migrating or deleting those files first.

The ASR columns shipped under their current names. Before they merged,
`observation_asr_throughput_prefill_tokens` was called
`observation_asr_throughput_prompt_tokens` for a while. Only local development
workspaces ran that build, and no shared warehouse did, so no file holds the
earlier name and there is nothing to migrate. A file that does hold it loses
that column when its part is rewritten, like any other renamed column.

## 2. Eval sample results contract

For eval benchmarks, the scorer writes per-sample results beside the warehouse
metrics: the prompt served, the completion produced, and whether it was scored
correct, one row per sample.

`warehouse/eval_sample_results/{job_id}.parquet`

Each file is a self-contained Parquet dataset written once per scored eval job.
The keyspace is flat: `job_id` is globally unique, and both readers
(`pipette-mgmt` and `pipette-duckdb`) resolve a path from `job_id` directly.
Only `process-submissions` writes it.

The invariant is **at most one file per `job_id`**. A retry writes a new file
and atomically replaces the old one. Both the warehouse write and this write
must succeed before the submission moves to `processed/`.

### Parquet schema

| Column | Type | Nullable | Description |
|--------|------|----------|-------------|
| `id` | string | no | Sample ID (matches `completions[].id` in the submission and `samples[].id` from the evals server) |
| `messages` | string | no | JSON-encoded prompt messages array |
| `completion` | string | no | Model-generated text from the submission |
| `is_correct` | boolean | no | Whether the evals server scored this sample as correct |
| `failed` | boolean | yes | `true` if the client-side runtime crashed mid-completion for this sample. Derived from `stop_reason == failure`. Nullable so older files read back as `false` |
| `failed_reason` | string | yes | Description of the failure when known. `null` for `failed = false` rows |
| `stop_reason` | string | yes | Canonical stop reason: `eos` \| `truncated` \| `doom_loop` \| `failure` \| `unknown`. `null` = never labelled (distinct from `unknown`). The sole source of truth for failure. See the [canonical enum](scoring-service.md#per-sample-stop_reason-canonical) |
| `stop_reason_source` | string | yes | Provenance of `stop_reason`: `recorded` (the client sent it) \| `derived` (reconstructed later). `null` when `stop_reason` is `null` |
| `stop_detail` | string | yes | The raw signal behind `stop_reason`: crash detail for `failure`, the unclassified `stop_type` for `unknown`, the trigger for `doom_loop`. `null` when unreported |
| `completion_tokens` | int64 | yes | Output token count for the sample. Pairs with `stop_reason` to separate `eos` (< cap) from `truncated` (== cap, or < cap when the entry's `parameter_max_context` stopped the sample). `null` when unreported |
| `measures` | string | yes | JSON of the scorer's per-sample measurement: an `asr_eval` sample's share of the alignment, sum-safe over a job's rows (a scored unit's owner carries the counts and normalized `reference` / `hypothesis`, an Earnings22 call's other chunks only `{"unit"}`; see [scoring-service.md](scoring-service.md#post-score)). `null` for the accuracy evals and in older files |
| `chat_template_kwargs` | string | yes | JSON of the sample's chat-template arguments as the scorer returned them (an `asr_eval` Voxtral sample's `transcription` mode and `language`), so the row shows the templating request. `null` for a sample served without any, and in older files |

`messages` is the serialized messages array of the evals server's samples
endpoint, `[{"role": "user", "content": "..."}]`; MCQ evals have one user
message, tool-calling evals a system message and a user message. A `vlm_eval`
row keeps each message's `text` parts and drops its `image_url` parts, whose
base64 images are too large to store; an `asr_eval` row keeps its
`input_audio` parts in place with their `data` emptied, so a stored sample
still shows whether the prompt came before or after its clip. How the scorer
joins prompts, completions and scored samples is
[scoring-service.md](scoring-service.md).

