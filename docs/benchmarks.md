# Benchmarks

Each benchmark is a single entry in the catalog identified by a `benchmark_id`
that encodes the type and its parameters (e.g. `prefill_throughput_256`,
`decode_throughput_128_256`, `eval_ifstruct_release_v1_0`,
`vl_throughput_384x512_32_128`). The server loads benchmark TOML files from
`{data_dir}/benchmarks/{benchmark_id}.toml`: one file per entry, loaded at
startup. Clients discover benchmarks via the API and submit their measured
values.

The benchmark catalog is public. Anyone can browse it without authentication,
except for [organization-private entries](#11-private-benchmarks) and the
[built-in session entry](#215-session). Submitting results requires an
approved client. See [authentication.md §4](authentication.md#4-access-matrix)
for the access rules.

See [`examples/benchmarks/`](../examples/benchmarks/) for ready-to-use TOML files.
The ASR entries are not among them: they live in the deployment's catalog
([§2.10](#the-deployments-ladder)).

## 1. Overview

| Type | Model type | What it measures |
|------|-----------|------------------|
| [Prefill Throughput](#21-prefill-throughput) | Text | How fast the model processes the input context (time to first token) |
| [Decode Throughput](#22-decode-throughput) | Text | How fast the model generates output tokens after prefill |
| [End-to-End Latency](#23-end-to-end-latency) | Text | Total time from prompt submission to last generated token |
| [Peak Memory Usage](#24-peak-memory-usage) | Text | Peak host, GPU, and NPU memory consumed during inference |
| [Eval (Accuracy)](#25-eval-accuracy) | Text | Model accuracy on a question-answering benchmark |
| [VL Throughput](#26-vl-throughput) | Vision-Language | Prefill, decode, and end-to-end timing for image + text input |
| [VL Peak Memory](#27-vl-peak-memory) | Vision-Language | Peak host, GPU, and NPU memory for an image + text workload |
| [VL Speculative Decoding](#28-vl-speculative-decoding) | Vision-Language | One VL model decoding a real image + text corpus, speculation on or off; accept length and throughput per row |
| [VLM Eval (Accuracy)](#29-vlm-eval-accuracy) | Vision-Language | Model accuracy on a multimodal question-answering benchmark |
| [ASR Throughput](#210-asr-throughput) | Audio-Language | Prefill, decode, and end-to-end timing for one audio clip + optional text + the model's transcription prompt |
| [ASR Peak Memory](#211-asr-peak-memory) | Audio-Language | Peak host, GPU, and NPU memory for one audio clip + optional text |
| [ASR Eval (Error Rate)](#212-asr-eval-error-rate) | Audio | Transcription word error rate on an Open ASR Leaderboard (English) or FLEURS test set |
| [Decision Latency](#213-decision-latency) | Decision | Wall time of one request to a decision model: typed questions over a state, answered with no generated token |
| [Decision Peak Memory](#214-decision-peak-memory) | Decision | Peak host, GPU, and NPU memory for the decision latency workload |
| [Session](#215-session) | None | How long a user held exclusive remote access to one device |

**Text** benchmarks (2.1–2.4) use synthetic text-only prompts.
**VL** benchmarks (2.6–2.7) use a synthetic image alongside a text prompt and
require a model with a vision encoder.
**Eval** (2.5) applies to any model type: the server provides the prompts.
**VL Speculative Decoding** (2.8) requires a vision-language model with a
vision encoder, and a drafter to run with speculation on. Its workload is a real
image + text corpus the client downloads from mgmt, served only while its
upstream still backs the pin (see [dataset-delivery.md](dataset-delivery.md)).
**VLM Eval** (2.9) applies to any vision-language model: like text Eval, the
server provides the prompts (including images), and scoring happens
server-side.
**ASR Eval** (2.12) applies to any audio-input model: the server provides each
clip as a request in the model family's own shape, in a corpus the client
downloads, and scoring happens server-side. Its entries are org-private.

**ASR** benchmarks (2.10–2.11) use a synthetic audio clip of a set length and
format (see [The input clip](#the-input-clip)) and require a model with an audio
encoder.
**Decision** benchmarks (2.13–2.14) send a synthetic state (text, images, or
both) to a decision model and generate no token.
**Session** (2.15) runs no model and no runtime. A plan cannot name it.

### 1.1. Private benchmarks

An organization may keep benchmarks **of its own**, in addition to the public
catalog. They live in the organization's own keyspace,
`org-benchmarks/{org_id}/{benchmark_id}.toml`
([storage.md §3](storage.md#3-metadata-contract)), and each file is exactly the
shape of a public entry: the path says whose it is, the body says nothing about
it.

```toml
# org-benchmarks/org_0195c3e2-a4f3-7b8c-9d1e-2f3a4b5c6d7e/eval_acme_internal_v3.toml
benchmark_type = "eval"
parameter_eval_id = "acme_internal"
parameter_dataset_name = "v3"
parameter_max_tokens = 4096
```

**Who is served them, and how it is curated.** A request signed by a principal
of the organization is served its entries beside the public catalog, read on
each request; to everyone else they do not exist
([httpapi.md §2.5](httpapi.md#25-get-benchmarks),
[§2.6](httpapi.md#26-get-benchmarksbenchmark_id)). The organization's
administrators curate them over HTTP or in the app, and the host with
`pipette-mgmt orgs benchmarks` ([cli.md](cli.md));
[Organizations: Private benchmarks](api/orgs.md#private-benchmarks) has the
routes, and [`put_org_benchmark`](api/orgs/put_org_benchmark.md) the write
refusals. An entry planted behind the routes' back under a public id is dropped
with a warning, and an id two organizations hold resolves to neither
server-side.

**Its work runs like a public benchmark's.** Every surface that resolves a
`benchmark_id` reads the keyspace, scoped to who is asking:

- **Plans.** A job may name a private id when the user filing the plan belongs
  to the organization. A user holding `submit_any_plans`, and the `campaigns`
  commands on the host, reach every organization's. Anyone else is refused exactly as for an unknown id
  ([plan-ingestion.md §6.2](plan-ingestion.md#62-ingestion-time)). The id
  does not have to start with its type: a plan's `runtime_flags`,
  `model_flags` and `benchmark_flags` select the cell by its definition's
  `benchmark_type` ([plan-ingestion.md §6.1](plan-ingestion.md#61-expansion-time-pipette-planner)).
- **The server's passes.** Scoring, `queue-maintenance`, `requeue-eval` and the
  dataset cache read every organization's entries. A private result scores,
  an expired private job gets its synthetic failure, and a private corpus is
  built, so `GET /datasets/{benchmark_id}` serves it to the organization.
- **Submissions.** A result is accepted from a device the organization holds,
  the rule the definition is served by. A **failure** is also accepted from any
  device reporting its own live claim on a job that runs the id
  ([httpapi.md §2.7](httpapi.md#27-post-benchmarks)).

**Who claims the job.** Eligibility knows nothing of organizations: a device
outside the organization that matches a job's clauses can claim it, and is then
refused the definition. Its worker reports a retriable failure, which denies it
the job and returns the job to the queue for the organization's own devices, so
each outsider costs a private job one claim. A job only outsiders match is
settled by the usual backstops: the all-denied pass for a `clients` roster, its
`expires_at` otherwise. The vault gates an organization's artifacts at fetch
and at claim ([Vault](api/vault.md)): a device that may not fetch a job's
artifact is not granted the job nor renewed a lease on it, and a success it
reports is refused.

This is a deliberate choice over routing by organization. The claim path trusts
eligibility rows without re-running the matcher, and they are rebuilt when a
device's profile changes or an operator reindexes, never when its owner does.
Eligibility rows keyed on ownership would go stale in both directions, where
the fetch reads ownership on each request. The cost is
disclosure of the job body (its model, runtime and benchmark id) to an outsider
that claims it; the definition and the corpus stay private.

### Common rules

These apply to all performance benchmarks (2.1–2.4, 2.6) unless stated
otherwise:

- **Greedy decoding**: always use `temperature = 0.0` for reproducible results.
- **Synthetic inputs**: prompt content and image content do not affect timing.
  Use random tokens or gradient images: only the dimensions matter.
- **Token counting**: when a benchmark specifies "exactly N tokens", N is the
  number of tokens in the user-provided prompt text as counted by the model's
  tokenizer. Do not count BOS, EOS, or other special tokens that the runtime
  adds automatically.
- **Power profile**: on devices with configurable power modes (e.g. Jetson
  `nvpmodel`), set the device to the target power profile before benchmarking
  and document it in `device_name`.
- **EOS handling**: for benchmarks that specify a fixed number of output tokens,
  disable stop tokens (ignore EOS) so the model generates exactly the requested
  count. The server derives every decode rate from `parameter_decode_tokens` and
  has no field for the count generated, so a run that stops short must fail the
  cell rather than submit.
- **Warm-up**: run one full inference and discard the result before measuring.
- **Repetitions**: run the measurement multiple times (5 recommended). Submit
  the **mean** of each timing value. Report the standard deviation of each
  timing field alongside it using the per-field stddev name (see per-type
  submission fields below).
- **Timing**: use runtime-internal timing when available (e.g. `llama-bench`
  built-in measurement, or the `timings` object from `llama-server` responses).
  Only fall back to wall-clock timing when the measurement directly wraps the
  computation with no I/O or HTTP layer in between.
- **Environment**: run benchmarks in a stable thermal state with no competing
  workloads.

### Common submission fields

The fields every submission carries, beside its type's own, are in
[httpapi.md §2.7.1.1](httpapi.md#2711-request-body). How to fill the device
fields:

- `device_name` is the manufacturer's product name, with the memory or storage
  SKU when it tells variants apart (`iPhone 16 Pro`, `MacBook Pro 16" M3 Max`,
  `Jetson AGX Orin 64GB`). No software versions or runtime details.
- `device_chip_model` is the primary chip: the SoC on mobile and Apple Silicon,
  which includes the integrated GPU and NPU, and the CPU model on x86.
- `device_cpu_arch` is the platform's raw CPU architecture (for example,
  `amd64` or `aarch64`). The server maps known aliases to a canonical
  `arch:` flag, for example `amd64` to `arch:x86_64`. The server converts
  other values to a lowercase slug.
- `device_os_family` is the platform's raw OS family (for example, `Linux`
  or `Darwin`). The server maps known aliases to a canonical `os_family:`
  flag, for example `win32` to `os_family:windows`. The server converts other
  values, such as `Linux`, to a lowercase slug.
- These examples are not the full alias lists. `canonical_cpu_arch` and
  `canonical_os_family` in `crates/pipette-core/src/client.rs` hold them.
- `device_gpu_model` names a GPU, which the pipette client reports for an
  NVIDIA or AMD card on Linux and any display adapter on Windows, so it can be a
  GPU inside the chip. `device_npu_model` names only a discrete NPU, outside the
  chip (`Hailo-8 26T`, `AWS Inferentia2`).
- What each platform's thermal and device-condition fields read is the clients
  repo's
  [device-conditions.md](https://github.com/Liquid4All/pipette-clients/blob/main/docs/methodology/device-conditions.md).

#### Per-form-factor device field examples

Every `device_*` column shown for each device. `—` means null/absent.

| `device_form_factor` | `device_name` | `device_os_name` | `device_os_version` | `device_chip_model` | `device_gpu_model` | `device_gpu_vram_bytes` | `device_npu_model` | `device_npu_vram_bytes` | `device_ram_bytes` |
|---|---|---|---|---|---|---|---|---|---|
| `phone` | iPhone 16 Pro | iOS | 18.2 | Apple A18 Pro | — | — | — | — | 8589934592 |
| `phone` | Galaxy S25 Ultra | Android | 15 | Snapdragon 8 Elite | — | — | — | — | 12884901888 |
| `tablet` | iPad Pro M4 13" | iPadOS | 18.2 | Apple M4 | — | — | — | — | 17179869184 |
| `laptop` | MacBook Pro 16" M3 Max | macOS | 15.4 | Apple M3 Max | — | — | — | — | 38654705664 |
| `laptop` | Razer Blade 16 | Windows | 11 | Intel i9-14900HX | NVIDIA RTX 4090 Laptop | 17179869184 | — | — | 34359738368 |
| `desktop` | Mac Studio M2 Ultra | macOS | 15.4 | Apple M2 Ultra | — | — | — | — | 206158430208 |
| `desktop` | Custom PC | Linux | Ubuntu 24.04 | AMD Ryzen 9 7950X | NVIDIA RTX 4090 | 25769803776 | — | — | 68719476736 |
| `server` | Dell R750xa | Linux | Ubuntu 22.04 | Intel Xeon w5-3435X | NVIDIA A100 80GB | 85899345920 | — | — | 549755813888 |
| `server` | AWS inf2.xlarge | Linux | Amazon Linux 2023 | Intel Xeon Platinum | — | — | AWS Inferentia2 | 34359738368 | 34359738368 |
| `embedded` | Jetson AGX Orin 64GB | Linux | Ubuntu 22.04 | Jetson AGX Orin | — | — | — | — | 68719476736 |
| `embedded` | Raspberry Pi 5 8GB | Linux | Debian 12 | BCM2712 | — | — | Hailo-8 26T | — | 8589934592 |

**Key rules**: unified-memory devices (phones, tablets, Apple Silicon) leave
the GPU and NPU columns null. Hailo-8 has no reportable device memory, so
`device_npu_vram_bytes` is null even though `device_npu_model` is set.

`job_id`, `client_id`, `benchmark_type`, and `submitted_at` are injected by the
server. A client may send `benchmark_type` together with `benchmark_params`,
and the server refuses a pair that disagrees with the catalog's
([httpapi.md §2.7.1.1](httpapi.md#2711-request-body)). Do not send the others.

---

## 2. Benchmark Types

### 2.1. Prefill Throughput

Measures how fast the model processes the input context. The reported
`prefill_time_ms` is also the time to first token (TTFT).

#### Parameters

| Field | Type | Description |
|-------|------|-------------|
| `benchmark_type` | string | `prefill_throughput` |
| `parameter_prefill_tokens` | integer | Number of tokens to prefill |
| `parameter_batch_size` | integer | Optional, default `1`. Requests kept in flight at once, each on its own slot of the one server. `1` is the reference procedure; more is the same request under load, where per-request TTFT grows as the slots compete for the host. Must be `≥ 1` |

Benchmark id grammar: `prefill_throughput_<prefill_tokens>_bs<batch_size>`,
e.g. `prefill_throughput_512_bs4`; a batch size of 1 omits `_bs1`. The id's
`_bs<n>` is the author's promise: nothing checks it against the parameter.

#### Execution

1. Load the model with the target quantization.
2. Construct a prompt of exactly `parameter_prefill_tokens` tokens.
3. Warm up (one prefill + one output token, discard).
4. Prefill the prompt and generate exactly **one** output token. Time this step
   only, from the start of the prefill to the first token produced.
5. Record the elapsed time as `prefill_time_ms`. Repeat and average (see
   [Common rules](#common-rules)).

With `parameter_batch_size > 1`, keep that many identical requests in flight
for the whole measurement: size the server for it (vLLM `--max-num-seqs`,
SGLang `--max-running-requests`, llama-server `--parallel`, with the context
per slot), warm up with one request per slot, then issue the batch and time
each request from its own submission to its own first token. Under load the
scheduler queue is part of TTFT, so it is timed. `prefill_time_ms` is the mean
**per request**, not the batch's wall clock; the aggregate rate follows from
`parameter_batch_size * prefill_throughput` downstream.

The llama.cpp CLI has no server, so it runs the batch through
`llama-batched-bench` and reports the tool's one time for it. While the batch's
prompt tokens fit one `--batch-size` (2048 by default), every prompt finishes
with the batch and that time is each prompt's. Above it the tool prefills in
chunks, and the time is the slowest prompt's rather than the mean.

**Includes**: model forward pass, KV-cache allocation, and (once
`parameter_batch_size > 1`) the scheduler queue ahead of each request.
**Excludes**: model loading, tokenization, I/O.

#### Submission fields

| Field | Type | Description |
|-------|------|-------------|
| `prefill_time_ms` | f32 | Time to prefill in milliseconds |
| `prefill_time_ms_stddev` | f32 (optional) | Standard deviation of `prefill_time_ms` across repetitions. Optional |

#### Derived metrics

| Metric | Formula | Unit | `value_stddev` |
|--------|---------|------|----------------|
| `ttft` | `prefill_time_ms` | ms | `prefill_time_ms_stddev` |
| `prefill_throughput` | `parameter_prefill_tokens / prefill_time_ms * 1000` | tokens/sec | `prefill_throughput * prefill_time_ms_stddev / prefill_time_ms` |

---

### 2.2. Decode Throughput

Measures how fast the model generates output tokens in isolation. The prompt is
prefilled first to put the KV-cache into a realistic state, but only the decode
phase is timed.

#### Parameters

| Field | Type | Description |
|-------|------|-------------|
| `benchmark_type` | string | `decode_throughput` |
| `parameter_prefill_tokens` | integer | Number of tokens to prefill (sets KV-cache size) |
| `parameter_decode_tokens` | integer | Number of tokens to generate |
| `parameter_batch_size` | integer | Optional, default `1`. Requests kept in flight at once, each on its own slot of the one server. `1` is the reference procedure; more is the same request under load, where per-request decode time grows as the slots compete for the host. Must be `≥ 1` |

Benchmark id grammar:
`decode_throughput_<prefill_tokens>_<decode_tokens>_bs<batch_size>`, e.g.
`decode_throughput_512_100_bs4`; a batch size of 1 omits `_bs1`. The id's
`_bs<n>` is the author's promise: nothing checks it against the parameter.

#### Execution

1. Load the model with the target quantization.
2. Construct a prompt of exactly `parameter_prefill_tokens` tokens.
3. Warm up (full prefill + decode cycle, discard).
4. Prefill the prompt (do **not** time this step).
5. Generate exactly `parameter_decode_tokens` tokens. Time this step only,
   from the first decode token to the last.
6. Record the elapsed time as `decode_time_ms`. Repeat and average (see
   [Common rules](#common-rules)).

With `parameter_batch_size > 1`, keep that many identical requests in flight
for the whole measurement: size the server for it (vLLM `--max-num-seqs`,
SGLang `--max-running-requests`, llama-server `--parallel`, with the context
per slot), warm up with one request per slot, then issue the batch and time
each request from its own first decode token to its own last.
`decode_time_ms` is the mean **per request**, not the batch's wall clock; the
aggregate rate follows from `parameter_batch_size * decode_throughput`
downstream. The llama.cpp CLI runs the batch through `llama-batched-bench`,
which decodes every sequence in lockstep, so the tool's one time for the batch
is each request's.

**Includes**: all decode forward passes and, once `parameter_batch_size > 1`,
time spent waiting while the other slots are served.
**Excludes**: prefill, model loading, tokenization, I/O.

#### Submission fields

| Field | Type | Description |
|-------|------|-------------|
| `decode_time_ms` | f32 | Time to decode in milliseconds |
| `decode_time_ms_stddev` | f32 (optional) | Standard deviation of `decode_time_ms` across repetitions. Optional |

#### Derived metrics

| Metric | Formula | Unit | `value_stddev` |
|--------|---------|------|----------------|
| `decode_throughput` | `parameter_decode_tokens / decode_time_ms * 1000` | tokens/sec | `decode_throughput * decode_time_ms_stddev / decode_time_ms` |

---

### 2.3. End-to-End Latency

Measures the total wall-clock time from submitting a prompt to receiving the
last generated token. This captures the full user-facing latency including
prefill, all decode steps, and any runtime overhead.

#### Parameters

| Field | Type | Description |
|-------|------|-------------|
| `benchmark_type` | string | `end_to_end_latency` |
| `parameter_prefill_tokens` | integer | Number of tokens to prefill |
| `parameter_decode_tokens` | integer | Number of tokens to generate |
| `parameter_batch_size` | integer | Optional, default `1`. Requests kept in flight at once, each on its own slot of the one server. `1` is the reference procedure; more is the same request under load, where per-request latency grows as the slots compete for the host. Must be `≥ 1` |

Benchmark id grammar:
`end_to_end_latency_<prefill_tokens>_<decode_tokens>_bs<batch_size>`, e.g.
`end_to_end_latency_512_256_bs4`; a batch size of 1 omits `_bs1`. The id's
`_bs<n>` is the author's promise: nothing checks it against the parameter.

#### Execution

1. Load the model with the target quantization.
2. Construct a prompt of exactly `parameter_prefill_tokens` tokens.
3. Warm up (full prefill + decode cycle, discard).
4. Prefill the prompt and generate exactly `parameter_decode_tokens` tokens.
   Time the entire operation, from prompt submission to the last token,
   which is sampled but not decoded.
5. Record the elapsed time as `total_time_ms`. Repeat and average (see
   [Common rules](#common-rules)).

With `parameter_batch_size > 1`, keep that many identical requests in flight
for the whole measurement: size the server for it (llama-server `--parallel`,
SGLang `--max-running-requests`, with the context per slot), warm up with one
request per slot, then issue the batch and time each request from its own
submission to its own last token. `total_time_ms` is the mean **per request**,
not the batch's wall clock; the aggregate rate follows from
`parameter_batch_size / total_time_ms` downstream.

**Includes**: prompt tokenization, the prefill, the decode passes after the
first token, KV-cache management and runtime scheduling overhead.
**Excludes**: model loading. Each client's window, and the builds whose rows
read one decode step higher, are in the clients'
[end-to-end-latency.md](https://github.com/Liquid4All/pipette-clients/blob/main/docs/methodology/end-to-end-latency.md).

#### Submission fields

| Field | Type | Description |
|-------|------|-------------|
| `total_time_ms` | f32 | Total wall-clock time in milliseconds |
| `total_time_ms_stddev` | f32 (optional) | Standard deviation of `total_time_ms` across repetitions. Optional |

#### Derived metrics

| Metric | Formula | Unit | `value_stddev` |
|--------|---------|------|----------------|
| `end_to_end_latency` | `total_time_ms` | ms | `total_time_ms_stddev` |

---

### 2.4. Peak Memory Usage

Measures peak memory consumption while prefilling a prompt of a given length,
split by where the memory lives (host vs GPU vs NPU). Each bucket is the
**independently-sampled peak of a distinct counter**: there is no
cross-subtraction and the buckets do not partition the process footprint. Each
cell is measured once, with no repetitions. How each figure is measured, per
platform and runtime, is the clients repo's
[peak-memory-usage.md](https://github.com/Liquid4All/pipette-clients/blob/main/docs/methodology/peak-memory-usage.md);
how to read it is [below](#reading-the-memory-fields).

#### Parameters

| Field | Type | Description |
|-------|------|-------------|
| `benchmark_type` | string | `max_memory_usage` |
| `parameter_prefill_tokens` | integer | Number of tokens to prefill |

#### Execution

1. Load the model with the target quantization.
2. Construct a prompt of exactly `parameter_prefill_tokens` tokens.
3. Prefill the prompt and generate one output token.
4. Record the peak attributed to each pool, as the clients repo's
   [peak-memory-usage.md](https://github.com/Liquid4All/pipette-clients/blob/main/docs/methodology/peak-memory-usage.md)
   specifies.
5. Report observed peak values, not deltas from a baseline.

**Includes**: model weights, KV-cache, activations, runtime buffers, runtime
and driver overhead.
**Excludes**: OS overhead, unrelated processes.

#### Submission fields

| Field | Type | Description |
|-------|------|-------------|
| `max_host_bytes` | i64 | Peak host (CPU) memory in bytes |
| `max_gpu_bytes` | i64 or null | Peak GPU memory in bytes. Null when the run held none on a GPU, or the path reads no GPU pool (Apple unified memory, CPU flavors) |
| `max_npu_bytes` | i64 or null | Peak NPU memory in bytes. Null on the same terms: only Windows and Android's Snapdragon build read one |

Null means "held none, or not probed", never zero. The server accepts a zero
byte count. Only the Android app sends one: its host figure is how far its
resident set grew past a baseline, so a run that never rose above it reports
`0`.

The server also accepts `max_ram_bytes` / `max_vram_bytes`. They are the
wire names `pipette-plan-types` serializes `max_host_bytes` / `max_gpu_bytes`
under, so current `pipette-clients` builds send them. A body that carries both
names of one field is refused. `max_npu_bytes` has no other name.

#### Derived metrics

| Metric | Formula | Unit |
|--------|---------|------|
| `max_host_usage` | `max_host_bytes` | bytes |
| `max_gpu_usage` | `max_gpu_bytes` | bytes (row omitted when null) |
| `max_npu_usage` | `max_npu_bytes` | bytes (row omitted when null) |

Each bucket becomes its own metric row, so host, GPU and NPU memory are
compared apart and never folded into one figure. The scorer does not work out
which device a cell ran on, so a failed memory cell writes only a
`max_host_usage` row, with no value, even when the cell ran on a GPU or NPU.
Count failed memory cells by `job_id`, not by `max_gpu_usage` or
`max_npu_usage` rows, which only a successful run writes.

#### Reading the memory fields

- **Never derive a bucket by subtraction, and never add them blindly.** The
  peaks can fall at different moments, and whether one bucket's bytes also sit
  in another depends on the platform. On Apple Silicon `max_gpu_bytes` is null
  and the host figure already holds the Metal allocations. On Windows an Intel
  iGPU's or NPU's bytes sit inside the working set too, an AMD iGPU's mostly
  outside it. On Linux an Intel iGPU's
  bytes are outside the resident set, so the run needs host plus GPU, while an
  NVIDIA GPU's are in its own VRAM. On Android the three are pools of one RAM.
- **Compare runs on the metric**, `max_host_usage`. `observation_max_host_bytes`,
  which every type but `eval` reports, is the resident peak of any run. On a
  memory row it can read above the metric where the cell warmed up first (the
  observation covers the warm-up's process too), and below it on a llama.cpp
  Android or Linux row that swapped (the metric counts swap).
- **`observation_max_swap_bytes` is a term of its own**, never added to either:
  the two peaks need not fall at the same instant. `0` is a real reading (the
  run stayed resident); null means nothing sampled swap.
- **Split on `client_version`** before comparing across client builds: a
  changed counter changes the figure (torch-oai rows once counted the page
  cache), and the Android app's host figure is how far its resident set grew,
  not comparable to the CLI's. A null `max_gpu_bytes` on a row from a client
  that predates its path's device counter (ONNX GenAI CUDA before NVML, early
  torch-oai NVIDIA and AMD rows) does not mean the run held no GPU memory;
  compare device fields only across client versions that read them.

---

### 2.5. Eval (Accuracy)

Measures model accuracy on a question-answering benchmark. The server provides
all prompts via the API so the device has no external dependencies at runtime.
The device generates completions and submits them; scoring happens server-side.

No warm-up or repetitions are needed.

#### Parameters

| Field | Type | Description |
|-------|------|-------------|
| `benchmark_type` | string | `eval` |
| `parameter_eval_id` | string | Eval identifier on the upstream evals server |
| `parameter_dataset_name` | string | Dataset name for the eval |
| `parameter_max_tokens` | integer | Maximum tokens for generation |
| `parameter_max_context` | integer | Optional. Tokens a sample's prompt and output may reach together; the sample stops there. At most `parameter_max_tokens`, and never beside `parameter_mcq_choices` (see [The context bound](#the-context-bound) below) |
| `parameter_mcq_choices` | array of strings or absent | Allowed choices for multiple-choice prompts |
| `parameter_temperature` | number | Optional. Sampling temperature; `0.0` is greedy decoding. Must be within `[0.0, 2.0]` |
| `parameter_top_p` | number | Optional. Nucleus sampling mass. Must be within `[0.0, 1.0]` |
| `parameter_top_k` | integer | Optional. Tokens the top-k cut keeps; `0` disables the cut, which clients spell their runtime's way (vLLM disables with `-1`). Must be `≥ 0` |
| `parameter_min_p` | number | Optional. Minimum-probability cutoff relative to the most likely token; `0.0` disables it. Must be within `[0.0, 1.0]` |
| `parameter_seed` | integer | Optional. Base RNG seed, from which the client derives a per-attempt seed (see [Execution](#execution) below). Must be within `[0, 4294967295]`, the width of the narrowest runtime's seed (llama.cpp takes a `uint32_t`) |

**Sampling parameters are optional, and each is independent.** An entry that
omits one leaves the client's own default in place: the temperature policy
keyed on `parameter_eval_id` for `parameter_temperature`, and *no knob sent at
all* for the other four, so the runtime's own default applies (llama.cpp ships
`top_k = 40`, which `parameter_top_k = 0` is how a plan turns off). An entry
that omits every one of them runs exactly as it did before the fields existed.

The shipped eval entries pin the temperature the policy was already giving them
(`0.6`), so an entry states its sampling rather than leaving a reader to look
up what some client version decided. The policy stays as the fallback, for an
entry that pins nothing and for an eval id no catalog entry covers.

An absent knob is not a value, and a pinned `0` is not an absence: greedy
decoding is `parameter_temperature = 0.0`, which is a different run from an
entry that pins no temperature at all. A value out of range, or a negative
`top_k` or `seed`, is refused when the catalog loads, so a device never clamps
silently.

**Sampling that departs from the reference belongs in the id.** Sampling
changes the measurement, so two settings are two benchmark ids and two groups
in the warehouse, never two draws of one. Suffix the id with the knobs that
differ from the reference entry, in the order
`_t<temperature>_topp<p>_topk<k>_minp<p>_seed<n>`, trailing zeros trimmed
(`eval_math_500_2026.06.1_t0`, `eval_gpqa_diamond_2026.06.1_t1_topk64`). An id
is never parsed (the parameters are read from the entry), but a run whose id
hides how it differs collides with the reference run in every query.

The same rule covers the output cap and the context bound: an entry that
raises `parameter_max_tokens` above the reference's adds `_maxtok<N>`, and one
that sets `parameter_max_context` adds `_ctx<N>` in its place
(`eval_math_500_2026.10.1_ctx32768`, with `parameter_max_tokens` and
`parameter_max_context` both `32768`). A bounded entry's output never reaches
its `parameter_max_tokens`, since it stops at the bound less the prompt, so
`_ctx<N>` alone says how it differs. Either suffix follows the sampling ones.
The production catalog spells the sampling suffixes in full instead, with the
value as written: `_temp0.0`, `_temp1.0_topp0.95_topk64`. Either spelling
works, since the id is never parsed; keep to the one the catalog that holds
the entry already uses.

The reference entry itself keeps its historical id and carries no suffix, even
though it pins `0.6`: renaming it would split its own warehouse history at the
rename, and the suffix is there to tell a sibling apart from it, not to restate
what it is.

#### The context bound

`parameter_max_context` bounds a sample's prompt and output together: a sample
stops once its prompt plus its output reaches it, the way an engine stops one
at the end of its context. An entry without it is bounded by
`parameter_max_tokens` alone. It is a benchmark parameter rather than a runtime flag because it changes what is
measured: a long prompt leaves less room for the answer, so the same model
scores differently under it. A bounded entry is therefore its own id, and the
resume identity a client keeps for an eval covers the entry, so a bounded run
never resumes from an unbounded run's samples.

Two rules hold at catalog load (`EvalBenchmark::check_max_context` in
`crates/pipette-plan-types/src/benchmark/mod.rs`), and an entry that breaks one
does not load:

- **At most `parameter_max_tokens`.** The context has to be the bound that
  binds. vLLM refuses (HTTP 400) a request whose prompt plus `max_tokens`
  exceeds its `max_model_len` rather than clamp it, and the client does not
  count a prompt's tokens before it sends one, so a vLLM cell enforces the
  context by sending no `max_tokens` at all. An output cap under the context
  would then have nothing to apply it, and the entry would mean one thing on
  llama.cpp and another on vLLM.
- **Never beside `parameter_mcq_choices`.** An MCQ request asks for a few
  tokens of fixed budget, which no context bound reaches.

Only two engines can stop a sample at its context. Plan ingestion refuses a
bounded entry's cell on any other runtime, or one that leaves its context
unpinned ([plan-ingestion.md §6.2](plan-ingestion.md#62-ingestion-time)):

- **vLLM** (`docker_vllm`, `uv_vllm`): the cell runs at
  `max_model_len = parameter_max_context` and its free-text requests carry no
  `max_tokens`, so vLLM generates up to `max_model_len` less the prompt. The
  cell pins `max_model_len` at that value. A model whose `generation_config.json` sets `max_new_tokens` is capped there
  too, since vLLM reads it as the default `max_tokens`, unless the cell passes
  `--generation-config vllm` in `raw`.
- **llama-server** (`llamacpp_cli_stock_tools`): the server splits
  `--ctx-size` across its slots and stops a sample (`truncated`) when its
  prompt plus its output fills one, with context shift off as it is by
  default. The cell pins `ctx_size` at `parameter_max_context` times its
  slots, the typed `parallel` (one when unset). With more than one slot,
  `parameter_max_context` must equal `parameter_max_tokens`: the client
  refuses a multi-slot run whose slot is under `max_tokens`. A single-slot cell omits `--parallel`, and llama-server then runs four slots
  over one unified pool, each of which may use all of `ctx_size`: requests are
  serial, so one slot is busy at a time. `raw` may not carry `--kv-unified`,
  `-kvu`, `--kv-unified-per-slot`, `--context-shift` or `--parallel`/`-np`, and
  `envs` may not set their `LLAMA_ARG_*` forms: each resizes a slot or lets a
  sample run past it. llama-server also caps a slot at the model's training
  context, silently, so a bound past it runs at the training context.

The pin is required because a client sizes an unpinned context from
`parameter_max_tokens` alone, and a row it files declares the entry's
parameters, which the server fills from the catalog, so nothing would refuse
an unbounded run under the bounded id. Every client applies a pinned llama.cpp
`ctx_size` (with `parallel`). A pinned vLLM `max_model_len` holds the bound
only on a client that sends no `max_tokens` when the pin is at or under it.
An older client sends `max_tokens`, gets the HTTP 400 above on every sample,
and the job requeues, so a bounded vLLM plan waits for that client.

#### Execution

1. Load the model with the target quantization.
2. Fetch the benchmark via `GET /benchmarks/{benchmark_id}`. The response
   includes a `samples` array. Each sample has an `id` and `messages`.
3. For each sample:
   - Apply the model's chat template to the `messages` array. If using an
     OpenAI-compatible API (e.g. `/v1/chat/completions`), pass `messages`
     directly: the server applies the template. If running inference
     directly, apply the template manually before tokenizing.
   - Sample as the entry says: send `parameter_temperature`, `parameter_top_p`,
     `parameter_top_k`, `parameter_min_p` and `parameter_seed` when they are
     present, and send nothing for each one that is absent. With no
     `parameter_temperature`, fall back to the client-side policy keyed on
     `parameter_eval_id`: most evals use greedy decoding
     (`temperature = 0.0`), some sample at `0.6`. See the per-eval articles
     under [§ Supported evals](#supported-evals) for which.
   - With `parameter_seed` set, derive a per-attempt seed: for a sample id
     ending in `#k` send `parameter_seed + k` reduced modulo `2^32`, and for an
     id without a suffix (or one whose suffix is not a count) send
     `parameter_seed` unchanged. With no `parameter_seed`, send no seed. The
     repeats of one question, which the scoring service serves as `<id>#k`
     ([scoring-service.md](scoring-service.md#get-evalseval_iddatasetsdataset_namesamples)),
     are meant to be independent draws; one seed across all of them would collapse them into the same completion, and
     pass@1 over identical draws measures nothing. `EvalBenchmark::sample_seed`
     in `crates/pipette-plan-types/src/benchmark/mod.rs` implements the rule.
   - Set `max_tokens` to `parameter_max_tokens`. With
     `parameter_max_context` set, also stop the sample once its prompt plus
     its output reaches `parameter_max_context`. Where the engine stops a
     request at its context, size that context to the bound; vLLM refuses a
     prompt plus `max_tokens` past its context, so there send no `max_tokens`
     at all (see [The context bound](#the-context-bound)). A sample the bound
     stops is `truncated`, as one the output cap stops is.
   - If `parameter_mcq_choices` is present, use constrained generation to
     restrict output to a **single token** from the allowed choices (e.g.
     `["A", "B", "C", "D"]`). The runtime should mask logits so only choice
     tokens are sampled. Set `max_tokens = 1` regardless of
     `parameter_max_tokens`. If the runtime does not support logit masking,
     generate freely and submit the raw completion: the server will attempt
     to extract the answer.
   - Collect the generated text as `completion`.
4. Submit all completions in a single `POST /benchmarks` request.

Submit completions for **all** samples, even if the model produces empty or
nonsensical output. Missing samples are scored as incorrect. The order of
completions does not matter, but **each `id` must appear at most once**:
submissions with duplicate ids are rejected at the gateway with `400`.

If the local runtime crashes mid-completion for a specific sample (e.g.
[pipette-clients#103](https://github.com/Liquid4All/pipette-clients/pull/103)),
submit the sample with `completion: ""`, `stop_reason: "failure"`, and an
optional human-readable `stop_detail`. The legacy `failed` flag is not read: a
sample sent with `failed: true` and no `stop_reason` counts as not failed (see
[httpapi.md §2.7.1.1.1](httpapi.md#27111-per-sample-generation-metadata)). The
mgmt server forwards every completion to the scoring service (including failed
ones); the scorer almost always returns `is_correct: false` for empty
completions, which is what we want.

#### Supported evals

The eval benchmarks, defined under
[`examples/benchmarks/`](../examples/benchmarks/). Each has its own methodology
article:

- [`eval_ifbench_2026.06.1`](methodology/ifbench-2026.06.1.md)
- [`eval_ifstruct_release_v1_0`](methodology/ifstruct-release_v1_0.md)
- [`eval_gpqa_diamond_2026.06.1`](methodology/gpqa_diamond-2026.06.1.md)
- [`eval_math_500_2026.06.1`](methodology/math_500-2026.06.1.md)

Each pins `parameter_temperature = 0.6`, the value the client assigned from the
eval id before the catalog could carry one, and ships two siblings that pin a
different one: `_t0` (greedy) and `_t1` (`temperature = 1.0`), for comparing a
model against its recommended sampling without disturbing the reference id. The
three differ only by `parameter_temperature`, so one methodology article covers
all of them.

MATH-500's dataset `2026.10.1` changes the prompt and the grader, so its entry,
[`eval_math_500_2026.10.1_ctx32768`](methodology/math_500-2026.10.1.md), has an
article of its own. It is defined only in the production catalog.

#### Submission fields

| Field | Type | Description |
|-------|------|-------------|
| `completions` | array | One entry per sample; ids must be unique within the array |
| `completions[].id` | string | Sample ID from the benchmark |
| `completions[].completion` | string | Model-generated text; empty when `stop_reason` is `failure` |
| `completions[].stop_reason` | string (optional) | How generation ended; `failure` if the local runtime crashed for this sample, the sole failure signal |
| `completions[].stop_detail` | string (optional) | Free-form, human-readable description behind `stop_reason`, such as the crash detail |
| `completions[].failed` | boolean (optional) | **Legacy**, never read. Send `stop_reason: "failure"` instead |
| `completions[].failed_reason` | string (optional) | **Legacy**; read as `stop_detail` only when `stop_reason` is `failure` and `stop_detail` is absent |

#### Derived metrics

| Metric | Formula | Unit |
|--------|---------|------|
| `accuracy` | `correct / total` | ratio |

`accuracy` is computed over every scored sample, including failed
ones (which are almost always counted as wrong). Consumers that want
an "accuracy over samples that could actually be evaluated" rate
compute it themselves from the `samples_failed` key in the warehouse
row's `eval_metadata` column (see
[warehouse.md § Per-run metadata](warehouse.md#per-run-metadata-eval_metadata)).

Scoring also produces per-sample results (prompt, completion,
correct/incorrect, and the `failed` / `failed_reason` columns derived from
`stop_reason`) stored as Parquet. See
[warehouse.md § Eval sample results](warehouse.md#2-eval-sample-results-contract).

---

### 2.6. VL Throughput

Measures vision-language model inference throughput. The device processes a
synthetic image at a specified resolution alongside a text prompt, then
generates output tokens. The client reports prompt processing time (covering
vision encoding + LLM prefill) and generation time separately, along with the
actual number of prompt tokens processed and, where it times one, the
request's whole span on its own clock. The prompt token count is
model-dependent due to differences in vision encoder tiling and token
compression strategies.

#### Parameters

| Field | Type | Description |
|-------|------|-------------|
| `benchmark_type` | string | `vl_throughput` |
| `parameter_image_width` | integer | Image width in pixels |
| `parameter_image_height` | integer | Image height in pixels |
| `parameter_text_tokens` | integer | Number of text tokens in the prompt (0 = image-only) |
| `parameter_decode_tokens` | integer | Number of tokens to generate |
| `parameter_num_images` | integer | Images packed into one prompt (default 1; `>1` emulates multi-frame / video) |

The example ids spell out each axis: `text<N>` text tokens, `decode<N>` decode
tokens (a `vl_max_memory` id without it decodes one) and `img<N>` images.

**Multiple images (`parameter_num_images`).** `num_images` copies of the
synthetic image are attached as separate parts of a single user message, so the
prompt is `[optional text] + N × [image]`: emulating multi-frame / video
inputs. Each image expands into its own block of image tokens, so the prompt
grows ≈ `N ×` the single-image token count and the context is sized accordingly.
`num_images = 1` is the ordinary single-image case. The per-model image-token
counts and the runtime flags that control them are documented in the client
repo's `docs/methodology/vl-image-tokens.md`.

#### Execution

1. Load the VL model with the target quantization (both LLM weights and vision
   encoder / mmproj weights).
2. Generate a synthetic PNG image of exactly `parameter_image_width` x
   `parameter_image_height` pixels, and attach `parameter_num_images` copies to
   the prompt.
3. Construct a text prompt of exactly `parameter_text_tokens` tokens.
4. Warm up (full end-to-end inference, discard).
5. Run inference with `max_tokens` = `parameter_decode_tokens`, EOS ignored.
   Record timings and repeat (see [Common rules](#common-rules)).

`prompt_ms` runs from the start of prompt processing to the first generated
token, so it covers the vision encoding and the LLM prefill. `predicted_ms`
covers all `parameter_decode_tokens` decode steps, as `decode_time_ms` does
([§2.2](#22-decode-throughput)): a client whose clock starts at the first token
scales it by `parameter_decode_tokens / (parameter_decode_tokens - 1)` and
fails a cell with fewer than 2 decode tokens.

`total_time_ms`, where a client sends it, is the request's whole span on the
client's clock, as in [§2.3](#23-end-to-end-latency). Each client's window,
and the unscaled rows of earlier builds, are in the clients'
[vl-throughput.md](https://github.com/Liquid4All/pipette-clients/blob/main/docs/methodology/vl-throughput.md).

It is measured, never `prompt_ms + predicted_ms`, and the sum can exceed it:
`predicted_ms` counts a decode step the span does not hold. It covers all
`parameter_decode_tokens` steps, the desktop clients' by scaling and iOS's by
timing every one, while a request ends at its last sample, one step earlier.

#### Submission fields

| Field | Type | Description |
|-------|------|-------------|
| `prompt_tokens` | i32 | Actual tokens processed during the prompt phase (image + text, as reported by the runtime) |
| `image_tokens` | i32 (optional) | Image-only tokens: the image embeddings alone, without the boundary markers each model wraps them in (`prompt_tokens` counts those). The count is specific to the engine and its build. Optional: absent when the client cannot count it |
| `prompt_ms` | f32 | Prompt processing time in milliseconds (vision encoding + LLM prefill) |
| `prompt_ms_stddev` | f32 (optional) | Standard deviation of `prompt_ms` across repetitions. Optional |
| `predicted_ms` | f32 | Time of all `parameter_decode_tokens` decode steps in milliseconds |
| `predicted_ms_stddev` | f32 (optional) | Standard deviation of `predicted_ms` across repetitions |
| `total_time_ms` | f32 (optional) | The request's whole span on the client's clock in milliseconds, its ends as above. Must be `> 0`. Optional |
| `total_time_ms_stddev` | f32 (optional) | Standard deviation of `total_time_ms` across repetitions. Optional |

VL submissions should carry the optional common field `model_descriptor`
([httpapi.md §2.7.1.1](httpapi.md#2711-request-body)): the full model
specification, including the multimodal projector artifact and its precision.
`model_descriptor` is what uniquely identifies a VL model configuration; `model_name`
and `model_quant` remain lossy convenience fields for grouping/display.

#### Derived metrics

| Metric | Formula | Unit | `value_stddev` |
|--------|---------|------|----------------|
| `ttft` | `prompt_ms` | ms | `prompt_ms_stddev` |
| `prefill_throughput` | `prompt_tokens / prompt_ms * 1000` | tokens/sec | `prefill_throughput * prompt_ms_stddev / prompt_ms` |
| `decode_throughput` | `parameter_decode_tokens / predicted_ms * 1000` | tokens/sec | `decode_throughput * predicted_ms_stddev / predicted_ms` |
| `end_to_end_latency` | `total_time_ms`, only when submitted | ms | `total_time_ms_stddev` |

A failed row, and a row from a client that does not time the span, has no
`end_to_end_latency`. Rows scored by earlier server versions carry `e2e_latency`
instead: `prompt_ms + predicted_ms`, a sum of two phase timings rather than a
measured span. How the span differs from that sum on each client is in the
clients'
[vl-throughput.md](https://github.com/Liquid4All/pipette-clients/blob/main/docs/methodology/vl-throughput.md#end-to-end-latency).
A desktop row whose client did not yet scale `predicted_ms` has an
`e2e_latency` one decode step low.

The measured token counts are **observations, not metrics**: they are
model-dependent workload facts (a 512px image is ~258 tokens on one encoder,
~1282 on another), not performance results. Each scored row carries them as
observation columns rather than as their own metric rows:

| Observation column | Source | Unit |
|--------------------|--------|------|
| `observation_vl_throughput_prefill_tokens` | `prompt_tokens` | tokens |
| `observation_vl_throughput_image_tokens` | `image_tokens` (when submitted) | tokens |

#### Comparing with the text benchmarks

Each metric has a text counterpart under the same name, but each measures a
different workload. Compare them within one `benchmark_type`:

| Metric | `vl_throughput` | Text counterpart |
|--------|-----------------|------------------|
| `ttft` | `prompt_ms`: vision encoding plus the prefill of the image, text and any chat-template tokens, on the llama.cpp CLI from `llama-server` | `prefill_time_ms` ([§2.1](#21-prefill-throughput)): the prefill of `parameter_prefill_tokens` text tokens, on the llama.cpp CLI from `llama-bench` |
| `prefill_throughput` | `prompt_tokens` over `prompt_ms`: image and template tokens counted, the encoder's time included | `parameter_prefill_tokens` over the prefill: the user's text alone |
| `decode_throughput` | decodes after the image and text prompt, whose length is model-dependent | decodes after `parameter_prefill_tokens` of text ([§2.2](#22-decode-throughput)) |
| `end_to_end_latency` | `total_time_ms`, one span on the client's clock: image preprocessing, vision encoding and a model-dependent prompt included | `end_to_end_latency` ([§2.3](#23-end-to-end-latency)): `total_time_ms`, one span from submission to the last token over exactly `parameter_prefill_tokens` of text |

`vl_throughput` has no `parameter_batch_size`: every row is one request in
flight, the text benchmarks' reference procedure (an id without `_bs<n>`).

---

### 2.7. VL Peak Memory

Measures peak host, GPU, and NPU memory for a single vision-language image
workload: the LLM weights plus the resident vision encoder/projector plus the
image-token KV cache. Reports the same fields, counter semantics, and derived
metrics as [Peak Memory Usage](#24-peak-memory-usage), and is read by the same
[rules](#reading-the-memory-fields). The method is the clients repo's
[vl-max-memory.md](https://github.com/Liquid4All/pipette-clients/blob/main/docs/methodology/vl-max-memory.md).

#### Parameters

| Field | Type | Description |
|-------|------|-------------|
| `benchmark_type` | string | `vl_max_memory` |
| `parameter_image_width` | integer | Image width in pixels |
| `parameter_image_height` | integer | Image height in pixels |
| `parameter_text_tokens` | integer | Text tokens in the prompt (0 = image-only) |
| `parameter_decode_tokens` | integer | Output tokens to generate (optional; absent = one token) |
| `parameter_num_images` | integer | Images packed into one prompt (default 1; `>1` = multi-frame) |

An entry without `parameter_decode_tokens` keeps the body, `ETag` and
`benchmark_params` it had before the field, and its rows hold a null
`parameter_decode_tokens`, which means one token. A submission that declares
no `decode_tokens` against an entry that sets one is refused: the client
predates the field and decoded one token.

The catalog's `text1024` cells are the main footprint measure, because the
language model's KV cache sits beside the vision encoder. The `text0` cells
(256 and 512 pixels) are a baseline that isolates the encoder and the
image-token KV cost.

#### Execution

1. Load the VL model with the target quantization (both LLM weights and vision
   encoder / mmproj weights).
2. Attach `parameter_num_images` synthetic images of `parameter_image_width` x
   `parameter_image_height` pixels and a text prompt of `parameter_text_tokens`
   tokens.
3. Run the prompt through the vision encoder and the prefill, and generate
   `parameter_decode_tokens` output tokens with EOS ignored, or one when the
   entry sets none.
4. Record the peak of each pool, as [Peak Memory Usage](#24-peak-memory-usage)
   does: one run, no repetitions, observed peaks rather than deltas.

A `vl_max_memory` row from the llama.cpp CLI runs on `llama-server`, since
`llama-bench` has no multimodal path, with the projector resident and the
image's encoder buffers on top, so it differs from a `max_memory_usage` row of
the same model. The differences, and the server flags that bring the two
closer, are in the clients' vl-max-memory.md linked above; each row's
`runtime_flags` records the flags. Older VL rows report resident memory alone
(`VmHWM`), so a VL row that swapped reads lower than a current one;
`client_version` tells them apart.

The Android app does not run this benchmark.

#### Submission fields

Same as [Peak Memory Usage](#24-peak-memory-usage): `max_host_bytes`,
`max_gpu_bytes` (optional), `max_npu_bytes` (optional). Include `model_descriptor`,
since the vision encoder / projector precision it records changes resident size.

#### Derived metrics

| Metric | Formula | Unit |
|--------|---------|------|
| `max_host_usage` | `max_host_bytes` | bytes |
| `max_gpu_usage` | `max_gpu_bytes` | bytes (row omitted when null) |
| `max_npu_usage` | `max_npu_bytes` | bytes (row omitted when null) |

---

### 2.8. VL Speculative Decoding

The DSpark speculative-decoding benchmark: one vision-language model decodes a
real multimodal corpus, and the run produces **one row**. What a drafter buys is
measured by running the same benchmark twice over the same corpus, speculation
off and on. The two rows are stored separately and **the server computes
nothing across them**: pairing them, the speedups and the identity check are
analysis over the warehouse
([methodology](methodology/vl-spec-decode.md#2-analysis-outside-the-server)).

The device submits counters and the server derives per-row metrics from them;
no model output leaves the device. How a client runs the traversal (order,
warm-up per slot, the readiness gate, forward counts per runtime) is the
clients repo's
[methodology/vl-spec-decode.md](https://github.com/Liquid4All/pipette-clients/blob/main/docs/methodology/vl-spec-decode.md).
The `vl_` prefix is that of `vl_throughput`; the name says speculation though
half its rows do not speculate, because the run with speculation off is the
baseline of the same measurement.

```mermaid
sequenceDiagram
    autonumber
    participant C as Client (device)
    participant L as llama-server (device)
    participant M as pipette-mgmt

    C->>M: POST /plans/claim
    M-->>C: 200: job (benchmark id, model, runtime, runtime_flags)
    C->>M: GET /benchmarks/vl_spec_decode_mmspec_test_gqa_k8
    M-->>C: parameters + dataset (format, digest, bytes, url)<br/>read from the catalog
    C->>M: GET /datasets/vl_spec_decode_mmspec_test_gqa_k8
    M-->>C: corpus tar (5xx if the upstream no longer backs it)
    C->>C: sha256(tar) == dataset.digest, unpack
    C->>C: resolve speculative_enabled against the model

    C->>L: start server: target + mmproj,<br/>+ drafter when speculation is on
    C->>L: warm up on the first turn (discarded)

    loop each sample, in index order
        C->>C: readiness gate
        loop each turn of the sample, no gate between
            C->>L: image + text turn, greedy
            L-->>C: tokens, timings (+ draft and accept counters)
        end
    end

    C->>C: delete the corpus
    C->>M: POST /benchmarks<br/>counters, runtime_flags.speculative_enabled,<br/>observation_dataset_digest, observation_output_digest
    M->>M: validate: sums present, denominators above zero,<br/>drafter counters present exactly when speculation was on (400 otherwise)
    M-->>C: 202 (job_id)

    Note over M: scoring, arithmetic only, one row at a time
    M->>M: derive 6 metrics (9 with speculation on), each row stamped with<br/>the catalog's dataset.subset and the run's speculation state
    M->>M: compare the reported digest with the catalog<br/>record observation_dataset_digest_matched, never reject
    M->>M: write metric rows to the warehouse
```

#### 2.8.1. The `dataset` object

Each entry pins one subset of a git upstream as a `vl-spec-decode-corpus/1`
corpus. The pin, the tar a client receives, why a corpus mismatch is recorded
rather than refused, and the network a download costs are
[dataset-delivery.md](dataset-delivery.md#a-git-pin).

#### 2.8.2. Parameters

The fields are `VlSpecDecodeBenchmark`
(`crates/pipette-plan-types/src/benchmark/mod.rs`); a device reads them as
[httpapi.md §2.6.2](httpapi.md#262-response-200-ok) lists. The drafter's
identity (layers, checkpoint) is not a parameter: it is model identity, in
`model_descriptor`. The draft length, the batch size and the temperature are,
because each changes the measurement on a fixed model, and the two rows of a
pair must share the benchmark id. The id's `_k<n>` and `_bs<n>` are the
author's promise: nothing checks them against the parameters.

The temperature also changes what a drafter is measured against: under sampling
the target accepts a draft token with the probability ratio of the two
distributions rather than on an argmax match, so the acceptance rate and the
speedup differ at `0.8` from `0.0`. An entry that omits it is served and
stamped as `0.0`, greedy, the reference procedure. A sampled pair gives up the
output-identity check of the methodology: two draws differ by construction.

Benchmark id grammar:
`vl_spec_decode_<upstream>_<split>_<subset>_k<draft_length>_bs<batch_size>_t<temperature>`,
e.g. `vl_spec_decode_mmspec_test_gqa_k8_bs8_t0.8`; an unfiltered entry omits
`<subset>`, a batch size of 1 omits `_bs1`, and a greedy entry omits `_t0`.

#### 2.8.3. Execution

**Mode.** The `speculative_enabled` runtime flag, unset, follows the model;
set, it is the run's condition, and the model only bounds it
(`resolve_speculation` in `crates/pipette-plan-types/src/cell/runtime_flags.rs`):

| Model | unset | `false` | `true` |
|---|---|---|---|
| `gguf_vision`, `mlx`, `torch` (no drafter) | off | off | refused when the plan is parsed |
| `gguf_vision_speculative` | on | off: the same weights, no speculation flags; a merged drafter stays in the file, unused | on |
| `mlx_speculative`, `torch_speculative` | on | off: the target alone, the drafter never loaded | on |

A spec-off run on a merged drafter keeps the drafter weights resident, so its
numbers are not those of a plain `gguf_vision` row. DSpark ships target and
drafter as one gguf, so `gguf_vision_speculative` takes `draft` optionally
rather than adding a model type.

The mode is a runtime flag, not a parameter, so the two rows of a pair share
the benchmark id and with it the corpus and draft length. It is not inferred
from the counters either: the drafter counters are checked against it
([§2.8.4](#284-submission-fields)). Every client records the mode it
**resolved**, and the server lifts it out of the opaque `runtime_flags` into
the typed column `runtime_speculative_enabled`, since a pairing splits on it; a
failure row carries it when the client resolved it before failing.

**Launch settings.** The flags that set speculation, the drafter and the slot
count are derived from the cell and the parameters, so `raw` may not carry
them; with speculation off it may carry no speculation flag at all, since that
would make the baseline speculative. A fork's kernel switches go in `envs`,
whose values are redacted to bare keys on the row as on every cell; the
authored values survive in `requested_runtime_flags`, so pair on that column
when a switch is part of the launch. The example plans show working cells:
[llama.cpp](../examples/plans/llamacpp-macos-vl-spec-decode.toml),
[MLX](../examples/plans/mlx-macos-vl-spec-decode.toml) and
[SGLang](../examples/plans/sglang-linux-vl-spec-decode.toml).

`attempt_timeout_seconds` bounds each sample with all its turns, and the
warm-up is one more attempt. A run on battery is recorded, not refused: the
row's `device_power_state` says so.

#### 2.8.4. Submission fields

The fields are the `vl_spec_decode_*` ones of `upload.rs`
(`crates/pipette-plan-types/src/submission/upload.rs`), checked in
`validate_vl_spec_decode` (`crates/pipette-pipeline/src/submission.rs`).

**Counters, not rates.** The accept-length convention differs between runtimes
and papers, so the wire carries what was counted and the server derives its
columns. Only counters no other counter implies are on the wire: a field that
is arithmetic on its neighbours is two chances to disagree about one fact.

**Two clocks.** `prompt_ms` and `predicted_ms` are the runtime's own
accounting; throughput uses `predicted_ms`, because tok/s is a property of the
host. `ttft_ms`, `decode_ms` and `e2e_ms` are the client's clock around the
request, with the queueing, upload and transport a user waits through.
`e2e_ms` is measured, not summed, so one below `ttft_ms + decode_ms` (less 0.1%
for `f32` rounding over many turns) is refused.

**The drafter fields** (`drafted_tokens`, `accepted_tokens`,
`turn_accept_length_sum`) are present exactly when `speculative_enabled` is
`true`. Absent, not zero, with speculation off: zeros would put a `0 / 0` in
the acceptance rate. A spec-off row carrying them is a baseline that
speculated; a spec-on row without them has no acceptance to report. Both are
refused.

**Refused, never clamped.** Every field the server divides by must be above
zero; `accepted_tokens` must not exceed `drafted_tokens` and must stay below
`generated_tokens` over the traversal; `turn_accept_length_sum` must lie in
`[0, turns × (parameter_draft_length + 1)]`, since a turn's accept length is 0
for a one-token reply and at most `k + 1`. A clamp would turn a misreporting
runtime into a plausible number no run produced; a refusal names the field and
the bound, and lets every derived metric be one unguarded division.

The decode forward count is the runtime's own and stays in the client's
record; `generated − accepted` is not that count, since `accepted` includes
drafts the stop token discarded. `observation_output_digest` is a digest, not a
count of matching turns, because greedy identity needs both rows' outputs and no
client holds both. `model_descriptor` is what names the drafter.

#### 2.8.5. Derived metrics

Per row, one division each (`vl_spec_decode_metrics` in
`crates/pipette-pipeline/src/score.rs`). `T` is `vl_spec_decode_turns`, and
every other name drops the `vl_spec_decode_` prefix.

| Metric | Row | Formula | Unit |
|--------|-----|---------|------|
| `decode_throughput` | every row | `generated_tokens / predicted_ms * 1000` | tokens/sec |
| `ttft_ms` | every row | `ttft_ms / T` | ms |
| `decode_ms` | every row | `decode_ms / T` | ms |
| `e2e_ms` | every row | `e2e_ms / T` | ms |
| `runtime_ttft` | every row | `prompt_ms / T` | ms |
| `runtime_e2e_ms` | every row | `(prompt_ms + predicted_ms) / T` | ms |
| `accept_length` | speculation on | `generated_tokens / (generated_tokens - accepted_tokens)`, the legacy pooled figure | tokens |
| `accept_length_per_request` | speculation on | `turn_accept_length_sum / T` | tokens |
| `draft_acceptance_rate` | speculation on | `accepted_tokens / drafted_tokens` | ratio |

A spec-off row is 6 rows in the warehouse, a spec-on row 9, and a failure the
same 6 or 9 when the client resolved its mode before failing, 6 when it never
did.

- `accept_length_per_request` is the column to read for a speculative row: a
  mean of ratios is not a ratio of sums, so it needs its own sum on the wire.
  It does not move with the host, so it is the cross-device sanity check.
  SGLang's native `spec_accept_length` keeps the prefill's token in and reads
  one higher.
- `accept_length` keeps the prefill in both terms and reads high by the
  discarded drafts, so it disagrees with `accept_length_per_request` by
  construction; it stays under its name so the intended-metric row counts stay
  stable.
- `decode_throughput` is pooled, all generated tokens over all generation time,
  never a mean of per-turn rates. The latency metrics are mean time per turn.
- No `value_stddev`: the traversal is the repetition.
- Every row carries the catalog's `dataset.subset` in
  `parameter_dataset_subset`, so a per-subset chart is a
  `GROUP BY parameter_dataset_subset`. The observation columns are
  [warehouse.md](warehouse.md#columns).

### 2.9. VLM Eval (Accuracy)

Measures VLM (Vision Language Model) accuracy on multimodal benchmarks such as
MME, MMStar, OCRBench, MMMU, RealWorldQA, MMBench, and PoPE. It follows the same
pipeline as text [Eval](#25-eval-accuracy), except for how the samples reach the
device: the device downloads them, images included, as a corpus
([below](#the-samples-a-device-runs-the-corpus)), generates completions, and
scoring happens server-side via the upstream evals server.

We run the **full** benchmark for each task (not a fixed subset). The exact
sample set is pinned via `parameter_dataset_version`, a dated semantic
version (e.g. `2026.10.1`) naming an immutable dataset build on the evals
server (each build pins the upstream VLMEvalKit TSV by MD5 and its own
content SHA-256), and the row count is recorded in
`parameter_sample_count`. A dataset rebuild that changes content MUST ship
under a new version so results filed under different versions are never
compared as equals.

Samples use the OpenAI multimodal message format: images are base64-encoded
data URIs in `image_url` content blocks. The device must use a multimodal chat
endpoint (`/v1/chat/completions`) that handles images natively.

A message is exactly `{role, content}`: `role` is `system`, `user` or
`assistant`; `content` is a string or an array of parts, each
`{"type": "text", "text": ...}` or `{"type": "image_url", "image_url": {"url": ...}}`.
mgmt refuses any other role or part type when it builds the corpus
(`dataset_build_failed`), so no device is handed a prompt it could not send.

#### Parameters

| Field | Type | Description |
|-------|------|-------------|
| `benchmark_type` | string | `vlm_eval` |
| `parameter_lmms_task` | string | lmms-eval / VLMEvalKit task name, used as the eval identifier on the upstream evals server. Known: `mme`, `mmstar`, `ocrbench`, `mmmu_val`, `realworldqa`, `mmbench_en_dev`, `pope`; another is kept as written |
| `parameter_dataset_version` | string | Pinned dataset version (e.g. `2026.10.1`), used as the dataset name on the upstream evals server |
| `parameter_sample_count` | integer | Number of samples in the full task set |
| `parameter_max_tokens` | integer | Maximum tokens for generation |
| `parameter_mcq_choices` | array of strings or absent | Allowed choices for multiple-choice prompts |
| `parameter_temperature` | number | Optional. Sampling temperature, within `[0.0, 2.0]` |
| `parameter_top_p` | number | Optional. Nucleus sampling mass, within `[0.0, 1.0]` |
| `parameter_top_k` | integer | Optional. Tokens the top-k cut keeps; `0` disables it. `≥ 0` |
| `parameter_min_p` | number | Optional. Minimum-probability cutoff; `0.0` disables it. Within `[0.0, 1.0]` |
| `parameter_presence_penalty` | number | Optional. Presence penalty; `0.0` disables it. Within `[-2.0, 2.0]` |
| `parameter_repeat_penalty` | number | Optional. llama.cpp's repeat penalty; `1.0` disables it. Within `(0.0, 2.0]` |
| `parameter_seed` | integer | Optional. Base RNG seed, from which `parameter_seed_rule` derives each sample's (see Execution below). Within `[0, 4294967295]` |
| `parameter_seed_rule` | string | Optional, and only beside `parameter_seed`. `per_sample_sha256`: each sample, and each repeat `<id>#k`, draws with a seed of its own (see Execution below). Absent, the base seed offset per repeat as [Eval's](#25-eval-accuracy) is, so every sample of an attempt shares one. Recorded in `benchmark_params` as `seed_rule`: a result that leaves it out of an entry naming one is refused, since the client that filed it drew by the old rule |
| `parameter_prompt_profile` | string | Optional. The model family whose prompts (VLMEvalKit's, or its model card's) the samples are worded in. Known: `internvl`, `internvl_r1` (InternVL3.5 with its R1 thinking system prompt), `granite_vision`, `minicpm_v`, `minicpm_v_cot`, `lfm_vl`, `lfm2_5_vl_3b`, `qwen3_5` (Qwen3.5's model-card answer format); another is kept as written. Absent, every model gets the dataset's own prompt |
| `parameter_image_tokens` | int | Optional. The visual tokens every image is given, for a family whose processor takes a token budget (Gemma 4's `max_soft_tokens`): the client passes it to llama.cpp as `--image-min-tokens` and `--image-max-tokens`, on the server and in the context calibration, and to vLLM as each request's `mm_processor_kwargs` `max_soft_tokens` (checked against the image tokens the server reports before the samples run), so each image is sized to it as the family's own processor sizes it. Absent, llama.cpp's default, which sizes a small Gemma 4 image far below the budget the model was evaluated with. Recorded in `benchmark_params` |

**Unset sampling is greedy.** An entry that pins none of the seven sampling
fields decodes greedily (`temperature = 0.0`) with every other sampler
neutral: `top_p = 1.0`, `top_k = 0`, `min_p = 0.0`, `presence_penalty = 0.0`,
`repeat_penalty = 1.0`, no seed. Each field it pins replaces only its own
neutral value, so an entry can follow VLMEvalKit's or a model card's
recommended decoding. Unlike [Eval](#25-eval-accuracy), an absent knob is
never left to the client or its runtime's default. An entry that pins any of
them is its own benchmark id, suffixed as an eval's is.

**A prompt profile rewords the prompts.** VLMEvalKit prompts some model
families differently from the dataset's own prompt, some model cards ask for
a particular prompt when benchmarking, and the published numbers come from
those prompts. An entry that sets `parameter_prompt_profile` is served samples
whose text the evals server rebuilds the way VLMEvalKit's wrapper or the
model card does for that family: mgmt builds the entry's corpus from the
samples fetched with `?prompt_profile=<name>`. Only the text changes; the
images, the dataset and the scoring stay the same. A name mgmt does not know is
passed through as written, and the evals server refuses one it does not build
(the corpus build fails and the probe reports the pin `gone`). An entry that
names a profile is its own benchmark id, as one that pins its sampling is.

**Whether a reasoning model thinks is a model flag**, as on a text eval: the
cell's model flags set `enable_thinking`
(`model_flags = [{ benchmark_type = "vlm_eval", model_type = "gguf_vision",
enable_thinking = true }]`, or `model_type = "torch"` on vLLM, where the client
sends it as the request's `chat_template_kwargs`). The run reports it as `model_flags`
(`enable_thinking=true`), the server stamps it as `requested_model_flags`, and
the scorer reads it from there (or, for a run the server did not queue, from
the entry's recipe), so a reasoning model's results are labelled in every row.
A model with no reasoning mode leaves it unset and its rows carry none.
InternVL3.5, whose thinking is its R1 system prompt rather than a template
switch, declares `enable_thinking = true` beside the `internvl_r1` profile.
The entry's recipe says which: a cell may not choose.

#### Whose settings an entry holds: the recipe

An entry's prompt profile, sampling and length budget are one model family's
evaluation settings, so every catalog entry also says whose they are, and
where each comes from:

```toml
[recipe]
family          = "Qwen3.5 0.8B / 2B"
models          = [{ repo = "unsloth/Qwen3.5-0.8B-GGUF" }, { repo = "unsloth/Qwen3.5-2B-GGUF" }]
enable_thinking = true
sources         = ["https://huggingface.co/Qwen/Qwen3.5-0.8B", "https://huggingface.co/Qwen/Qwen3.5-2B"]
```

| Field | Description |
|---|---|
| `family` | The model family, as a report names it |
| `models` | Each Hugging Face repo the settings are for, `org/repo_name` (matched without regard to case, at any revision): every gguf in it, so a quantization grid needs no more lines, or, for a vLLM cell, the repo's own (`torch`) weights at its root. `mmproj` optionally names the one projector file the cell must load, for a gguf repo that ships several; a line that names one covers that repo's ggufs alone |
| `enable_thinking` | The thinking mode every cell must state in its model flags: `true` for a family that thinks, absent for one with no thinking mode to set. Compared exactly: an unstated mode is not the recipe's |
| `sources` | `https` pages the settings come from: the vendor's model card, or the VLMEvalKit code the vendor contributed, at a pinned commit |
| `languages` | An asr_eval recipe's only (a vlm_eval recipe with one fails to load): the speech-recognition languages the card declares, which mark the cells outside them ([§2.12](#the-languages-a-card-declares-marked-cells)) |

The settings are each vendor's own: the decoding its model card recommends for
the published numbers, or the VLMEvalKit wrapper it contributed. A setting no
public source gives (an output budget, say) is the catalog's choice, and the
entry's comment says so.

**A cell runs only its entry's recipe.** Ingestion refuses a job whose model is
not from a repo the recipe lists (or not from Hugging Face at all), whose
projector is not the one it names, or whose `enable_thinking` is not the
recipe's (`400`, "`spec` is off `<id>`'s recipe: …", naming what the recipe
says). It reads only the spec's `model` and `model_flags` for this, so a spec
whose runtime it cannot otherwise parse is held to the recipe too; one whose
model it cannot read whole (a field this build does not know) or whose flags
are for another cell is refused rather than queued unchecked; and a model
imported into the vault is judged by its Hugging Face origin. It also
refuses a model that two entries for the same task and dataset version both
cover, until the catalog says which: a model has one score per task. The client applies the same rule before it downloads a corpus, so a run
nothing queued (`pipette benchmarks run`) is held to it too. Every catalog
entry carries a recipe (an entry without one, with a source that is not an
`https` URL, or listing a repo twice fails to load); a local definition, which
carries its samples inline, carries none. The recipe is not a parameter: it
decides who may run an entry, not what a run measures, so it is not part of
`benchmark_params` or of a run's resume identity.

**The runtime cannot override a recipe.** A vlm_eval cell's `raw` llama-server
flags may not carry any flag the entry owns: a sampler or its order
(`--temp`, `--top-k`, `--samplers`, `--repeat-last-n`, `--dynatemp-range`,
`--ignore-eos`, `--logit-bias`, `--grammar`, …), the length cap (`-n`), the chat
template or its kwargs (`--chat-template-file`, `--chat-template-kwargs`,
`--jinja`), thinking (`--reasoning`, `-rea`, `--reasoning-effort`, …),
special tokens in the reply (`-sp`), how the reply is parsed
(`--skip-chat-parsing`), a JSON schema (`-jf`), the model's metadata
(`--override-kv`, which can replace its chat template), another model,
projector or adapter (`-mm`, `-hf`, `--lora`, `--control-vector`), the
model's positions (`--rope-*`, `--yarn-*`), context shifting, a drafter (any
speculation flag), the projector's image budget (`--image-min-tokens`,
`--image-max-tokens`), or a preset that sets any of these. Each is refused as reserved when the flags are read, in either
spelling llama.cpp parses (`--top_k` is `--top-k`). Nor may the cell's `envs`
set any `LLAMA_ARG_*` variable, which llama-server reads before its argv: the
typed knobs and `raw` set everything else a cell may. Flags that move only
speed or memory (`-ub`, `--cache-type-k`, `--parallel`, …) stay the cell's.

On vLLM the rule is an allowlist, since vLLM's command line is too wide, and
changes too fast, to close a recipe by naming what may not be set: a cell's
`raw` may carry only flags that move speed, memory, device placement or
logging (`--gpu-memory-utilization`, `--max-num-seqs`, `--enforce-eager`,
`--compilation-config`, `--trust-remote-code`, …; not `--limit-mm-per-prompt`,
which also takes per-image sizes), by their
full names (an underscored spelling, `=value` and a key inside an allowed JSON
flag are read as vLLM reads them). Every other flag is refused, and the commonest
that change answers are named as reserved in the refusal: the sampling defaults
(`--generation-config`), the chat template and its kwargs, the image
processor's kwargs and `--trust-request-mm-kwargs` (the client sends the
recipe's image budget itself), quantization, the model implementation, a
quantized KV cache, a weights directory (`--download-dir`), the reasoning parsers
and `--config`. The text eval cells'
`raw` is unchanged, and so is their denylist. The cell's `envs` are an
allowlist too: device selection (`ROCR_VISIBLE_DEVICES`, …), threads, a few
collective-library settings (`NCCL_DEBUG`, `NCCL_SOCKET_IFNAME`, …, never its
plugins or files), logging and cache locations, since vLLM
reads `VLLM_*` variables that redirect the weights, load plugins or pick
kernels. A vlm_eval job's runtime and benchmark flags are refused at ingestion
unless they are tagged `vlm_eval`, so another cell's rules cannot apply to it.
`repetition_detection`, a text eval cell's stop, is not a vlm_eval cell's knob.

A recipe names repos, not revisions or files: the plan pins the revision and
the gguf, and every row records both in its model reference, so which weights
a score came from is always on the row.

The catalog's entries, one per (family, benchmark), are not in this
repository: they are organization data. A deployment puts them in its
organization's private catalog (`pipette-mgmt orgs benchmarks put <org>
<file>`), not the public one: several datasets allow
research use but not redistribution, and an entry's corpus, images included,
is served to every device that can read the entry. A private entry's corpus is
built and probed like a public one's, and served only to the organization's
devices. The two-recipes check counts only entries a filer could also name:
public ones and the same organization's.

#### The samples a device runs: the corpus

The evals server serves a task's samples with every image inline as a `data:`
URI, so an image several questions share is repeated once per question; POPE's
5,127 questions over 500 images come to 1.1 GB of JSON. A catalog entry
therefore pins its samples as a **`vlm-eval-corpus/1`** corpus, which the
device downloads from `GET /datasets/{benchmark_id}` like a `vl_spec_decode`
corpus ([dataset-delivery.md](dataset-delivery.md#the-corpus-tar)): the same samples, each image stored
once under `media/`, packed by the scores service and served by mgmt only while
a fresh probe finds the evals server still serving them.

```toml
benchmark_type            = "vlm_eval"
parameter_lmms_task       = "mmstar"
parameter_dataset_version = "2026.10.1"
parameter_sample_count    = 1500
parameter_max_tokens      = 32768
parameter_prompt_profile  = "qwen3_5"

[dataset]
format  = "vlm-eval-corpus/1"
adapter = "evals-server@1"
digest  = "…"
bytes   = …

[dataset.upstream]
source          = "evals_server"
eval_id         = "mmstar"
dataset_version = "2026.10.1"
prompt_profile  = "qwen3_5"
identity        = "115955fff4f95d524c81964dbe712b97ff3e8443ff180df38e4db9531aa3da72"
```

| Field | Description |
|---|---|
| `format` | `vlm-eval-corpus/1` |
| `adapter` | `evals-server@1`: the evals server's `/samples`, each `data:` image moved into `media/` |
| `digest`, `bytes` | sha256 and size of the packed tar, as for every corpus |
| `upstream.source` | `evals_server`: the deployment's evals server (`evals_server_url`); the pin names content, not a host |
| `upstream.eval_id`, `upstream.dataset_version`, `upstream.prompt_profile` | Must equal the entry's `parameter_lmms_task`, `parameter_dataset_version` and `parameter_prompt_profile`, or the entry fails to load: the corpus must hold the samples the scorer grades the entry on. Each is one plain name (letters, digits, `.`, `_`, `-`) |
| `upstream.identity` | The evals server's digest of those samples, the hex of `GET …/samples/digest`: SHA-256 over each sample's canonical JSON (keys sorted, compact, UTF-8) and a newline, in served order |
| `upstream.license` | Leave it out: the scores service's package manifest has none, and `dataset-cache build` refuses a pin whose upstream differs from its package's |

Every catalog entry pins a corpus; an entry without one fails to load, and
`GET /benchmarks/{benchmark_id}` no longer carries a vlm_eval's samples. The
scores service lists the three hashes and `bytes` of each profile's corpus in
its index, `scores-packages/index/<scores version>/<eval_id>/<dataset_version>.json`
([cli.md](cli.md#pipette-mgmt-dataset-cache-probebuildpins) shows how to copy
them).

**Lossless, and checked twice.** The scores service packs the corpus from the
samples it serves and stores it only once the packed lines and media rebuild
samples of the same digest. `dataset-cache build` registers it without a
download: the package must be the pinned `bytes`, its manifest must name this
pin, and the evals server must still report `upstream.identity`. The device
repeats the check before it runs: the tar must hash to `digest` and its rebuilt
samples to `upstream.identity`. **Unlike `vl_spec_decode`, a mismatch fails the run**: a
throughput number over another corpus is still a measurement, but answers to
prompts the scorer does not hold would be graded against the wrong questions.

**The corpus a client receives** is an uncompressed tar with sorted entries and
fixed metadata:

| Entry | Content |
|---|---|
| `manifest.json` | `format`, `adapter`, the `upstream` table, `samples` and `media` counts |
| `samples.jsonl` | One sample per line, in served order: `{"id", "messages": [{"role", "content"}, …]}`. `content` is a string, or parts `{"type": "text", "text"}` and `{"type": "image", "path", "mime", "bytes"}` |
| `media/<sha256>.<ext>` | Each distinct image once, named by the sha256 of its bytes |

An image part rebuilds as `{"type": "image_url", "image_url": {"url":
"data:<mime>;base64,<standard base64 of the file>"}}`, byte for byte the URI the
evals server sent. The device submits the tar's sha256 as
`observation_dataset_digest`, and the row records it with
`observation_dataset_digest_matched`.

**Scored only as the corpus it pins.** mgmt accepts a `vlm_eval` submission
for an entry that pins a corpus only when its `observation_dataset_digest` is
the entry's pinned `digest` (a `400` otherwise), checks it again at scoring,
and sends the pinned `upstream.identity` to `/score` as `samples_digest`; the
evals server refuses (`409`) if it no longer serves those samples. A refusal at
scoring leaves the job queued and logged, as any scoring error does, until it
is parked ([storage.md](storage.md#4-submission-contract)), so answers are never
graded and stored against prompts the model was not sent.

A client's own local definition (the `vlm_eval_smoke` a device seeds) carries
its samples inline in `samples` instead and pins no corpus; a definition
carrying both is refused.

#### Execution

1. Load the VLM. On llama.cpp (`model_type = "gguf_vision"`) that is the main
   model GGUF at the target quantization and a multimodal projection model
   (llama-server's `--mmproj`); on vLLM (`runtime_type = "uv_vllm"`,
   `model_type = "torch"`) it is a Hugging Face repo's own weights and
   processor, served at `--generation-config vllm` so a sampler a request
   leaves out is vLLM's neutral one, never the repo's `generation_config.json`.
2. Fetch the definition via `GET /benchmarks/{benchmark_id}`, and refuse the
   cell unless it runs the entry's recipe. Download the entry's corpus from
   `GET /datasets/{benchmark_id}`, check it against both pins, and rebuild its
   samples: each has an `id` and a `messages` array in OpenAI chat format,
   shaped as above, worded for the entry's prompt profile when it names one;
   messages may contain `image_url` content blocks with base64-encoded images.
3. For **each sample** in order:
   - Sample as the entry says: each pinned field's value, and the greedy,
     neutral value above for each one it leaves out. With `parameter_seed`
     set, derive the sample's seed by the entry's rule
     (`VlmEvalBenchmark::sample_seed`). With `parameter_seed_rule =
     "per_sample_sha256"`, send the first four bytes, read big-endian, of the
     SHA-256 of the UTF-8 bytes of `<parameter_seed>|<sample id>`, the seed
     in decimal: seed `0` and sample `élément-3#1` give `1252465368`, seed
     `7` and sample `图像-2` give `225674150`. Without
     a rule, derive it as Eval does. One seed shared by every sample is not
     neutral: vLLM turns a request's seed into a noise vector over the
     vocabulary, so a shared seed favours the same token ids across the whole
     dataset. A new seeded entry names `per_sample_sha256`; the rule-less
     form is what entries published before it ran.
   - Set `max_tokens` to `parameter_max_tokens`.
   - If `parameter_mcq_choices` is present, use constrained generation (a
     constrained grammar / logit mask) to restrict output to a **single token**
     from the allowed choices (e.g. `["A", "B", "C", "D"]`), and set
     `max_tokens = 1` regardless of `parameter_max_tokens`.
   - Send the full `messages` array (including image content) to the
     `/v1/chat/completions` endpoint, which handles multimodal content natively.
     Do **not** use a separate `/apply-template` + `/completion` split.
   - Collect the generated text as `completion`.
4. Submit all completions in a single `POST /benchmarks` request with the
   `completions` array containing `{id, completion}` for every sample.

Submit exactly one answer for **every** sample, even if the model produces
empty or nonsensical output: an answer the model gave, however wrong, is
scored; a sample without one is not a result. The server takes a `vlm_eval`
submission only when it holds `parameter_sample_count` rows, one per distinct
`id`, none of them failed (`stop_reason = "failure"`, or the legacy `failed`
flag): any other is refused with a `400` when it arrives, so the client keeps
its checkpoint. Scoring holds the same rule on the rows as stored, before
anything collapses a repeated id, so a body queued another way is never
published either. pipette's runner
resends a failed sample (up to three attempts, kept across runs by its
checkpoint) and does not submit a run that still lacks an answer; the
incomplete-run override text evals have does not apply to `vlm_eval`.

#### Submission fields

Identical to text [Eval](#25-eval-accuracy): a `completions` array of
`{id, completion}` objects (plus the optional `failed` / `failed_reason`
fields).

#### Derived metrics

| Metric | Formula | Unit |
|--------|---------|------|
| `accuracy` | `correct / total` over every sample, as for `eval` | ratio |
| `headline_score` | the scorer's `context["accuracy"]`: the task's official headline, 0–1 | ratio |

`accuracy` is the per-sample hit rate on every task, so it compares across
`eval` and `vlm_eval`. `headline_score` is what the VLMEvalKit/lmms-eval
leaderboard reports for the task, rescaled to 0–1, and **does not mean "hit
rate" for every task**; read it per `parameter_lmms_task`:

| `parameter_lmms_task` | `headline_score` semantics (0–1) | `leaderboard_score` (scorer context) |
|---|---|---|
| `mmstar`, `mmmu_val`, `realworldqa` | micro accuracy over the full dataset | ×100 |
| `mmbench_en_dev` | CIRCULAR accuracy: a base question counts only if **all** its rotations are correct | ×100 |
| `pope` | **F1** (yes = positive class; plain accuracy is in the scorer context) | ×100 |
| `mme` | summed MME score ÷ 2800 (perception/2000 + cognition/800, acc + acc_plus per category) | MME total (0–2800) |
| `ocrbench` | Final Score ÷ 1000 (fixed denominator) | Final Score (0–1000) |

Coverage policy: every headline is over the **full pinned dataset**, and
only a submission that answers all of it is scored (above). The evals server
holds the same line: it refuses a `vlm_eval` request that does not answer
each of its samples once, and a reply that is missing the headline ratio,
or that counts samples unanswered (`context["samples_missing"]`), is not
finalized.

Methodology invariants (what makes results comparable across models): every
model run on an entry is one its recipe covers, and gets the same prompts:
VLMEvalKit's dataset-default prompts at the pinned commit, or the family's
VLMEvalKit or model-card prompts where the entry names a prompt profile (the
only system message is one a profile adds, as InternVL3.5's R1 prompt); the
same decoding, the entry's sampling with every other sampler neutral, in
the recipe's thinking mode; answer extraction is deterministic, with **no
LLM judge and no random choice**: a reasoning model's reasoning is removed,
VLMEvalKit's own matcher reads the answer first, so every answer it reads is
scored as VLMEvalKit scores it, and only an answer it cannot read (where
VLMEvalKit would ask an LLM judge) goes to pipette-scores' fixed fallback
readers (an explicit answer statement, `"answer": "C"` included, a
`\boxed{}` answer, an answer given first, the last line, a bare `"B"`
included), each counted as a fallback read; an answer none of
them reads scores as wrong (so a score can read below a published VLMEvalKit
number that a judge helped);
the chat template comes from the model's own GGUF metadata (llama.cpp
runtimes ≥ b8814 render it via Jinja by default, so pin the runtime version
in results for reproducibility).

Scoring also produces per-sample results stored as Parquet. For VLM samples the
`messages` column keeps every message and text part but drops the `image_url`
parts, whose base64 images are too large to store; a message whose content was
only an image keeps an empty parts array. The stored prompt is the one the
scorer echoes, the dataset's own, even where the entry names a prompt profile.
See
[warehouse.md § Eval sample results](warehouse.md#2-eval-sample-results-contract).

### 2.10. ASR Throughput

Measures how fast an audio-capable language model turns one clip of speech,
and any text beside it, into generated tokens: the clip passes through the audio
encoder and projector, then the language model prefills the embeddings (with the
model's transcription prompt and the text) and decodes. It is the audio
counterpart of [VL Throughput](#26-vl-throughput) and reports the same four
metrics, so the two read side by side.

The clip is synthetic, its length and format set by the definition (see
[The input clip](#the-input-clip)). How many tokens a clip becomes depends on
its length and never its content, so the workload is fixed by
`parameter_audio_duration_ms`. The client counts those tokens exactly and
reports them with the timings. The client-side method is documented in the
client repo's `docs/methodology/asr-throughput.md`.

`parameter_text_tokens` adds text of exactly that many tokens to the user turn,
beside the clip and the model's own ask, as `vl_throughput`'s does beside an
image: the clip alone is transcription, and a thousand tokens beside it stand
for the instructions or tool schemas an app sends with the audio (audio to
function calling, summarization). The client builds it from the shared seed
passage to exactly `parameter_text_tokens` under the model's own tokenizer.

#### The deployment's ladder

The ASR entries are in neither [`examples/benchmarks/`](../examples/benchmarks/)
nor the deployment's catalog yet, so a server serves none until one is added to
its benchmarks prefix. The ladder runs every clip length with and without text,
as VL's ladder runs `text0` and `text1024`:

| | Values |
|---|---|
| `parameter_audio_duration_ms` | 2500, 5000, 15000, 29900, 119900 |
| `parameter_text_tokens` | 0, 1024 |
| `parameter_decode_tokens` | 256 |

Twenty entries, ten per type, at 16 kHz mono, named
`asr_throughput_<ms>ms_text<n>_decode256` and
`asr_max_memory_<ms>ms_text<n>_decode256`: both types run the same ladder.
One rung of each, as files in `{data_dir}/benchmarks/`:

```toml
# asr_throughput_29900ms_text1024_decode256.toml
benchmark_type                 = "asr_throughput"
parameter_audio_duration_ms    = 29900
parameter_audio_sample_rate_hz = 16000
parameter_audio_channels       = 1
parameter_text_tokens          = 1024
parameter_decode_tokens        = 256
```

```toml
# asr_max_memory_2500ms_text0_decode256.toml
benchmark_type                 = "asr_max_memory"
parameter_audio_duration_ms    = 2500
parameter_audio_sample_rate_hz = 16000
parameter_audio_channels       = 1
parameter_text_tokens          = 0
parameter_decode_tokens        = 256
```

The four short rungs stay inside one 30 s window. Their top is 29.9 s, not
30 s, on purpose: at exactly 30 s, llama.cpp's multimodal layer opens a second,
empty 30 s window for the Whisper-family encoders that work in whole windows
(Qwen2.5-Omni and Voxtral on a stock build; llama.cpp issue 27697), so the clip
would time an empty window it does not hold. At 29.9 s every windowed encoder
stays inside one window, and Gemma 4 inside the 30 s its card documents.

The long rung, 119.9 s, fills four 30 s windows all but the last tenth of a
second. It stands for the long-form audio an app also sends (a voice note, a
meeting, a lecture) and shows how each encoder's cost and the KV cache grow
past one window, which the short rungs cannot. It sits just under a window
boundary and a whole second for the same reason the top short rung is 29.9 s:
at exactly 120 s a stock build opens a fifth, empty window for the windowed
encoders, and some families count more audio than their reference does. See
[Clips longer than 30 s](#clips-longer-than-30-s).

#### The input clip

Every `asr_throughput` and `asr_max_memory` definition states the clip's
format, and a client must send exactly that clip:

| Property | Value |
|----------|-------|
| Container | WAV (RIFF), sent as an OpenAI `input_audio` part with `format = "wav"` |
| Encoding | linear PCM, signed 16-bit little-endian |
| Sample rate | `parameter_audio_sample_rate_hz` |
| Channels | `parameter_audio_channels`, the same tone on each |
| Length | `parameter_audio_duration_ms`: `duration_ms * rate / 1000` samples per channel, rounded down where a millisecond is not a whole number of samples (44.1 kHz) |
| Content | a 440 Hz sine tone at 0.1 of full scale |

The encoding and the content are fixed here, not parameters: a clip that
differs in either (another codec, real speech) is a different benchmark with
its own `benchmark_type` or parameter, never a change under these ids.

16 kHz mono is what every speech encoder benchmarked here takes, both in
llama.cpp (`clip.cpp` fixes the rate per projector) and in the model's reference
feature extractor, so the deployment's entries use it. llama.cpp decodes the WAV
to mono float at the projector's rate before the prompt clock starts, so on
llama.cpp another rate or channel count changes the bytes sent but not the
encoder's input or the timings; a format matters for a runtime that converts
inside the timed window.

#### Parameters

| Field | Type | Description |
|-------|------|-------------|
| `benchmark_type` | string | `asr_throughput` |
| `parameter_audio_duration_ms` | integer | Length of the clip in milliseconds, at most 600000 |
| `parameter_audio_sample_rate_hz` | integer | Sample rate of the clip, 8000 to 48000 |
| `parameter_audio_channels` | integer | Channels of the clip, 1 or 2 |
| `parameter_text_tokens` | integer | Text tokens in the user turn beside the clip and the model's ask (default 0 = the clip and the ask alone) |
| `parameter_decode_tokens` | integer | Number of tokens to generate, N, 2 to 8192: the first comes out of the prefill, so the timed decode window covers the N−1 steps after it, which the client scales to N (see `asr_predicted_ms`) |

#### Clips longer than 30 s

The client's methodology (`docs/methodology/asr-throughput.md`, "Clips Longer
Than 30 s") compares each family's audio-token count past one 30 s window with
its reference's. On the client's ASR build of llama.cpp most families' counts
match their reference's there; Qwen3-ASR and Qwen3-Omni stay slightly over, by
the same rounding they show on short clips. Each row's `asr_audio_tokens` says
what was prefilled.

Gemma 4's model card documents at most 30 s of audio, and its E2B and E4B
processors cut a longer clip there, while llama.cpp encodes the whole clip.
Both ASR types run such a clip as a speed and memory scenario, and its row
carries `client_extras.asr_beyond_model_audio_limit = true`
(`observation_asr_beyond_model_audio_limit`): **beyond the model's documented
30 s audio limit; transcription quality not established there, and no
reference count past 30 s** (12B's processor does count the whole clip, and
llama.cpp matches it, but the card's limit is the same). Compare such rows as
the scenario they are, labelled, not as the model's documented use. The
quality benchmark keeps Gemma 4's 30 s cut. The client refuses a Gemma 4 clip
of a whole number of 30 s windows at a rate other than 16 kHz, which can
resample a sample past the last window, a window the encoder cannot encode.

#### Runtime flags

Both ASR cells (`asr_throughput` and [`asr_max_memory`](#211-asr-peak-memory))
run llama-server with one slot, thinking off and the model family's own chat
template and kwargs: the ask is part of the prefill this benchmark times. So
their `raw` may not carry the slot count (`--parallel`, `-np`), a reasoning
flag (`-rea`, and every `--reasoning*` and `--no-reasoning*` name) or a
template flag (`--jinja`, `--no-jinja`, `--chat-template`,
`--chat-template-file`, `--chat-template-kwargs`), and their `envs` may not
forward a name starting `LLAMA_ARG_N_PARALLEL`, `LLAMA_ARG_REASONING`,
`LLAMA_ARG_THINK`, `LLAMA_ARG_JINJA`, `LLAMA_ARG_CHAT_TEMPLATE` or
`LLAMA_CHAT_TEMPLATE_KWARGS` (the kwargs' name before llama.cpp b9360), bare or
with a value, in any case (Windows reads env names in any case). A raw
name is read as llama.cpp reads it: the name before any `=`, and `_` for `-`
in a long name (`--chat_template_file=t.jinja` is `--chat-template-file`).
The plan is refused when it is parsed
(`LlamacppCliStockTools::RESERVED_TEMPLATE_DERIVED`,
`RESERVED_ASR_ENV_PREFIXES` and `asr_refuses_raw` in `pipette_plan_types`), and
the client refuses the reasoning and template flags too. The other llama-server
cells keep these, bar the raw reasoning flags every server cell types as knobs
and the raw slot count a decision cell types as `parallel`
([§2.13](#213-decision-latency)).

#### Submission fields

The field names carry an `asr_` prefix because the client's result type is
untagged and these are the same quantities as VL Throughput's.

| Field | Type | Description |
|-------|------|-------------|
| `asr_prompt_tokens` | i32 | Tokens processed during the prompt phase (audio + text + instruction + template), as reported by the runtime |
| `asr_audio_tokens` | i32 | Audio-only portion of `asr_prompt_tokens`, counted by the runtime's multimodal layer. With `parameter_text_tokens` it must be less than `asr_prompt_tokens`, which holds the template's tokens too |
| `asr_prompt_ms` | f32 | Prompt processing time in milliseconds (audio encoding + LLM prefill) |
| `asr_prompt_ms_stddev` | f32 (optional) | Standard deviation of `asr_prompt_ms` across repetitions |
| `asr_predicted_ms` | f32 | Generation time in milliseconds for all N = `parameter_decode_tokens` steps: the N−1 timed steps after the first token, scaled by N/(N−1), as VL Throughput's `predicted_ms` is |
| `asr_predicted_ms_stddev` | f32 (optional) | Standard deviation of `asr_predicted_ms` across repetitions |
| `total_time_ms` | f32 (optional) | The request's span on the client's clock, as [VL Throughput](#26-vl-throughput) sends it; a client that does not time the request sends none |
| `total_time_ms_stddev` | f32 (optional) | Standard deviation of `total_time_ms` across repetitions |
| `client_extras.asr_context_sizing` | string | How the context was sized: `exact` (from the audio tokens the runtime counted for this clip), `upper_bound` (from an upper bound, when it could not count them) or `pinned` (the cell set `ctx_size`) |
| `client_extras.asr_audio_tokens_source` | string | Where `asr_audio_tokens` came from: `calibrated` (the runtime's own count, marker-free) or `measured` (the prompt with the clip less the same prompt without it, markers included) |
| `client_extras.asr_beyond_model_audio_limit` | bool | `true` when the clip is longer than the model's own documentation says it takes (Gemma 4: 30 s), so the row is a speed scenario whose transcription quality is not established (see [Clips longer than 30 s](#clips-longer-than-30-s)); `false` within the limit or for a model that documents none. Required, so a past-the-limit row cannot pass as a supported one |

The `client_extras` keys sit in the opaque `client_extras` object, which
is otherwise stored as sent, but mgmt reads these three
(`pipette_plan_types::AsrClientExtras`) because they decide what a row means.

A body missing any of the four required measurements or any of the three
`client_extras` keys, holding a value of any of them mgmt does not know
(the limit flag must be a JSON boolean), whose
`asr_audio_tokens` plus the entry's `parameter_text_tokens` is not less than
`asr_prompt_tokens`, or whose two keys are
a pair no client produces, is refused at intake. The pairs a client produces
are `exact` with `calibrated` (the context is sized from the count it
reports), `upper_bound` with `measured` (there was no count to size from), and
`pinned` with either (the plan sized the context).

#### Derived metrics

| Metric | Formula | Unit | `value_stddev` |
|--------|---------|------|----------------|
| `ttft` | `asr_prompt_ms` | ms | `asr_prompt_ms_stddev` |
| `prefill_throughput` | `asr_prompt_tokens / asr_prompt_ms * 1000` | tokens/sec | `prefill_throughput * asr_prompt_ms_stddev / asr_prompt_ms` |
| `decode_throughput` | `parameter_decode_tokens / asr_predicted_ms * 1000` | tokens/sec | `decode_throughput * asr_predicted_ms_stddev / asr_predicted_ms` |
| `end_to_end_latency` | `total_time_ms`, only when submitted | ms | `total_time_ms_stddev` |

The same metrics as VL Throughput: no `e2e_latency` (the two phases summed), and
`end_to_end_latency` only from a client that timed the whole request.

As with VL Throughput, the measured token counts are **observations, not
metrics**: each encoder makes its own number of tokens of the same clip.
Each scored row carries them as observation columns:

| Observation column | Source | Unit |
|--------------------|--------|------|
| `observation_asr_throughput_prefill_tokens` | `asr_prompt_tokens` | tokens |
| `observation_asr_throughput_audio_tokens` | `asr_audio_tokens` | tokens |
| `observation_asr_context_sizing` | `client_extras.asr_context_sizing` | `exact`, `upper_bound` or `pinned` |
| `observation_asr_audio_tokens_source` | `client_extras.asr_audio_tokens_source` | `calibrated` or `measured` |
| `observation_asr_beyond_model_audio_limit` | `client_extras.asr_beyond_model_audio_limit` | boolean |

The clip's length and format are recorded in `parameter_audio_duration_ms`,
`parameter_audio_sample_rate_hz` and `parameter_audio_channels`, and the text
beside it in `parameter_text_tokens`, the column VL's text fills.

The plan report compares like with like. ASR throughput's timings and token
counts draw only `calibrated` rows: a `measured` count includes the audio
markers, and unless the cell pinned the context, it was sized to an upper
bound. A pinned `ctx_size`
is a flag the cell asked for, so those rows chart in a column of their own.
ASR swap, like ASR peak memory, draws only `exact` rows. Each tab says how many
of its jobs it left out. A point from a row past the model's documented audio
limit stays in the comparison, marked on the chart and labelled in its tooltip
and in the Jobs table.

---

### 2.11. ASR Peak Memory

Measures peak host, GPU, and NPU memory for one audio clip through an
audio-capable language model: the LLM weights plus the resident audio
encoder/projector plus the audio-token KV cache. It is the audio counterpart of
[VL Peak Memory](#27-vl-peak-memory) and reports the same fields, counter
semantics, and derived metrics as [Peak Memory Usage](#24-peak-memory-usage).
Only the workload differs: one clip of `parameter_audio_duration_ms` (the same
[input clip](#the-input-clip) as ASR Throughput) and `parameter_text_tokens` of
text beside it, through the audio encoder, then `parameter_decode_tokens`
decoded. The context holds the text and the output, so the peak includes the
KV cache the decode fills: the same workload as the ASR Throughput cell with
the same parameters. The deployment's ladder is ASR Throughput's
([The deployment's ladder](#the-deployments-ladder)). The client sizes the context from the
**exact** number of audio tokens the clip becomes on that model's encoder when
the runtime can count them, so the KV cache carries no audio that is not there.
When it cannot (no counting helper in the runtime), the context is sized from an
upper bound and the peak includes KV for audio the clip does not have; a cell
can also pin `ctx_size`. The row says which in
`client_extras.asr_context_sizing` (`exact`, `upper_bound` or `pinned`), which
mgmt requires, types and stores as `observation_asr_context_sizing`, so only
`exact` rows are compared as the clip's own peak (the plan report draws only
those, and says how many of the jobs they are). A pinned context too small for
the clip is refused by llama-server and the cell fails rather than measuring a
shorter clip.
Full methodology in the client repo's `docs/methodology/asr-max-memory.md`.

#### Parameters

| Field | Type | Description |
|-------|------|-------------|
| `benchmark_type` | string | `asr_max_memory` |
| `parameter_audio_duration_ms` | integer | Length of the clip in milliseconds, at most 600000 |
| `parameter_audio_sample_rate_hz` | integer | Sample rate of the clip, 8000 to 48000 |
| `parameter_audio_channels` | integer | Channels of the clip, 1 or 2 |
| `parameter_text_tokens` | integer | Text tokens beside the clip, as in ASR Throughput (default 0) |
| `parameter_decode_tokens` | integer | Tokens decoded after the prompt, 2 to 8192, as in ASR Throughput (required) |

#### Submission fields

Same as [Peak Memory Usage](#24-peak-memory-usage): `max_host_bytes`,
`max_gpu_bytes` (optional), `max_npu_bytes` (optional). Include `model_descriptor`,
since the projector precision it records changes resident size. The resolved
context (`ctx_size`) arrives in the submission's `runtime_flags`. Plus
`client_extras.asr_context_sizing`, as in [ASR Throughput](#210-asr-throughput);
a body without a known value is refused at intake. `asr_audio_tokens_source` is
not required, as a peak reports no token count.
`client_extras.asr_beyond_model_audio_limit` is required as for ASR Throughput:
a peak for a clip past the model's documented audio limit is a hypothetical
memory scenario ([Clips longer than 30 s](#clips-longer-than-30-s)).

#### Derived metrics

| Metric | Formula | Unit |
|--------|---------|------|
| `max_host_usage` | `max_host_bytes` | bytes |
| `max_gpu_usage` | `max_gpu_bytes` | bytes (row omitted when null) |
| `max_npu_usage` | `max_npu_bytes` | bytes (row omitted when null) |

The clip's length and format are recorded in `parameter_audio_duration_ms`,
`parameter_audio_sample_rate_hz` and `parameter_audio_channels`, the text in
`parameter_text_tokens`, the decode count in `parameter_decode_tokens`, the
context sizing in
`observation_asr_context_sizing`, and the limit flag in
`observation_asr_beyond_model_audio_limit`.

---

### 2.12. ASR Eval (Error Rate)

Measures speech recognition on the nine public test sets of the Open ASR
Leaderboard's English average (huggingface/open_asr_leaderboard) and seven
FLEURS locales: English and the languages of the leaderboard's multilingual
FLEURS runs (German, French, Italian, Spanish, Portuguese, Dutch; its Armenian
is left out), a selection of `google/fleurs` locales that is pipette's own.
Both are scored by the leaderboard's own protocols (huggingface/open_asr_leaderboard
@ `62a457c5`, `normalizer/eval_utils.py`): the English sets by its English
protocol (its English normalizer on both sides, kaldialign alignment), and
FLEURS by its multilingual scoring (normalizer, number handling, alignment)
applied to FLEURS's own `transcription` references: its multilingual
normalizer (its English one for `en_us`) spells every number out in the clip's
language on both sides, so that digits and number words compare equal, then
its compound-pair alignment. The leaderboard's published FLEURS rows score
against its own cleaned copy of the references, so its numbers can differ
slightly. Every dataset is scored by word error rate. The evals server normalizes each reference and
transcript that way and reports the corpus error rate, summed edits over
summed reference units. It follows
the [Eval](#25-eval-accuracy) pipeline, except that the clips reach the device
as a corpus, as a [VLM Eval's](#29-vlm-eval-accuracy) images do, and the
result is an error rate, where lower is better.

Each sample is one clip as the model family's own runtime asks for it: the
evals server builds the request from the entry's prompt profile (its system
and user turns, and the clip as an `input_audio` part). A message's part is
`{"type": "text", "text": ...}` or
`{"type": "input_audio", "input_audio": {"data": <base64>, "format": "wav" | "flac" | "mp3" | "ogg"}}`.
A sample may also carry `chat_template_kwargs`, an object the device passes
through on its request unchanged (a Voxtral clip's `transcription` and
`language`).

**The samples are a corpus.** A clip is its audio (an English set is
gigabytes), so `GET /benchmarks/{benchmark_id}` never carries an asr_eval's
samples and reads nothing upstream for the entry. Every catalog entry pins its
samples as an **`asr-eval-corpus/1`** corpus, which the device downloads from
`GET /datasets/{benchmark_id}` as it does a vlm_eval's
([below](#the-samples-a-device-runs-the-asr-eval-corpus)), and every entry
carries a `[recipe]` with thinking off ([below](#whose-settings-an-asr_eval-entry-holds-the-recipe)).

#### Parameters

| Field | Type | Description |
|-------|------|-------------|
| `benchmark_type` | string | `asr_eval` |
| `parameter_asr_task` | string | The evals server's eval id. Known: the Open ASR Leaderboard (English) sets in its column order, `asr_esb_ami_cleaned`, `asr_esb_earnings22_cleaned_aa_chunked`, `asr_esb_gigaspeech_cleaned`, `asr_esb_librispeech_test_clean`, `asr_esb_librispeech_test_other`, `asr_esb_spgispeech`, `asr_esb_urgent2024`, `asr_esb_monsoon_en_in`, `asr_esb_voxpopuli_cleaned_aa` (word error rate; the `asr_esb_` prefix, from the leaderboard's ESB lineage, keeps the ids stable), and `asr_fleurs_<locale>` for `en_us`, `es_419`, `pt_br`, `de_de`, `fr_fr`, `it_it`, `nl_nl` (word error rate too); another is kept as written |
| `parameter_dataset_version` | string | Pinned dataset version (e.g. `2026.10.1`), the dataset name on the evals server |
| `parameter_sample_count` | integer | Rows in the evals server's dataset, the samples the Open ASR Leaderboard's row filter later excludes included: the corpus's sample count. Not the count of scored samples, which leaves those out (AMI and GigaSpeech hold such rows) |
| `parameter_prompt_profile` | string | Required. The model family whose request each clip becomes, and whose answer cleanup the scorer applies. Known: `gemma4`, `qwen25_omni`, `voxtral`, `minicpm_o`, `lfm25_audio`, `lfm3`; another is kept as written, and the evals server refuses one it does not build. Every profile runs every task: a cell in a language its card does not declare is marked, not refused ([below](#the-languages-a-card-declares-marked-cells)) |
| `parameter_max_tokens` | integer | Maximum tokens for generation |
| `parameter_temperature`, `parameter_top_p`, `parameter_top_k`, `parameter_min_p`, `parameter_repeat_penalty`, `parameter_seed`, `parameter_seed_rule` | | Optional, bounded as [VLM Eval's](#29-vlm-eval-accuracy). Unset is the profile card's value, else off (`AsrEvalBenchmark::effective_decoding`): Gemma 4's card samples at temperature `1.0`, top_p `0.95`, top_k `64` |
| `parameter_num_beams` | integer | Optional. Beam search width, within `[2, 8]` (`1` is refused: an entry without the field decodes without beams). `minicpm_o` only. The card's recipe is `3`; another width is the entry's own deviation from it |
| `parameter_beam_repetition_penalty` | number | Optional. The beam search's repetition penalty as Transformers applies it after `log_softmax`; `1.0` disables it. Within `(0.0, 2.0]`. Unset is the card's `1.2` |
| `parameter_beam_length_penalty` | number | Optional. A finished beam's summed log-probability is divided by its length to this power; `1.0` is the mean. Within `[-2.0, 2.0]`. Unset is the card's `1.0` |

**What each profile may pin, and what an unpinned setting runs at**, are
`AsrEvalBenchmark::check_decoding` and `AsrEvalBenchmark::effective_decoding`
in `crates/pipette-plan-types/src/benchmark/asr_decoding.rs`: one table, so mgmt
refuses at catalog load exactly what a client refuses, and the warehouse
records what ran. Changing a card value changes what an existing entry runs:
mint new entries instead.

**Reasoning is always off.** asr_eval takes no thinking knob: there is no
`reasoning` runtime flag on its cell and `--reasoning*` is reserved. Every
recipe says `enable_thinking = false`, a cell states it in its model flags
(`{ benchmark_type = "asr_eval", model_type = "gguf_vision", enable_thinking = false }`,
reported as the `model_flags` column `enable_thinking=false`), and `/score` is
sent the recipe's `false`.

Each profile's card, with its sources and commits, is `KnownAsrPromptProfile`
in `crates/pipette-plan-types/src/benchmark/asr_prompt_profile.rs`.

The catalog's entries pin each family's published recipe, with two choices of
their own: Gemma's `seed 0` (the upstream recipe is unseeded), and
`minicpm_o`'s `parameter_num_beams = 3`, which an entry must pin to search
beams at all.

The catalog is the full set: every task under every profile. Every profile
runs all 16 tasks, so there are 96 entries. Each id is `asr_eval_<task without "asr_">_<profile>`, and
MiniCPM-o's ends in `_beam3`; its entries pin `parameter_num_beams = 3` and
leave the beams' penalties to the card's.

The entries are organization data and are **not in this repository**. A
deployment puts each into its organization's private catalog (`pipette-mgmt
orgs benchmarks put <org> <file>`, [§1.1](#11-private-benchmarks)), never into
the public one, because an entry's corpus, every clip included, is served to
every device that can read the entry. SPGISpeech and URGENT 2024 are licensed
for non-commercial use only, and GigaSpeech is gated: pipette uses them, as it
does every set here, only for internal, non-commercial benchmarking of its
models, org-private, with no redistribution. A private entry's corpus is built
and probed like a public one's and served only to the organization's devices.

#### Whose settings an asr_eval entry holds: the recipe

Every catalog entry carries a `[recipe]`, VLM Eval's table
([§2.9](#whose-settings-an-entry-holds-the-recipe)) with its thinking mode
always off:

```toml
[recipe]
family = "Voxtral Mini 3B"
models = [
  { repo = "ggml-org/Voxtral-Mini-3B-2507-GGUF" },
  { repo = "bartowski/mistralai_Voxtral-Mini-3B-2507-GGUF" },
]
enable_thinking = false
sources = [
  "https://huggingface.co/mistralai/Voxtral-Mini-3B-2507/blob/3060fe34b35ba5d44202ce9ff3c097642914f8f3/README.md",
  "https://github.com/mistralai/mistral-common/blob/b54161726d8cde801c976a2bad48c23777551927/src/mistral_common/protocol/transcription/request.py",
  "https://arxiv.org/abs/2507.13264",
]
```

An asr_eval recipe may also say which languages the model's card declares for
speech recognition, `languages` (below). An entry whose recipe is missing,
does not say `enable_thinking = false`, has a source that is not an `https`
URL, or lists a repo or a language twice fails to load; a vlm_eval recipe
lists no languages. The
rules a cell is held to are VLM Eval's: ingestion refuses a job whose model is
not from a repo the recipe lists (or not from Hugging Face, judged by an
imported model's origin), whose projector is not the one a line names, or
whose model flags do not state `enable_thinking = false` for the asr_eval
cell; and a model two asr_eval entries cover for one task and dataset version,
counting only entries its filer could also name (public ones and the same
organization's). The client applies the same rule before it downloads a
corpus. A cell's `raw` llama-server flags may not carry what VLM Eval's
recipe owns, nor `--beam-search`: the client starts the server with the
entry's beams, and with the profile's chat template (`--chat-template-file`),
template kwargs (`--chat-template-kwargs`), `--reasoning off` and EOT override
(`--override-kv`), all reserved. Nor may the cell's `envs` set any
`LLAMA_ARG_*` variable or `LLAMA_CHAT_TEMPLATE_KWARGS`, which builds before
b9360 read the template kwargs from.

**On vLLM** (`runtime_type = "uv_vllm"`, `model_type = "torch"`) an entry runs
a recipe repo's own weights at its root, as a vlm_eval does
([§2.9](#29-vlm-eval-accuracy)), with the vLLM vlm_eval cell's knobs and its
allowlists: `raw` takes only flags that move speed, memory, device placement
or logging, and `envs` only device selection, threads, a few collective
settings, logging and cache locations. Its model flags state
`enable_thinking = false` as on llama.cpp. vLLM runs four of the profiles'
models (`gemma4`, `qwen25_omni`, `voxtral`, `minicpm_o`): ingestion refuses an
`lfm25_audio` or `lfm3` entry on vLLM, which implements neither model, and an
entry with beams, since vLLM's beam search takes no repetition penalty to run
MiniCPM-o's beam recipe with. A torch model runs on `uv_vllm` alone, and the
job's runtime and benchmark flags must be tagged `asr_eval`.

The recipes the catalog's entries carry, one per family:

| Profile | `family` | `models` |
|---|---|---|
| `gemma4` | Gemma 4 E2B | `ggml-org/gemma-4-E2B-it-GGUF`, `bartowski/google_gemma-4-E2B-it-GGUF` |
| `qwen25_omni` | Qwen2.5-Omni 3B | `ggml-org/Qwen2.5-Omni-3B-GGUF`, `Mungert/Qwen2.5-Omni-3B-GGUF` |
| `voxtral` | Voxtral Mini 3B | `ggml-org/Voxtral-Mini-3B-2507-GGUF`, `bartowski/mistralai_Voxtral-Mini-3B-2507-GGUF` |
| `minicpm_o` | MiniCPM-o 4.5 | `openbmb/MiniCPM-o-4_5-gguf` with projector `audio/MiniCPM-o-4_5-audio-F16.gguf`, OpenBMB's own audio GGUF, which only a pipette ASR build of llama.cpp that loads it runs |
| `lfm25_audio` | LFM2.5-Audio 1.5B | `LiquidAI/LFM2.5-Audio-1.5B-GGUF`, `Mungert/LFM2.5-Audio-1.5B-GGUF` |
| `lfm3` | LFM3 (placeholder) | a placeholder, to be replaced before release: LFM3 is not a published model, and the repo is a private, unreleased checkpoint the runs use until the LFM3 GGUF is shared. With no public card, its one source is the Open ASR Leaderboard's methodology at a pinned commit |

The `sources` are the public pages each profile's card cites (above).

#### The languages a card declares: marked cells

Every profile runs every task, so a model also runs the FLEURS locales its
card does not claim. Such a cell is not refused: it runs and is scored like
any other, and is **marked** as outside the card's declared support. A
recipe's `languages` lists the languages its card declares for speech
recognition, as BCP 47 primary subtags (ISO 639-1 where one exists, else ISO
639-3): those the card states support for, or, where it states none, those it
reports speech-recognition results in. It is absent when the card enumerates
none. A task's language is English for the leaderboard's sets and the locale's
for FLEURS; plan-types' `AsrEvalBenchmark::within_declared_languages` reads
the mark from an entry (`Some(false)`: outside).

| Profile | Card | What the card declares | `languages` | Marked FLEURS cells |
|---|---|---|---|---|
| `gemma4` | [google/gemma-4-E2B-it @ `3e22461f`](https://huggingface.co/google/gemma-4-E2B-it/blob/3e22461f65e89153144f8adb70e3b8c2cc9845a7/README.md) | "Automatic speech recognition (ASR) and speech-to-translated-text translation across multiple languages", and FLEURS results, with no list of languages | absent | none |
| `qwen25_omni` | [Qwen/Qwen2.5-Omni-3B @ `f75b40e3`](https://huggingface.co/Qwen/Qwen2.5-Omni-3B/blob/f75b40e3da2003cdd6e1829b1f420ca70797c34e/README.md) | no supported-languages statement; speech-recognition results on Common Voice 15 (English, Chinese, Cantonese, French) and FLEURS (Chinese, English) | `en`, `zh`, `yue`, `fr` | `es_419`, `pt_br`, `de_de`, `it_it`, `nl_nl` |
| `voxtral` | [mistralai/Voxtral-Mini-3B-2507 @ `3060fe34`](https://huggingface.co/mistralai/Voxtral-Mini-3B-2507/blob/3060fe34b35ba5d44202ce9ff3c097642914f8f3/README.md) | "Natively multilingual: ... (English, Spanish, French, Portuguese, Hindi, German, Dutch, Italian)" | `en`, `es`, `fr`, `pt`, `hi`, `de`, `nl`, `it` | none |
| `minicpm_o` | [openbmb/MiniCPM-o-4_5 @ `d59117d1`](https://huggingface.co/openbmb/MiniCPM-o-4_5/blob/d59117d19ddb8a28a62f1b5f4e3b34ac48d510a4/README.md) | speech "in English and Chinese", and speech-recognition prompts for those two alone | `en`, `zh` | `es_419`, `pt_br`, `de_de`, `fr_fr`, `it_it`, `nl_nl` |
| `lfm25_audio` | [LiquidAI/LFM2.5-Audio-1.5B @ `c362a062`](https://huggingface.co/LiquidAI/LFM2.5-Audio-1.5B/blob/c362a0625dfe45aa588dce5f0ada28a7e5707628/README.md) | "Supported languages: English" | `en` | `es_419`, `pt_br`, `de_de`, `fr_fr`, `it_it`, `nl_nl` |
| `lfm3` | none (a placeholder for an unreleased model) | unknown | absent | unknown |

A report shows a marked cell flagged, and leaves it out of any average it
calls an average over supported cells. An average over all seven locales, if a
report gives one, takes the same seven for every model, marked cells included,
and says so. A family whose card enumerates no languages (Gemma 4) has no
marked cell; LFM3's cells are shown as unknown until it has a card.
LFM2.5-Audio is sent its card's fixed prompt, "Perform ASR.", in every
language: the card gives no other.

#### The samples a device runs: the asr-eval corpus

The evals server streams an ASR set's samples whole from
`GET /evals/<task>/datasets/<version>/samples?prompt_profile=<profile>`, every
clip a base64 WAV, with `X-Samples-Digest`. A catalog entry pins them as an
**`asr-eval-corpus/1`** corpus: VLM Eval's layout, adapter, upstream, digest
and checks ([§2.9](#the-samples-a-device-runs-the-corpus)), with each clip
stored once as a file.

```toml
[dataset]
format  = "asr-eval-corpus/1"
adapter = "evals-server@1"
digest  = "…"
bytes   = …

[dataset.upstream]
source          = "evals_server"
eval_id         = "asr_fleurs_nl_nl"
dataset_version = "2026.10.1"
prompt_profile  = "voxtral"
identity        = "…"
```

`upstream.eval_id`, `upstream.dataset_version` and `upstream.prompt_profile`
must equal the entry's `parameter_asr_task`, `parameter_dataset_version` and
`parameter_prompt_profile`, or the entry fails to load. Unlike VLM Eval's, the
profile is **required**: an ASR dataset holds no prompt, so each (task,
version, profile) is a corpus of its own (the profiles' prompts, turns and
template kwargs differ, and `gemma4` cuts clips longer than 30 s).
`upstream.identity` is the evals server's digest of that profile's samples,
VLM Eval's definition, so it covers every id, its order, the prompt text, the
template kwargs and every audio byte. The scores service's index lists the pin,
as for VLM Eval.

| Entry | Content |
|---|---|
| `manifest.json` | As VLM Eval's, `format` `asr-eval-corpus/1` |
| `samples.jsonl` | One sample per line in served order: `{"id", "messages": [...], "chat_template_kwargs"?}`. `content` is a string, or parts `{"type": "text", "text"}` and `{"type": "audio", "path": "media/<sha256>.wav", "format": "wav", "bytes"}`. `chat_template_kwargs` is there only when the evals server sent it (`voxtral`) |
| `media/<sha256>.wav` | Each distinct clip's WAV once, named by the sha256 of its bytes |

An audio part rebuilds as `{"type": "input_audio", "input_audio": {"data":
"<standard base64 of the file>", "format": "wav"}}`, byte for byte what the
evals server sent. A corpus holds no clip in any other format, no clip that is
not canonical base64, and no image part (a `vlm-eval-corpus/1` holds no audio
part). A clip is a 16 kHz mono WAV: 16-bit PCM when every sample is a 16-bit
value, else 32-bit float, the same samples either way.

**Scored only as the corpus it pins**, as a vlm_eval is: mgmt accepts and
scores an asr_eval submission only when its `observation_dataset_digest` is the
entry's pinned `digest`, and sends `samples_digest` (the pinned `upstream.identity`)
and `enable_thinking: false` to `/score`; a `409` (the evals server no longer
serves those samples), like a digest mismatch, leaves the job queued and
logged until it is parked.

#### Execution

1. Load the audio model: on llama.cpp, its GGUF and its audio projector
   (llama-server's `--mmproj`); an entry with beams needs the llama-server of
   pipette's ASR build of llama.cpp, started with
   `--beam-search <parameter_num_beams>`. On vLLM, a recipe repo's own weights
   and processor, served at `--generation-config vllm` so a sampler a request
   leaves out is vLLM's neutral one.
2. Fetch the entry via `GET /benchmarks/{benchmark_id}`, and refuse the cell
   unless it runs the entry's recipe. Download the entry's corpus from
   `GET /datasets/{benchmark_id}`, check it against both pins, and rebuild its
   samples one at a time as they are sent.
3. For **each sample**: send its `messages` (and its `chat_template_kwargs`,
   when present) to `/v1/chat/completions` with `max_tokens` and the entry's
   effective decoding (above). With beams, send `n_beams`, `beam_repetition_penalty` and
   `beam_length_penalty`, plus the `beam_eos_token_ids` and
   `beam_bf16_logits` the client derives for the model. Collect the text as
   `completion`.
4. Submit every completion in one `POST /benchmarks`, as for
   [Eval](#25-eval-accuracy).

#### Submission fields

Identical to text [Eval](#25-eval-accuracy).

#### Derived metrics

| Metric | Formula | Unit |
|--------|---------|------|
| `wer` | the scorer's `context["error_rate"]`: summed edits ÷ summed reference words over the dataset | ratio |

Every known task is scored by word error rate, `wer`. The scorer's
`context["error_unit"]` must be `word`, the only unit it scores in, or the job
is not scored. A task mgmt does not know is scored, and its failures recorded,
as `error_rate`, with the scorer's unit in `eval_metadata`. Lower is better. The
rate as a percentage is `context["result"]`.

**A result is an answer to every sample, or no result.** As for a
[`vlm_eval`](#29-vlm-eval-accuracy), the server takes an `asr_eval`
submission only when it holds `parameter_sample_count` rows, one per distinct
`id`, none failed (`stop_reason = "failure"`, or the legacy `failed` flag, so
a row whose two fields disagree is refused too): a failed clip is not an
empty transcript. Any other is refused with a `400` when it arrives, so the
client keeps its checkpoint. Scoring holds the same rule on the rows as
stored, before anything collapses a repeated id and before `/score` is asked,
so a body queued another way stays queued, logged, and never published; the
evals server refuses such a request too (`400`). A reply without a rate, or one that counts samples
unanswered (`context["samples_missing"]`), is not finalized either. Partial
results are never published. A job that failed outright still records its
failure row, as every benchmark does. `eval_metadata` carries the scorer's
`samples_excluded`, and `error_unit` for a task mgmt does not know.

Each per-sample row keeps the scorer's `measures` and its messages' text,
each clip's part in place with its data emptied. `measures` is sum-safe: summing its counts over a job's
rows gives the dataset's totals. The owner of a scored unit (an utterance, or
an Earnings22 call's first chunk) carries `hits`, `substitutions`,
`deletions`, `insertions`, `reference_units` and the normalized `reference`
and `hypothesis`, keyed by `unit`; another chunk of the same call carries only
`{"unit": <call id>}`; and `{"excluded": true}` marks one the Open ASR
Leaderboard's row filter leaves out. `is_correct` is "its unit scored with no
error"; it is no ASR metric, and nothing is computed from it.

**Suite headlines** are not stored; `AsrSuite::headline` in
`crates/pipette-plan-types/src/benchmark/asr_suite.rs` defines them.

---

### 2.13. Decision Latency

Measures one request to a decision model, such as `LiquidAI/d1-3B`. A decision
model takes a state (text, images, or both) and a set of named, typed questions,
and answers each from its distribution over the options in one forward pass. It
generates no token, so the request's wall time is the whole measurement.

#### Parameters

| Field | Type | Description |
|-------|------|-------------|
| `benchmark_type` | string | `decision_latency` |
| `parameter_image_width` | integer | Image width in pixels; present exactly when `parameter_num_images > 0` |
| `parameter_image_height` | integer | Image height in pixels; present exactly when `parameter_num_images > 0` |
| `parameter_text_tokens` | integer | Tokens of the synthetic state (0 = no text state, the images are the whole state) |
| `parameter_num_images` | integer | Images before the state (default 0); llama-server takes at most 8 |
| `parameter_questions` | integer | Questions in the request, at least 1 |
| `parameter_batch_size` | integer | Optional, default `1`. Requests kept in flight at once, each with its own state. `1` sends one at a time, the model card's latency; more is the model card's "states, packed" throughput. Must be `≥ 1` |

Benchmark id grammar:
`decision_latency_<width>x<height>_text<text_tokens>_img<num_images>_q<questions>_bs<batch_size>`,
e.g. `decision_latency_text64_q1_bs64`; an entry without images omits
`_<width>x<height>` and `_img<num_images>`, and a batch size of 1 omits `_bs1`.
`decision_max_memory` ids follow the same grammar. The id's `_bs<n>` is the
author's promise: nothing checks it against the parameter.

The image and text parameters are the VL types' ([§2.6](#26-vl-throughput)),
except that a decision request has no image unless it asks for one. A
request needs a state, images, or both,
so an entry with `parameter_text_tokens = 0` and no images is refused when the
catalog loads, as is an image size without images or images without a size.
With no text the request sends `"state": null`, which llama-server accepts
only from the d1 types (`lfm2-d1`, `lfm2-d1-omni`), so an image-only entry runs
on those. An entry with images needs a `gguf_vision` cell, whose projector
encodes them, so a job that pairs one with a `gguf_text` model is refused when
filed. llama-server still refuses the images at run time from a decision type
that takes none, such as lev or laya.

Every client sends the same questions, so a request's tokens depend on the
entry alone. Question `q<n>`, numbered from 0, is

```json
{"type": "choice", "instructions": "Question <n>: how does the record rate?", "criteria": {"low": null, "medium": null, "high": null}}
```

The wording does not change the measurement, since a decision model generates
nothing, but the length does, and so does the number. Where llama-server
evaluates the state once for all the questions (most models, d1-3B among
them), it also skips any text the questions share, so identical questions
would cost next to nothing.

The client keeps `parameter_batch_size` requests in flight, warm, each with a
state of its own, so no two share a prompt prefix: identical states would be
evaluated once and inflate the throughput. At `1` that is one request at a time,
as the d1 model card measures latency.
`parameter_batch_size` counts requests; llama-server's `-b` and `-ub` count
tokens, so a packed batch's throughput also depends on them, set in the cell's
`raw`. A forward pass holds at most `-ub` tokens (512 by default), and `-ub` is
capped at `-b` (2048 by default): a pass past 512 tokens takes `-ub` raised,
past 2048 `-b` too. On clef, vllm-decision2, lfm3-d1 and lfm3-d1-omni two
requests never share a pass, whatever the flags.

#### Runtime flags

llama-server answers a request as tasks, and how many depends on the model:
one per question on d1 and most others, two per `choice` question on lev
(which shows the options in both orders), one for the whole request on clef.
The cell's `parallel` runtime flag sets how many tasks run at once
(`--parallel`), and every decision cell must set it: since the task count
depends on the model, no default fits, so a plan whose decision cell leaves it
unset is refused and no client picks one. A slot per task is
`parameter_batch_size` times `parameter_questions` on most models, twice that
on lev and `parameter_batch_size` on clef; fewer slots than tasks makes the
tasks queue. Rows of one benchmark id can differ in `parallel`, and
`runtime_flags` tells them apart. `parallel` is the only route to the slot
count: a decision cell whose `raw` carries `--parallel` or `-np` is refused
when the plan is parsed.

Most models evaluate a request's state once for all its questions; laya, clef
and lfm2-d1-omni evaluate each prompt whole, so they also need it to fit one
physical batch: a long state takes `-ub` (and `-b`) in the cell's `raw`, where
the default of 512 tokens refuses `parameter_text_tokens = 3400`.

Per-cell settings (`benchmark_flags`): `http_timeout_seconds` bounds one request,
`attempt_timeout_seconds` each attempt
([client-integration.md §9](client-integration.md#9-job-configuration-fields)),
and `readiness` gates the run like any other timing cell.

#### Submission fields

| Field | Type | Description |
|-------|------|-------------|
| `decision_latency_request_ms` | f32 | Wall time of one request on the client's clock, from sending it to the whole reply, the mean over repetitions. Required |
| `decision_latency_request_ms_stddev` | f32 (optional) | Standard deviation of `decision_latency_request_ms` across repetitions |
| `decision_latency_batch_ms` | f32 | Wall time of the whole batch, from the first send to the last reply, the mean over repetitions. Required when `parameter_batch_size > 1` |
| `decision_latency_batch_ms_stddev` | f32 (optional) | Standard deviation of `decision_latency_batch_ms` across repetitions |

#### Derived metrics

| Metric | Formula | Unit | `value_stddev` |
|--------|---------|------|----------------|
| `decision_latency` | `decision_latency_request_ms` | ms | `decision_latency_request_ms_stddev` |
| `decision_throughput` | `parameter_batch_size / decision_latency_batch_ms * 1000`, when `parameter_batch_size > 1` | requests/sec | `decision_throughput * decision_latency_batch_ms_stddev / decision_latency_batch_ms` |

With more than one request in flight, `decision_latency_request_ms` is the mean
**per request**, not the batch's wall clock.

The state is recorded in the VL types' columns, `parameter_text_tokens`,
`parameter_num_images`, `parameter_image_width` and `parameter_image_height`
(the last two NULL without images), the questions per request in
`parameter_questions`, and the requests in flight in `parameter_batch_size`.

---

### 2.14. Decision Peak Memory

Measures peak host, GPU, and NPU memory while llama-server answers the
[Decision Latency](#213-decision-latency) workload. Reports the same fields,
counter semantics, and derived metrics as
[Peak Memory Usage](#24-peak-memory-usage), and is read by the same
[rules](#reading-the-memory-fields). One ungated run, so the cell's
`benchmark_flags` take `http_timeout_seconds` and `attempt_timeout_seconds` and
no `readiness`.

#### Parameters

| Field | Type | Description |
|-------|------|-------------|
| `benchmark_type` | string | `decision_max_memory` |
| `parameter_image_width` | integer | Image width in pixels; present exactly when `parameter_num_images > 0` |
| `parameter_image_height` | integer | Image height in pixels; present exactly when `parameter_num_images > 0` |
| `parameter_text_tokens` | integer | Tokens of the synthetic state, as in Decision Latency (0 = the images are the whole state) |
| `parameter_num_images` | integer | Images before the state, as in Decision Latency (default 0) |
| `parameter_questions` | integer | Questions in the request, at least 1 |
| `parameter_batch_size` | integer | Optional, default `1`. Requests kept in flight at once, each with its own state, as in Decision Latency |

The rules across them are [Decision Latency](#213-decision-latency)'s, and so
are its runtime flags. The batch size, the question count and the cell's
`parallel` runtime flag move the peak: each slot holds its own share of the
context, and each request in flight its own state.

#### Submission fields

Same as [Peak Memory Usage](#24-peak-memory-usage): `max_host_bytes`,
`max_gpu_bytes` (optional), `max_npu_bytes` (optional). Include `model_descriptor`,
since on a `gguf_vision` cell the projector precision it records changes
resident size.

#### Derived metrics

| Metric | Formula | Unit |
|--------|---------|------|
| `max_host_usage` | `max_host_bytes` | bytes |
| `max_gpu_usage` | `max_gpu_bytes` | bytes (row omitted when null) |
| `max_npu_usage` | `max_npu_bytes` | bytes (row omitted when null) |

The parameters are recorded in the same columns as Decision Latency's.

---

### 2.15. Session

A session gives one user exclusive, time-limited remote access to one device.
A session runs no model or runtime.

#### Parameters

None. The job `spec` holds the session parameters, not the catalog entry.

```toml
benchmark_type = "session"
```

#### Rules

- The server adds one entry of this type to the public catalog: `session`.
  The entry replaces a stored entry with the id `session`.
- The server returns session entries only to approved devices that hold
  `host_sessions` ([httpapi.md §2.5](httpapi.md#25-get-benchmarks)).
  Every other reader gets `404` for its ID.
- A plan document cannot name a session. The planner refuses the document.
  [`POST /api/v1/sessions`](api/sessions/open_session.md) files a session.
- Only the public catalog holds a session entry. An organization cannot keep a
  private one.
- A session leases its device through the job queue, as a benchmark job does.
  The device holds one lease at a time, so no benchmark runs on the device
  during the session.
- The queue gives an eligible session priority over every queued benchmark.
  The device finishes its current benchmark before the session starts.
- The job `spec` sets the hard limit in `max_duration`. The server refuses
  session heartbeats after the hard limit. The session retires at its first
  lost lease ([queue.md](queue.md#heartbeat-recycle-and-reclaim)).
- Releasing a delivered session ends it. The server records any worker-reported
  session failure as final.
- The server writes a `session_duration` row to the warehouse only for a session
  result. The server writes a failure record without a duration after a
  reported failure, a lost lease, or an expired wait. Cancellation leaves no
  warehouse record. The
  [session history](api/sessions.md#the-session-history) records every
  session, its duration, and the cause of its end.

#### Submission fields

| Field | Type | Description |
|-------|------|-------------|
| `session_duration` | integer | The session duration in whole seconds, from 0 to 16,777,216 inclusive |
| `session_end` | string, optional | How the session ended: `exited` when the session user ended it from inside, or `hard_limit` when the device ended it at the hard limit |

A session submission omits model and runtime fields, including
`model_descriptor` and `runtime_descriptor`. The server rejects a session
submission that supplies these fields.

#### Derived metrics

| Metric | Formula | Unit |
|--------|---------|------|
| `session_duration` | `session_duration` | s |

---

## 3. Appendix

### 3.1. Parquet storage schema

The warehouse columns, and how to read each one, are in
[warehouse.md §1](warehouse.md#1-warehouse-contract).

### 3.2. Glossary

| Term | Definition |
|------|------------|
| **Prefill** | The phase where the model processes the entire input prompt in one forward pass, populating the key-value cache. |
| **Decode** | The phase where the model generates output tokens one at a time, each conditioned on the KV-cache and previously generated tokens. |
| **KV-cache** | Key-value cache. Stores intermediate attention states from the prefill phase so they don't need to be recomputed during decode. |
| **TTFT** | Time to first token: the latency from prompt submission to the first output token. Equal to the prefill time. |
| **Greedy decoding** | Deterministic generation strategy (`temperature = 0.0`) that always picks the highest-probability token. Required for reproducible results. |
| **Quantization** | Reducing model weight precision (e.g. from 16-bit to 4-bit) to lower memory usage and increase speed. Common formats: `q4_0`, `q8_0`, `f16`. |
| **mmproj** | The vision encoder projection weights that map image features into the LLM's embedding space. Loaded alongside the LLM for VL models. |
| **RSS** | Resident Set Size: the amount of physical RAM a process is currently using. |
| **MCQ** | Multiple-choice question. An eval format where the model must select one of a fixed set of answer choices (e.g. A, B, C, D). |
| **Speculative decoding** | Generating with a small, fast *drafter* model that proposes several tokens at once, which the full *target* model then verifies in a single forward pass. Accepted proposals are free; rejected ones cost nothing but the discarded draft. |
| **Drafter** | The small model that proposes tokens. Part of the *model's* identity (it lives in `model_descriptor`), not a benchmark parameter. |
| **Draft length (`k`)** | How many tokens the drafter proposes per verification step. A benchmark parameter: it changes the measurement on a fixed (target, drafter) pair. |
| **Accept length** | Tokens the decode loop committed per target forward, `(generated − 1) / decode_forwards` on a turn. Roughly hardware-independent, so it is the cross-device sanity check on a drafter. |
| **Origin-pulled** | A workload its upstream source owns, addressed by a pinned spec the server hands out. mgmt repacks and caches it, and serves it only while the upstream still publishes the pinned content ([dataset-delivery.md](dataset-delivery.md)). |
