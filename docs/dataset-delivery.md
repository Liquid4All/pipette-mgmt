# Dataset delivery through an upstream-gated cache

How the corpora of three benchmark types reach clients, and why:
`vl_spec_decode` (a git upstream), `vlm_eval` and `asr_eval` (the evals
server). Where the related facts live:

- the `dataset` object's fields: `Dataset` and `DatasetUpstream` in
  `crates/pipette-plan-types/src/dataset.rs`;
- the route and its refusals:
  [httpapi.md §2.15](httpapi.md#215-get-datasetsbenchmark_id);
- the cache layout:
  [storage.md](storage.md#dataset-cache-dataset-cacheartifacts);
- the commands, settings and alarm events:
  [cli.md](cli.md#pipette-mgmt-dataset-cache-probebuildpins);
- how each benchmark reads its corpus:
  [benchmarks.md §2.8](benchmarks.md#28-vl-speculative-decoding),
  [§2.9](benchmarks.md#the-samples-a-device-runs-the-corpus) and
  [§2.12](benchmarks.md#the-samples-a-device-runs-the-asr-eval-corpus).

## Principle

The upstream owns the data. mgmt keeps one repacked copy per pin (an eval
corpus's is the scores service's package), but **serves it only while the most
recent upstream check, minutes old at most, found the upstream still publishing
the pinned content**; otherwise it refuses with a 5xx and alerts. The cache is
never deleted; a failing check only stops it serving.

Everything upstream-specific lives in a server-side **adapter**, so a client
reads one format and never talks to an upstream. Each format is named for the
benchmark it serves (`vl-spec-decode-corpus/1`, `vlm-eval-corpus/1`,
`asr-eval-corpus/1`), and a benchmark that needs another shape gets its own.

Three moving parts, and **no request ever contacts the upstream**:

```mermaid
flowchart LR
    D[Device] -->|"GET /datasets/{benchmark_id}"| M[pipette-mgmt]
    M -->|"reads the verdict, streams the tar<br/>only if it is ok and fresh"| C[("cache: one tar and<br/>one record per pin")]
    P["dataset-cache probe<br/>every minute"] -->|"verdict on every artifact<br/>built from the upstream"| C
    P -->|"cheap check,<br/>once per upstream"| U[("upstream: git repository<br/>or evals server")]
    B["dataset-cache build<br/>every 15 minutes, own lock"] -->|"full fetch, only for<br/>a missing artifact"| U
    B -->|"verified tar and record"| C
```

The probe cadence is the throttle: N requests in a minute cost zero upstream
calls, and the upstream sees one check per minute however many artifacts are
built from it and however large the fleet is. Two benchmarks pinning the same
corpus (`_k4`, `_k8`) share one artifact. Probe and build are separate commands
with separate locks
(the `process-submissions` / `score-eval` split): an 80 MB build must not hold
up the minute probe, or every artifact's verdict would go stale behind it.

## Upstream identity: the cheap check

A pinned revision is a commit sha, so its content cannot change in place. What
can change is whether the upstream still serves it: deleted, made private,
history rewritten. The probe asks that without downloading the corpus: a
`git fetch --depth 1 --filter=blob:none <url> <revision>` into a scratch repo,
then `git rev-parse <revision>:<subpath>`. The identity is the **git tree id**
of the subpath, a Merkle hash over every file below it (MMSpec `test` at
`2904868`: `2923603292c7dd463ad01a119f57965817778fc3`). A Hugging Face dataset
repository is reached through `git` as a git repository. The one other upstream
kind is the evals server
([below](#the-evals-server-as-an-upstream-vlm_eval-asr_eval)).

The identity is pinned in the catalog next to the full tree digest. The probe
compares identities; the build additionally recomputes the full digest over the
downloaded bytes (`tree_digest` in
`crates/pipette-pipeline/src/dataset_cache/format.rs`).

## A git pin

The `vl_spec_decode` GQA corpus as the catalog pins it:

```toml
[dataset]
format  = "vl-spec-decode-corpus/1"
adapter = "mmspec@1"
digest  = "1862eedc832710f6c4776472d00d5ee4aa0a16d85d6a9c433398109f90239810"
bytes   = 15955456
subset  = "GQA"

[dataset.upstream]
source   = "git"
url      = "github.com/killthefullmoon/MMSpec"
revision = "290486861eabd746075ca776adb66175636c1fc0"
subpath  = "dataset/MMSpec/test"
identity = "2923603292c7dd463ad01a119f57965817778fc3"
digest   = "2bd3c7b41707c10d91726e90545b9ec5d741ac947637c90e2f9d5fe6321fa8f7"
license  = "Apache-2.0"
```

- **Only what cannot move.** `url` is a scheme-less `host/path` on
  `github.com` (an `https://` prefix is normalized away), fetched over HTTPS
  with no redirect followed, so a checkout depends on the pin alone. `revision`
  is a full 40-character commit sha: a tag or branch moves, so it is refused.
- **`dataset-cache pins <benchmark_id>`** produces the three hashes and `bytes`
  by running the build path without a store, and lists the subsets the packed
  corpus holds. Run it on an entry with no `subset` to learn them, then author
  one entry per subset.
- **One benchmark per subset.** The reference results are per subset, and a job
  is the unit of scheduling, retry and failure: separate benchmarks let the
  subsets land on different devices or days and let one broken subset fail
  alone. The pooled figure is not recoverable from per-subset ratios, so an
  entry with no `subset` can exist beside them.
- **Unknown keys are dropped, not refused.** `Dataset` tolerates them so a
  client can read a newer server's catalog; the pinned digests and tree id
  catch any typo that would change what is fetched. A `url` directly under
  `[dataset]` is dropped too: `GET /benchmarks/{benchmark_id}` stamps it
  ([httpapi.md §2.6](httpapi.md#26-get-benchmarksbenchmark_id)).

## The corpus tar

An uncompressed tar with sorted entries and fixed metadata, so one pin always
yields the same bytes:

| Entry | Content |
|---|---|
| `manifest.json` | `format`, `adapter`, the `upstream` table, sample and turn counts overall and per subset |
| `samples.jsonl` | One sample per line, in traversal order: `{"id", "subset", "system", "turns": [[part, …], …]}`. Only user turns; a part is `{"type": "text", "text"}` or `{"type": "image", "path", "mime", "bytes"}` |
| `media/<sha256>.<ext>` | Images named by content hash, so a repeated image is stored once |

The eval formats keep this layout with their own parts
([below](#the-evals-server-as-an-upstream-vlm_eval-asr_eval)).

A client verifies the tar's sha256 against `dataset.digest` before use and
submits it back as `observation_dataset_digest`. For `vl_spec_decode` the server
**records a mismatch rather than refusing it**:
`observation_dataset_digest_matched = false` and a warning. The run still
measured something real and the row says which corpus, so a consumer can filter
it out; a refused submission would leave nothing to filter. An eval is stricter,
since its answers are graded against the pinned samples
([Scoring is bound to the corpus](#the-evals-server-as-an-upstream-vlm_eval-asr_eval)).

Fetching a corpus spends the device's network (the GQA subset above is 16 MB,
the whole MMSpec `test` 80 MB), so a plan picks its devices with `clients` or
`requires`; nothing gates the download itself. A refused download is an
ordinary client-reported job failure, so an upstream outage reads as an outage
rather than as a zero.

## Serving a request

Statuses and bodies are [httpapi.md §2.15](httpapi.md#215-get-datasetsbenchmark_id).
Every refusal comes before the first byte.

```mermaid
sequenceDiagram
    autonumber
    participant D as Device
    participant M as pipette-mgmt
    participant S as Object store
    participant L as Log (alarm events)

    D->>M: GET /datasets/{benchmark_id} (device-signed)
    M->>M: the catalog entry, public or the device's organization's<br/>(404 if none, or it pins no dataset)
    M->>S: GET dataset-cache/artifacts/{digest}.json
    alt no record
        M->>L: dataset_cache_missing
        M-->>D: 503 dataset not built
    else the record was built from another pin
        M->>L: dataset_pin_conflict
        M-->>D: 502 artifact does not match the pin
    else an asr_eval entry states another sample count
        M->>L: dataset_sample_count_mismatch
        M-->>D: 502 artifact does not hold the entry's samples
    else the verdict is older than dataset_probe_max_age_secs
        M->>L: dataset_probe_stale
        M-->>D: 503 upstream check stale
    else the verdict is unavailable
        M-->>D: 503 upstream unavailable
    else the verdict is gone or moved
        M-->>D: 502 upstream no longer backs the pin
    end
    M->>S: open the tar: artifacts/{digest}.tar,<br/>or the scores package for an eval corpus
    alt no tar
        M->>L: dataset_cache_missing
        M-->>D: 503 dataset not built
    end
    M-->>D: 200 application/x-tar, ETag = digest, streamed
```

## Probe (every minute)

```mermaid
sequenceDiagram
    autonumber
    participant P as dataset-cache probe
    participant S as Object store
    participant U as Upstream
    participant L as Log (alarm events)

    loop each distinct upstream the catalog pins
        P->>S: GET the record of every artifact built from it
        alt none built yet
            Note over P: nothing to probe, the build creates it
        else at least one built
            P->>U: git: blobless fetch of the revision, read the subpath's tree id<br/>evals server: the digest of the samples it serves
            opt unavailable, and an artifact of it was ok
                P->>U: one retry, in the second half of the timeout
            end
            loop each built artifact of that upstream
                P->>P: ok if the observed identity is its pin, else moved,<br/>unavailable or gone if nothing was observed
                P->>S: PUT its record (state, checked_at, since)
                opt the state changed
                    P->>L: dataset_upstream_unavailable, _gone, _moved or _recovered
                end
            end
        end
    end
    Note over P: exits non-zero while any artifact is not ok
```

## Build (every 15 minutes, own lock)

```mermaid
sequenceDiagram
    autonumber
    participant B as dataset-cache build
    participant S as Object store
    participant U as Upstream
    participant L as Log (alarm events)

    loop each distinct artifact digest the catalog pins
        B->>S: tar and record present?
        alt both present
            Note over B: never rebuilt, never deleted
        else a git upstream
            B->>U: full fetch of the revision's subpath
            B->>B: tree id and full tree digest match the pin?
            B->>B: repack, then digest and bytes match the pin?
            B->>S: PUT artifacts/{digest}.tar
            B->>S: PUT artifacts/{digest}.json (probe ok, checked_at now)
        else an evals-server upstream
            B->>S: the scores package: pinned size, manifest names the pin?
            B->>U: still serves the pinned samples?
            B->>S: PUT artifacts/{digest}.json
        end
        opt any check failed
            B->>L: dataset_build_failed (expected vs observed)
            Note over B: nothing written for that pin, the next run retries
        end
    end
    Note over B: exits non-zero if any build failed
```

A build that just verified the full upstream bytes counts as a passing probe, so
a fresh artifact is servable at once. A new adapter version or pin produces a new
digest, which is simply a missing artifact: the old one stays in place, unserved
once no catalog entry points at it.

## Measured on MMSpec `test` (2026-09-17)

- **Probe:** blobless fetch of the pinned commit, ~1 s and 136 KB, no image bytes.
- **Build:** sparse checkout of `dataset/MMSpec/test` (601 files, 77 MB) plus
  repack, ~17 s; a second build from a fresh fetch reproduced the pinned digest
  byte for byte.
- **Artifact:** 79,619,072 bytes, 601 tar entries (the manifest, `samples.jsonl`,
  599 images: two upstream images are identical and stored once), 600 samples,
  723 turns.

## The evals server as an upstream (`vlm_eval`, `asr_eval`)

A `vlm_eval`'s prompts are the evals server's: `GET /evals/{eval}/datasets/{version}/samples?prompt_profile=`
builds them from the pinned dataset, each image inline as a base64 `data:` URI.
Serving them inline from `GET /benchmarks/{id}` meant mgmt read, parsed and
re-serialized the whole body on every request, `304` included, and a device
downloaded every image once per question that shows it. The same machinery
serves them as a corpus instead, with the evals server as the upstream:

| | Git upstream (`vl_spec_decode`) | Evals server (`vlm_eval`) | Evals server (`asr_eval`) |
|---|---|---|---|
| Pin | `url`, `revision`, `subpath` | `eval_id`, `dataset_version`, `prompt_profile` (the entry's own) | the same, `prompt_profile` required: an ASR dataset holds no prompt |
| Identity | git tree id | the evals server's samples digest: SHA-256 over each sample's canonical JSON (keys sorted, compact, UTF-8) and a newline, in served order | the same, every clip's base64 and the template kwargs included |
| Probe | blobless fetch, read the tree id | `GET …/samples/digest`: a few bytes, memoized by the evals server, which keeps the digest resident and not the samples | the same; a set the scores service has not packed has its digest computed in one pass over the audio, so its first probe may time out and read `unavailable` |
| Build | full fetch, tree digest, adapter, pack | the scores service packs the corpus from the samples it serves into `scores-packages/tars/{digest}.tar`, each `data:` image moved to `media/<sha256>.<ext>`; mgmt registers that package | the same, each `input_audio` clip moved to `media/<sha256>.wav` |
| Format | `vl-spec-decode-corpus/1` | `vlm-eval-corpus/1` | `asr-eval-corpus/1`: VL's layout, an `audio` part and a line's `chat_template_kwargs` |
| Size | MB | tens of MB | GB per corpus; over a hundred GB for the catalog |

**Lossless by construction, and proven per package.** The scores service hashes
every sample as it serves it, packs it, rebuilds every sample from the packed
lines and media and requires the same digest again before it stores the
package; it lists each package's digest, size and samples digest in its index,
`scores-packages/index/<scores version>/<eval_id>/<dataset_version>.json`, which
an entry's pin is copied from. mgmt never reads a sample: `dataset-cache build`
registers a package only at the pinned size, with a manifest (its first entry,
read alone) naming the entry's format, adapter and upstream, while the evals
server still reports the pinned digest, and `serve` streams it from
`[eval_packages_storage]`. Each format holds its own media part alone: a
vlm-eval corpus holds no clip, an asr-eval one no image. The evals server
computes the digest in Python and mgmt and clients in Rust; shared test vectors
(control characters, DEL, U+2028, astral characters) pin the two to the same
bytes. The client checks the tar's digest and the rebuilt samples' identity
before it runs (`pipette-plan-types`' `VlmEvalCorpusSample::to_eval_sample_in`,
for the entry's format), and refuses either mismatch: answers to prompts the
scorer does not hold would be graded against the wrong questions.

**One verdict per artifact.** The probe still reaches each upstream once, but
judges every artifact against its own pin: two entries may pin the same eval,
version and profile at different identities (one stale), and only the one the
evals server still serves is `ok`. Serving and the build's "already built" both
require the cached artifact to have been built from the entry's own pin
(upstream, format, adapter, and the subset it keeps), so an entry that copied
another's digest is refused rather than served that corpus. An artifact
recorded before subsets existed is not checked on its subset.

**Scoring is bound to the corpus.** A submission is scored only if it ran the
pinned corpus (`observation_dataset_digest`), checked again when the staged
score is finalized, and `/score` receives the pinned samples digest and refuses
(`409`) if the evals server's samples moved since.
The probe keeps new downloads off a moved upstream; this keeps answers already
given from being graded against prompts the model was not sent.

### Measured (2026-10-21, AMD cluster, datasets `2026.10.1`, dataset prompts)

| Eval | Samples | Images | `/samples` body | Corpus |
|---|---:|---:|---:|---:|
| pope | 5,127 | 500 | 1,118 MB | 83.5 MB |
| mmbench_en_dev | 4,876 | 1,250 | 199.1 MB | 39.9 MB |
| realworldqa | 765 | 762 | 183.8 MB | 138.0 MB |
| ocrbench | 1,000 | 930 | 114.1 MB | 76.2 MB |
| mme | 2,374 | 1,177 | 96.2 MB | 37.1 MB |
| mmmu_val | 900 | 954 | 69.3 MB | 51.7 MB |
| mmstar | 1,500 | 1,430 | 59.8 MB | 44.1 MB |
| **all seven** | | | **1,840 MB** | **470 MB** |

The corpus saves twice: an image shared by several questions is stored once
(POPE's 500 images serve 5,127 questions), and every image is raw bytes rather
than base64.

- **`GET /benchmarks/vlm_eval_pope`:** inline, 1.118 GB in 3.5 s, a matching
  `If-None-Match` still 3.3 s to its `304`, and mgmt peaking at 3.6 GB RSS. Now
  542 bytes in 0.5 ms: the entry and its pin.
- **Probe:** 0.1 s for those nine artifacts once the evals server's digests are
  memoized; its first digest of POPE after a restart takes about 3 s.
- **Client:** download, digest check and rebuild of POPE's corpus in 1.9 s,
  MMStar's in 0.2 s (mgmt on the same host).

## Open

- **Third-party licensing.** Serving a third-party corpus to fleet devices is a
  distribution question. MMSpec's repository is Apache-2.0, but its images come
  from COCO, GQA, TextVQA, CharXiv and MMMU-Pro under their own terms;
  unconfirmed.
- **Probe fan-out.** Four upstreams are probed at a time, each bounded by
  `dataset_probe_timeout_secs`; past a few dozen upstreams the one-minute
  cadence needs revisiting.
- **Serving bandwidth.** mgmt streams the tar from the object store; a presigned
  redirect issued only after a passing metadata check would take mgmt out of the
  byte path without weakening the gate.
- **A native Hugging Face upstream.** A `huggingface` kind (a tree API probe,
  per-file downloads) can follow when an upstream needs it. Its identity would
  be the sha256 over the sorted `{path}\0{lfs.oid or oid}\n` lines of the
  `GET /api/datasets/{org}/{repo}/tree/{revision}/{prefix}?recursive=1` listing.
