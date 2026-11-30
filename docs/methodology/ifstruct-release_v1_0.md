# IFStruct release_v1_0

Methodology for the `eval_ifstruct_release_v1_0` benchmark, defined in
[`examples/benchmarks/eval_ifstruct_release_v1_0.toml`](../../examples/benchmarks/eval_ifstruct_release_v1_0.toml). The
sampling and seed rules shared by every eval, repeats included, are in
[`benchmarks.md` §2.5](../benchmarks.md#25-eval-accuracy) § Execution, and the
scoring contract is [`scoring-service.md`](../scoring-service.md). mgmt owns the
catalog definition and the proxy/storage path; scoring runs in `pipette-scores`
and generation in `pipette-clients`.

## What it measures

[pipette-scores datasets.md §6](https://github.com/Liquid4All/pipette-scores/blob/main/packages/pipette-scores/docs/datasets.md#6-ifstruct).

## How it runs

The full 2000-prompt set, each completed once (`metadata.repeats = 1`, so no
`#k` expansion): 2000 completions per model, one warehouse row each.

The entry pins `parameter_temperature = 0.6`, the same value `eval_temperature()`
(mgmt's `crates/pipette-plan-types/src/benchmark/mod.rs`) falls back to for this
eval id when an entry pins none. No fixed seed is sent.

## Scoring

[pipette-scores scoring.md §3](https://github.com/Liquid4All/pipette-scores/blob/main/packages/pipette-scores/docs/scoring.md#3-ifstruct).

## Reported metric

mgmt derives `accuracy = correct / total` over the 2000 rows: the plain
per-prompt pass rate (not a pass@1). The scorer also emits slice aggregates
(`by_format`, `by_top_level_structure`, `by_entity_type`, `common_errors`) in the
response `context`; mgmt persists `context` opaquely.
