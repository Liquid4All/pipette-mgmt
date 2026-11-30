# GPQA Diamond 2026.06.1

Methodology for the `eval_gpqa_diamond_2026.06.1` benchmark, defined in
[`examples/benchmarks/eval_gpqa_diamond_2026.06.1.toml`](../../examples/benchmarks/eval_gpqa_diamond_2026.06.1.toml). The
sampling and seed rules shared by every eval, repeats included, are in
[`benchmarks.md` §2.5](../benchmarks.md#25-eval-accuracy) § Execution, and the
scoring contract is [`scoring-service.md`](../scoring-service.md). mgmt owns the
catalog definition and the proxy/storage path; scoring runs in `pipette-scores`
and generation in `pipette-clients`.

## What it measures

The dataset, its shuffle and its gating are
[pipette-scores datasets.md §7](https://github.com/Liquid4All/pipette-scores/blob/main/packages/pipette-scores/docs/datasets.md#7-gpqa_diamond).

## How it runs

198 questions, each completed 5 times and served by the scoring service as
`<id>#0 … <id>#4`: 990 completions per model, one warehouse row each.

The entry pins `parameter_temperature = 0.6`, the same value
`eval_temperature()` (mgmt's `crates/pipette-plan-types/src/benchmark/mod.rs`)
falls back to for this eval id when an entry pins none. No fixed seed is sent,
so repeated attempts are independent draws.

**Generative, not constrained.** The model writes a free response ending in
`Answer: A/B/C/D`; it does **not** use `parameter_mcq_choices` / constrained
decoding (that is the MMLU-style path). GPQA sets no `parameter_mcq_choices`.

## Scoring

[pipette-scores scoring.md §4](https://github.com/Liquid4All/pipette-scores/blob/main/packages/pipette-scores/docs/scoring.md#4-gpqa_diamond).

## Reported metric

mgmt derives `accuracy = correct / total` over the 990 attempt rows. Because each
attempt is its own row, this **equals pass@1**: the mean correctness over the 5
attempts. The scorer also emits `gpqa_diamond_pass_at_1` (plus `_stderr`,
`_per_sample`, `gpqa_diamond_unparsed_rate`, and a `gpqa_diamond_choice/*`
distribution) in the response `context`; mgmt persists `context` opaquely.
