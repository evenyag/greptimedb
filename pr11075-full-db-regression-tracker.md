# PR #11075 query regression investigation

Investigate why the full-data Narthex replay is slower on individual queries after the changes in [GreptimeDB #11075](https://github.com/GreptimeTeam/greptimedb/pull/11075). The scope is the existing four-day `metricsbench-k8s` Narthex database, with the same serial three-day query window used in the [original full-data benchmark](https://github.com/GreptimeTeam/o11ybench/issues/360#issuecomment-7572601637). Use its database directory in place and run only one GreptimeDB server against it at a time.

## Starting evidence

The first pair used the same data directory, 6 GiB per server, no swap, native PromQL, and disabled selector and range result caches. Main ran first. The PR build is `3cea0837f`, with the same Git tree as its original head `97b8f2ba8`. Upstream main is `7c307da7`. The two commits share base `e6f7d06ad`, so the initial comparison includes unrelated upstream changes. At investigation start, PR head `3a6c84cf` adds four test-only commits to the benchmarked revision.

| Query | Main p50 (ms) | PR p50 (ms) | PR vs. main | Relevant operation |
| --- | ---: | ---: | ---: | --- |
| Q10 | 1,172.82 | 1,546.77 | +31.9% | Histogram quantile over grouped bucket rates |
| Q05 | 1,501.83 | 1,945.66 | +29.6% | Wide network counter rate, scalar multiplication and namespace sum |
| Q11 | 1,744.84 | 2,149.87 | +23.2% | Wide filtered REST counter rate and global sum |
| Q04 | 683.40 | 773.75 | +13.2% | Nested max and sum, followed by vector division |
| Q03 | 1,163.05 | 1,178.50 | +1.3% | Nested max and sum over container RSS. Retest against A/A variation. |

Q06 and Q07 improved by 64.8% and 50.2% and serve as guardrails. The [earlier small-fixture reduction study](r113-top10-benchmark-results.md) also flagged Q05 and Q10 and found a large combined effect from removing #11030 and #10961. Three of the major full-data regressions share `rate` over wide selectors. Q04 gives a separate test of nested aggregation and routing. These are hypotheses to test.

## Tasks

- [x] **R0. Preserve baseline evidence.** Pin both binaries and the official query file. Retain the full-data pair’s timings and shape parity as the starting point.
- [x] **R1. Reproduce on the existing database.** Ran the pinned binaries in both orders under matched query and cache settings, and replayed their common base `e6f7d06ad`. Saved per-attempt latency, cgroup CPU, memory and OOM evidence, and normalized response digests. Q04/Q05/Q10/Q11 reproduced against both controls.
- [ ] **R1-A. Quantify repeated-run variation.** Run consecutive main A/A to establish a noise floor for near-equal queries such as Q03. A merge preview remains useful if a later experiment points to a main-only interaction.
- [ ] **R2. Localize each reproduced regression.** Capture counters before and after a repeated single-query block, including SST and sample reads and bytes, decoder and discovery timing, range evaluation, aggregate and join counts, and process CPU. Compare native query plans and `TQL ANALYZE` in a separate diagnostic pass. Collect comparable CPU flamegraphs for Q05/Q10/Q11 first, then Q04. Measure useful subexpressions such as selector and rate, grouped aggregate, then scalar, histogram, or vector operations. Keep timing and profiling runs separate.
- [ ] **R2-I. Test the series-index hypothesis.** Compare the published series-index coverage with each query window. For the same on-disk data and predicates, compare index selection, skipped or uncovered SSTs, candidate series, fallback discovery, and physical bytes read. Run covered and uncovered slices using the same ranges on both binaries. Run the same binary with an index bypass only if the toggle is confirmed to affect reads, or use a narrowly scoped read-path variant. Preserve the existing database and its index state.
- [ ] **R3. Test causal add-backs and reverts.** Start by restoring #10961 on the pinned PR tree, then test small groups from the reverted #11030 bundle guided by R2. Keep each experiment separately identifiable. Distinguish dense range and aggregation from storage/decoder effects, then test Q04 planner or grouped output changes. Confirm positive findings with the smallest individual patch and a reciprocal revert when feasible. Use the two available ECS hosts for optimized builds and transfer binaries to the single benchmark host. Build one candidate concurrently per ECS only while disk and memory allow.
- [ ] **R4. Verify the fix.** Repeat the direct comparison in both orders on the four-day directory, test all 12 queries, and record value or tolerance parity plus Q06/Q07 guardrails. Record each conclusion with commit, exact patch, latency and CPU deltas, counters and profile evidence, and remaining uncertainty.

## Experiment log

| ID | Status | Variant or evidence | Result |
| --- | --- | --- | --- |
| R0 | Done | `7c307da7` vs. `3cea0837f`, one shared-directory pair | Q05/Q10/Q11 are 23–32% slower on the PR. Q04 is 13% slower and Q03 is near noise. |
| R1 | Done | AB/BA plus common-base `e6f7d06ad` | Q04/Q05/Q10/Q11 reproduced with exact digests. |
| R1-A | Queued | Consecutive main A/A | Noise-floor check for Q03 and small changes. |
| R2 | Localized | Q04/Q05/Q10/Q11 CPU profiles, counters and native plans | Wide rate CPU on Q05/Q10/Q11. Multi-input partial/final `max` on Q04. Causal variants pending. |
| R2-I | In progress | On-disk series-index inventory and runtime selection | Four columnar-series manifests are present. The latest listed bucket ends at 09:26 UTC on March 25, 18 minutes before the timed query endpoint. Measure actual coverage and fallback before attributing the regression. |
| R3-A | Building | Restore #10961 alone by reverting `7b5d6eb57` on `97b8f2ba8` | Variant `424e2ecb` is building on `.54`. |
| R3-B | Building | On main, batch float ranges only once all points are ready | Variant `f3b9b0fc` is building on `.57`. The direct revert conflicts with subsequent range optimizations. This one-condition control bypasses partial-window batching while preserving later code. |

Statuses move from queued to running to done as artifacts are verified. Record negative experiments as well as positive ones. Keep raw profiles and benchmark data outside Git. Add reproducible commands, pinned commits and compact summaries to this branch.


## First replay observations

The first controlled pair reproduced Q04/Q05/Q10/Q11 and kept the Q06/Q07 improvements. Canonical response digests matched in these comparisons. For Q05 and Q10, PR CPU rose about 30% and 34%, while total measured discovery wait and payload fetch wait fell. PR also reported both indexed and unindexed discovery for these requests. Main reports the combined discovery wait without the split labels. These counters make missing index coverage less likely to explain the entire slowdown, and identify the covered-versus-tail replay and native range evaluation profiles as the next checks. Storage sums are cumulative across workers and describe activity, so they should not be subtracted from request wall time.


### AB/BA reproduction and common-base control

Main and PR each ran twice, in `main, PR, PR, main` order. Common base `e6f7d06ad` ran once afterward on the same directory. Each query received two warmups and five timed requests per arm. The table uses the median of the two round medians for main and PR, and CPU time is the average per request across rounds. Every timed response for each query had the same normalized digest across all five runs.

| Query | Main wall (ms) | Common base wall (ms) | PR wall (ms) | PR vs. main wall | PR vs. main CPU |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q03 | 1,168.9 | 1,172.1 | 1,178.7 | +0.8% | +3.7% |
| Q04 | 698.7 | 709.1 | 810.3 | +16.0% | +37.1% |
| Q05 | 1,526.9 | 1,663.2 | 2,028.7 | +32.9% | +31.8% |
| Q06 | 109.8 | 110.0 | 38.6 | −64.8% | −47.2% |
| Q07 | 82.1 | 78.8 | 39.7 | −51.7% | −45.0% |
| Q09 | 728.0 | 728.1 | 568.5 | −21.9% | +13.8% |
| Q10 | 1,155.8 | 1,175.7 | 1,594.8 | +38.0% | +33.7% |
| Q11 | 1,733.7 | 1,717.9 | 2,150.1 | +24.0% | +30.3% |

The common-base control also beats the PR on Q04/Q05/Q10/Q11, including on server CPU. This confirms those slowdowns predate the additional commits in `7c307da7`. Q09 is a useful guardrail for the storage hypothesis since the PR had lower wall latency despite higher server CPU.


### Profile and plan evidence

- **Q05, Q10, Q11:** The native `rate` stage received the same input row counts and produced the same output counts on both builds. Its reported self-compute rose from 2.83 to 4.56 s, 1.99 to 3.41 s, and 2.69 to 4.58 s respectively. Cumulative CPU samples under `RangeEvaluator::evaluate` were about 22% on main and 44% on the PR for all three. Main exercised `GridSeriesBuilder::push_float_span`. PR still exercised `extrapolated_rate_batch`, so the distinction is ready-window and output batching rather than a complete loss of batch evaluation. #10961 and later range-kernel changes remain the causal candidates.
- **Q04:** Main evaluates one complete `max` in 109 ms of reported self-compute. PR emits 5.12 million intermediate `max` state points across 593 batches and merges them before the namespace sum. Its partial and final `max` stages reported 258 and 399 ms. The downstream namespace sum and division had similar costs. The isolated control should disable the multi-input `max` state split from the PR's native segment planner while leaving single-input aggregate splitting in place.
- **Series index:** PR exercised both indexed and unindexed discovery, and the wide rate nodes processed exactly the same number of raw samples as main. The covered-versus-tail check remains useful for quantifying index sensitivity. The current profiles localize the larger costs above the storage reader.

Self-compute times are observed operator totals across worker tasks. Flamegraph percentages are inclusive samples from separate profiling runs.
