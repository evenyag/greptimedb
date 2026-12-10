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
- [x] **R1-A. Quantify repeated-run variation.** Run consecutive main A/A to establish a noise floor for near-equal queries such as Q03. A merge preview remains useful if a later experiment points to a main-only interaction.
- [ ] **R2. Localize each reproduced regression.** Capture counters before and after a repeated single-query block, including SST and sample reads and bytes, decoder and discovery timing, range evaluation, aggregate and join counts, and process CPU. Compare native query plans and `TQL ANALYZE` in a separate diagnostic pass. Collect comparable CPU flamegraphs for Q05/Q10/Q11 first, then Q04. Measure useful subexpressions such as selector and rate, grouped aggregate, then scalar, histogram, or vector operations. Keep timing and profiling runs separate.
- [x] **R2-I. Test the series-index hypothesis on the affected workload.** Compared the published coverage, discovery counters, and matched short slices on both binaries. Measure broader index effects separately if later changes increase fallback work.
- [ ] **R3. Test causal add-backs and reverts.** Start by restoring #10961 on the pinned PR tree, then test small groups from the reverted #11030 bundle guided by R2. Keep each experiment separately identifiable. Distinguish dense range and aggregation from storage/decoder effects, then test Q04 planner or grouped output changes. Confirm positive findings with the smallest individual patch and a reciprocal revert when feasible. Use the two available ECS hosts for optimized builds and transfer binaries to the single benchmark host. Build one candidate concurrently per ECS only while disk and memory allow.
- [ ] **R4. Verify the fix.** Repeat the direct comparison in both orders on the four-day directory, test all 12 queries, and record value or tolerance parity plus Q06/Q07 guardrails. Record each conclusion with commit, exact patch, latency and CPU deltas, counters and profile evidence, and remaining uncertainty.

## Experiment log

| ID | Status | Variant or evidence | Result |
| --- | --- | --- | --- |
| R0 | Done | `7c307da7` vs. `3cea0837f`, one shared-directory pair | Q05/Q10/Q11 are 23–32% slower on the PR. Q04 is 13% slower and Q03 is near noise. |
| R1 | Done | AB/BA plus common-base `e6f7d06ad` | Q04/Q05/Q10/Q11 reproduced with exact digests. |
| R1-A | Done | Consecutive main A/A | Q03/Q04/Q11 changed by less than 1% in wall time, Q05 by 4.0%, and Q10 by 5.0%. CPU variation stayed within 1.2% for all five. |
| R2 | Localized | Q04/Q05/Q10/Q11 CPU profiles, counters and native plans | Wide rate CPU on Q05/Q10/Q11. Multi-input partial/final `max` on Q04. Causal variants pending. |
| R2-I | Done | On-disk series-index inventory and covered/tail replays | The tail drove much more fallback discovery. PR spent less CPU than main on all three tail probes. |
| R3-A | Done | Restore #10961 alone by reverting `7b5d6eb57` on `97b8f2ba8` | `424e2ecb` improved Q05/Q10/Q11 by 7.7%/15.1%/17.0% in wall time and 11.4%/12.4%/9.2% in CPU, with exact digests. |
| R3-B | Done | On main, batch float ranges only once all points are ready | `f3b9b0fc` kept Q05/Q10/Q11 CPU within 1% of main. The one-condition control isolates ready-window eligibility and preserves later output and rate-kernel changes. |
| R3-C | Building | Disable multi-input `max` state splitting on the PR | Variant `5832f580` is building on `.54`. |
| R3-D | Building | Restore common-base range evaluator and grid-builder files on top of #10961 | Variant `646e9809` is building on `.57` to measure the range-related changes that remain after R3-A. |
| R3-E | Building | Restore only #10975’s portable grouped shuffled-float decoder on the pinned PR | Variant `05c5c71d` is building on `.54`. The replay will collect wall latency, CPU, fetch and discovery counters, decode timers and profiles. |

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

- **Q05, Q10, Q11:** The native `rate` stage received the same input row counts and produced the same output counts on both builds. Its reported self-compute rose from 2.83 to 4.56 s, 1.99 to 3.41 s, and 2.69 to 4.58 s respectively. Cumulative CPU samples under `RangeEvaluator::evaluate` were about 22% on main and 44% on the PR for all three. Main exercised `GridSeriesBuilder::push_float_span`. PR still exercised `extrapolated_rate_batch`, so the distinction is ready-window and output batching while batch rate evaluation remains active. #10961 and later range-kernel changes remain the causal candidates.
- **Q04:** Main evaluates one complete `max` in 109 ms of reported self-compute. PR emits 5.12 million intermediate `max` state points across 593 batches and merges them before the namespace sum. Its partial and final `max` stages reported 258 and 399 ms. The downstream namespace sum and division had similar costs. The isolated control should disable the multi-input `max` state split from the PR's native segment planner while leaving single-input aggregate splitting in place.
- **Series index:** PR exercised both indexed and unindexed discovery, and the wide rate nodes processed exactly the same number of raw samples as main. The covered-versus-tail replay below quantifies index sensitivity. The full-window profiles localize the larger costs above the storage reader.

Self-compute times are observed operator totals across worker tasks. Flamegraph percentages are inclusive samples from separate profiling runs.


### Series-index coverage probes

The 09:07–09:19 UTC slice exercises the indexed time range. The 09:32–09:44 UTC slice has its five-minute lookback beyond the last listed index bucket on March 25. The PR counters still saw some indexed discovery because physical SST coverage can extend across a query boundary. Unindexed discovery dominated the tail. Each pair returned exact response digests.

| Query | Covered main CPU (ms) | Covered PR CPU (ms) | Tail main CPU (ms) | Tail PR CPU (ms) | PR discovery wait covered / tail (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q05 | 241.1 | 203.9 | 432.5 | 327.5 | 9.7 / 37.4 |
| Q10 | 178.7 | 156.7 | 328.0 | 246.5 | 6.7 / 24.5 |
| Q11 | 253.7 | 208.2 | 708.2 | 470.8 | 18.5 / 163.2 |

The uncovered tail costs more on each build, and PR CPU is lower on every short probe, including the tail with much more fallback. Together with the full-range operator evidence, these checks point away from missing coverage as the main explanation for the full-range regressions.


### #10961 isolated add-back

The `PR, add-back, add-back, PR` replay confirmed a direct contribution from the removed batching patch. Each arm used the original four-day directory and matched response digests on every query tested. Q04 remained within 1% on latency and CPU. Q06 remained within 1%, and Q07 improved by another 9.6% in wall time. The remaining CPU gap on the broad rate queries justifies the narrower common-base range module comparison.

| Query | PR wall (ms) | Add-back wall (ms) | Wall change | PR CPU (ms) | Add-back CPU (ms) | CPU change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q05 | 1,961.4 | 1,810.7 | −7.7% | 6,792.6 | 6,015.9 | −11.4% |
| Q10 | 1,547.7 | 1,313.3 | −15.1% | 5,220.6 | 4,572.3 | −12.4% |
| Q11 | 2,211.7 | 1,835.0 | −17.0% | 6,730.1 | 6,111.7 | −9.2% |


### Main ready-window eligibility control

Requiring a complete float range before main enters the batch path did not reproduce the full PR gap. Q05/Q10/Q11 server CPU changed −0.3%/−0.9%/+0.1%, with exact digests. Q09 CPU increased 5.4%. The main control keeps optimized grid output and the later batch rate kernel. The positive #10961 add-back covers more than the eligibility predicate, so continue narrowing the costs using the range-module comparison.

### Remaining decisions

1. **Finish the isolated Q04 test.** Confirm whether variant `5832f580` restores the complete `max` plan, removes the intermediate state traffic, and recovers wall time and CPU while preserving exact responses. Use Q03 and Q08 as adjacent shape controls.
2. **Measure the rest of the range-path gap.** Compare `646e9809` against the #10961-only build. If it closes the gap, split the candidate into [#11012's rate-kernel work](https://github.com/GreptimeTeam/greptimedb/pull/11012) (reset cursor and extrapolation factor reuse) and [#11022's contiguous range-grid batching and output](https://github.com/GreptimeTeam/greptimedb/pull/11022). Test whichever isolated patch applies cleanly, and narrow further only if the results change the recommendation.
3. **Validate the smallest candidate across all 12 queries.** Replay both orders on the same directory, verify canonical responses and CPU, and check that Q06/Q07/Q09 retain their latency gains. Record any remaining gap, then recommend which changes to retain or restore in #11075.

Series-index coverage remains relevant to absolute query cost. The same-directory coverage probes and operator evidence make a broad index-related revert a lower priority for explaining these regressions.

### Storage reader breakdown

Each row averages the per-request counter deltas across both orders of the full-window replay. Times are cumulative across reader workers. The fetch and discovery timers measure elapsed activity and cannot be added to decode time to calculate end-to-end storage latency. These are warm runs on the same database.

| Query | Payload fetch, main → PR (ms) | Discovery, main → PR (ms) | Columnar decode, main → PR (ms) | Fetched bytes, main → PR (MB) |
| --- | ---: | ---: | ---: | ---: |
| Q04 | 100 → 23 | 29 → 11 | 225 → 304 | 4.74 → 4.95 |
| Q05 | 487 → 87 | 58 → 42 | 666 → 914 | 8.38 → 7.30 |
| Q10 | 444 → 35 | 43 → 32 | 528 → 717 | 6.72 → 6.28 |
| Q11 | 1,189 → 49 | 288 → 172 | 673 → 927 | 15.62 → 13.18 |

The decode counter rises by 35–38%. Accounting differs between the reader implementations, and CPU flamegraphs independently show the PR spending a larger share in shuffled float decode. On Q05/Q10/Q11, `decode_shuffled_float` accounts for about 3.6–3.8% of PR samples versus 0.8–1.1% on main. Main transposes byte planes in groups; the PR calls the scalar per-row gather. Test an isolated add-back of [#10975's portable grouped transpose](https://github.com/GreptimeTeam/greptimedb/pull/10975) to measure its effect while preserving the PR's read-ahead and discovery changes. Series-index selection is a separate reader cost.


### #10975 evaluation

The variant restores the portable grouped transpose and codec boundary tests on the benchmarked PR tree. It uses the same encoded data, eager sequence handling, read-ahead, discovery path, and PromQL execution.

1. Run `PR, add-back, add-back, PR` on the same existing database. Use Q04/Q05/Q10/Q11 for the main comparison, Q03 for a wide non-rate query, and Q06/Q07/Q08/Q09 as guardrails. Save canonical response digests for all timed requests.
2. Compare shuffled-float CPU flamegraph samples, cumulative columnar decode time, process CPU and query wall time. Check requested and fetched bytes and discovery time to account for storage scheduling variance. Profile separately from the scored requests.
3. If the decoder add-back earns its place on its own, include it with the confirmed range and Q04 changes for a 12-query verification. Compare the combined build against pinned main and the original PR in both orders with the same cgroup and startup settings.
