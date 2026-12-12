# PR #11075 query regression investigation

Investigate why the full-data Narthex replay is slower on individual queries after the changes in [GreptimeDB #11075](https://github.com/GreptimeTeam/greptimedb/pull/11075). The scope is the existing four-day `metricsbench-k8s` Narthex database, with the same serial three-day query window used in the [original full-data benchmark](https://github.com/GreptimeTeam/o11ybench/issues/360#issuecomment-7572601637). Use its database directory in place and run only one GreptimeDB server against it at a time.

## Revert-only follow-up

[Draft PR #11162](https://github.com/GreptimeTeam/greptimedb/pull/11162) contains the five final commits. #11075 remains separate.

The final [four-day comparison](#four-day-revert-comparison) keeps grouped vector matching and aggregation. The initial experiment below explains the selection. All rounds used the same fresh directory. Main advanced by #11076 after the benchmark started. The baseline remains pinned to the parent of that change.

Compare [main 9877c5e9](https://github.com/GreptimeTeam/greptimedb/commit/9877c5e9ccfec087329105d8db6c725638acf4b9) with the combined removals [`7b091031b3`](https://github.com/evenyag/greptimedb/commit/7b091031b3b5284af5d911adfcf0551ca69212c9). Use the net diff of [#11075 at 775f6575](https://github.com/GreptimeTeam/greptimedb/tree/775f65759cf4524a0d8cf4c6e68f68587fe72557) to select parts of [#11030](https://github.com/GreptimeTeam/greptimedb/pull/11030). Keep main's grouped decoder, range and grid execution, restored planner paths, and [#11061](https://github.com/GreptimeTeam/greptimedb/pull/11061) series publication. Defer new discovery code, explicit AVX paths and key validators.

| Original work | Scope of removal | Experiment commits |
| --- | --- | --- |
| [#10967](https://github.com/GreptimeTeam/greptimedb/pull/10967) | Offset-based varint cursor | [`4248396e1d`](https://github.com/evenyag/greptimedb/commit/4248396e1d53079f3eae5b226af8b7d57e433ef1) |
| [#11009](https://github.com/GreptimeTeam/greptimedb/pull/11009) | Instant selection fast paths, retaining [#11022](https://github.com/GreptimeTeam/greptimedb/pull/11022) grid accounting | [`79ea854b94`](https://github.com/evenyag/greptimedb/commit/79ea854b94fc54eeff2edfab8ea81e4d49e5961f), [`056bff8b09`](https://github.com/evenyag/greptimedb/commit/056bff8b09a21320527321ba72ed7e732d6e0327) |
| [#10993](https://github.com/GreptimeTeam/greptimedb/pull/10993), [#11010](https://github.com/GreptimeTeam/greptimedb/pull/11010), [#11011](https://github.com/GreptimeTeam/greptimedb/pull/11011) | Specialized aggregate export, sum and extrema merging | [`bdd4849ac6`](https://github.com/evenyag/greptimedb/commit/bdd4849ac68453dfc939928b3479dd675e1957ae) |
| [#10998](https://github.com/GreptimeTeam/greptimedb/pull/10998) | Dense grouped vector matching | [`195821215c`](https://github.com/evenyag/greptimedb/commit/195821215c8bbd5b3a01c36a97e0f64ce8b333f3) |
| [#11024](https://github.com/GreptimeTeam/greptimedb/pull/11024) | Adapter dictionary schema cache | [`0612005434`](https://github.com/evenyag/greptimedb/commit/0612005434d383f79076025664e237b10fe2bbc3) |
| [#11000](https://github.com/GreptimeTeam/greptimedb/pull/11000) | Distributed categorization reuse | [`04e5f28bfb`](https://github.com/evenyag/greptimedb/commit/04e5f28bfb2af1d94f5ea6e3423c3863bd50d460) |
| [#11025](https://github.com/GreptimeTeam/greptimedb/pull/11025) | Selected planning, global limit and region batch shortcuts, preserving timezone checks | [`a675b73d5a`](https://github.com/evenyag/greptimedb/commit/a675b73d5abc667a300ed35a8a96e1df94d0cdf8), [`7b091031b3`](https://github.com/evenyag/greptimedb/commit/7b091031b3b5284af5d911adfcf0551ca69212c9) |

- [x] Separate the changes and run formatting checks.
- [x] Build both revisions and check the affected crates.
- [x] Ingest all 46,842 files on main and verify receipts, flush and index publication.
- [x] Run main, candidate, candidate, main on one database and compare per-query latency, CPU, storage and responses.
- [x] Investigate any query above +5% latency or +3% CPU with repeat measurements and selective restores as needed.
- [x] Publish results and link the separate draft PR.

### Revert build checks

All benchmark binaries passed revision and checksum checks. The initial combined candidate and final draft df041f53 produced the same test counts and failures shown below. Tests on the same build host used the locked nightly profile.

| Check | Main | Combined reverts |
| --- | --- | --- |
| PromQL | 1,384 passed, 1 failed, 1 ignored | 1,384 passed, 1 failed, 1 ignored |
| Query | 1,386 passed, 4 failed, 1 ignored | 1,385 passed, 4 failed, 1 ignored |
| Mito2 | — | 3,226 passed, 1 ignored |
| Table | — | 171 passed |
| Selected native PromQL integration tests | — | 2 passed |
| Formatting and Clippy for affected crates | — | Passed |

Both revisions failed the same five tests. The histogram bridge test compared NaNs with opposite signs. The four planner failures cover mixed native histogram field selection, quantile, range functions and predict_linear. The candidate drops one test for pointer reuse in the removed global limit shortcut. Dependency checking passed with a redundant sqlparser ignore warning in common-query.

### Initial combined experiment

Main [`9877c5e9`](https://github.com/GreptimeTeam/greptimedb/commit/9877c5e9ccfec087329105d8db6c725638acf4b9) and candidate [`7b091031`](https://github.com/evenyag/greptimedb/commit/7b091031b3b5284af5d911adfcf0551ca69212c9) used the same database freshly written by main. Single-request ingestion completed for all 46,842 original files covering 4,684,147,200 samples, and the table flushed successfully.

The geometric mean change across queries was **+1.0% wall time** and **-1.5% server CPU**. All 12 queries matched exactly across all 240 measured and 96 warmup responses. Queries exceeding +5% wall time or +3% CPU include Q08, Q12.

| Query | Main p50 (ms) | candidate p50 (ms) | Wall Δ | Main CPU (ms) | candidate CPU (ms) | CPU Δ | Response |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Q01 | 9.57 | 9.81 | +2.5% | 13.43 | 10.49 | -21.9% | Exact |
| Q02 | 622.96 | 625.90 | +0.5% | 1,955.02 | 1,948.97 | -0.3% | Exact |
| Q03 | 1,127.82 | 1,137.18 | +0.8% | 3,770.80 | 3,746.17 | -0.7% | Exact |
| Q04 | 664.49 | 674.61 | +1.5% | 2,021.45 | 2,035.67 | +0.7% | Exact |
| Q05 | 1,678.71 | 1,709.54 | +1.8% | 5,957.62 | 5,979.63 | +0.4% | Exact |
| Q06 | 37.04 | 37.77 | +2.0% | 106.06 | 106.98 | +0.9% | Exact |
| Q07 | 32.40 | 33.09 | +2.1% | 84.03 | 85.43 | +1.7% | Exact |
| Q08 | 64.13 | 68.18 | +6.3% | 157.29 | 164.43 | +4.5% | Exact |
| Q09 | 655.04 | 619.55 | -5.4% | 1,515.20 | 1,470.48 | -3.0% | Exact |
| Q10 | 1,109.31 | 1,128.58 | +1.7% | 3,940.76 | 3,964.53 | +0.6% | Exact |
| Q11 | 1,451.61 | 1,505.66 | +3.7% | 5,326.88 | 5,231.25 | -1.8% | Exact |
| Q12 | 28.18 | 26.77 | -5.0% | 49.27 | 50.90 | +3.3% | Exact |

Wall time is the median of the two round medians. CPU is the mean cgroup CPU per measured request across both rounds. Each main/candidate/candidate/main round used two warmups and five measured requests per query, a 6 GiB cgroup with no swap, and a 30-second step over March 22–25, 2025. Both builds used native PromQL with selector and range caches disabled.

Ingestion and the first main timing pass ran from `2026-12-12T09:45:48Z` through `2026-12-12T20:03:09Z`.

Peak cgroup memory in round order was 3.01 GiB, 2.01 GiB, 2.20 GiB, 1.87 GiB. All four processes exited cleanly with zero OOM kills.

#### Storage

The fresh database used 13.60 GiB on disk after the main run, with 12.40 GiB excluding WAL. Both binaries queried that same database. Stage times below sum elapsed time across readers per request. The stage counters can overlap and do not sum to query latency.

| Query | Fetch, main → candidate (ms) | Discovery, main → candidate (ms) | Decode, main → candidate (ms) | Fetched, main → candidate (MB) |
| --- | ---: | ---: | ---: | ---: |
| Q01 | 0.23 → 0.23 | 0.25 → 0.29 | 0.18 → 0.17 | 0.06 → 0.06 |
| Q02 | 41.25 → 43.07 | 1.56 → 1.73 | 217.92 → 209.11 | 0.43 → 0.43 |
| Q03 | 83.02 → 80.96 | 3.17 → 3.33 | 373.39 → 351.39 | 0.67 → 0.67 |
| Q04 | 57.11 → 61.83 | 2.39 → 3.01 | 222.97 → 215.07 | 0.66 → 0.66 |
| Q05 | 145.03 → 147.57 | 5.89 → 6.70 | 747.28 → 699.71 | 1.09 → 1.09 |
| Q06 | 21.56 → 22.92 | 0.52 → 0.55 | 5.36 → 4.91 | 0.95 → 0.95 |
| Q07 | 39.00 → 37.32 | 0.68 → 0.76 | 6.21 → 5.42 | 0.94 → 0.94 |
| Q08 | 40.96 → 34.24 | 0.71 → 0.86 | 12.40 → 11.82 | 0.66 → 0.66 |
| Q09 | 384.14 → 357.38 | 3.02 → 3.36 | 112.01 → 105.29 | 2.80 → 2.80 |
| Q10 | 118.79 → 113.96 | 3.81 → 4.64 | 547.75 → 514.37 | 0.89 → 0.89 |
| Q11 | 302.27 → 304.20 | 10.75 → 10.40 | 760.42 → 719.49 | 1.99 → 1.99 |
| Q12 | 3.04 → 2.65 | 0.34 → 0.35 | 2.27 → 2.36 | 0.27 → 0.27 |

### Q08 and Q12 follow-up

Repeat each query 30 times after two warmups in each round. The main/main control used two rounds. The comparison used four rounds per build in BAAB ABBA order, with main as A. Every response digest matched within each query.

| Experiment | Query | Main p50 (ms) | Other p50 (ms) | Wall Δ | Main CPU (ms) | Other CPU (ms) | CPU Δ |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Main/main | Q08 | 66.06 | 67.20 | +1.7% | 158.15 | 157.39 | -0.5% |
| Main/main | Q12 | 26.93 | 26.63 | -1.1% | 47.28 | 47.22 | -0.1% |
| All removals | Q08 | 65.43 | 70.04 | +7.0% | 157.73 | 162.22 | +2.8% |
| All removals | Q12 | 26.61 | 27.27 | +2.5% | 48.11 | 48.11 | +0.0% |

Q12's CPU increase did not repeat. Q08 multiplies two vectors with group_left. In separate 12-second CPU profiles, binary_vectors_with_reservation accounted for 0.94% of main samples and 2.87% of candidate samples. The follow-up [a09ba058](https://github.com/evenyag/greptimedb/commit/a09ba05804717f70f33faa57f772919afb7d33db) keeps #10998. Its only difference from the first experiment is vector_match.rs.

### Keep grouped vector matching

Main [`9877c5e9`](https://github.com/GreptimeTeam/greptimedb/commit/9877c5e9ccfec087329105d8db6c725638acf4b9) and PR [`a09ba058`](https://github.com/evenyag/greptimedb/commit/a09ba05804717f70f33faa57f772919afb7d33db) used the same database freshly written by main. Single-request ingestion completed for all 46,842 original files covering 4,684,147,200 samples, and the table flushed successfully.

The geometric mean change across queries was **-0.6% wall time** and **-0.3% server CPU**. All 12 queries matched exactly across all 240 measured and 96 warmup responses. Queries exceeding +5% wall time or +3% CPU include Q05, Q10, Q11.

| Query | Main p50 (ms) | PR p50 (ms) | Wall Δ | Main CPU (ms) | PR CPU (ms) | CPU Δ | Response |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Q01 | 9.99 | 9.58 | -4.1% | 12.59 | 10.43 | -17.2% | Exact |
| Q02 | 623.81 | 630.70 | +1.1% | 1,940.16 | 1,955.60 | +0.8% | Exact |
| Q03 | 1,136.61 | 1,138.14 | +0.1% | 3,767.01 | 3,788.24 | +0.6% | Exact |
| Q04 | 666.03 | 674.79 | +1.3% | 2,017.10 | 2,036.29 | +1.0% | Exact |
| Q05 | 1,801.41 | 1,688.52 | -6.3% | 5,848.73 | 6,182.13 | +5.7% | Exact |
| Q06 | 37.10 | 37.87 | +2.1% | 106.18 | 107.76 | +1.5% | Exact |
| Q07 | 32.93 | 32.81 | -0.3% | 84.45 | 84.76 | +0.4% | Exact |
| Q08 | 63.91 | 62.93 | -1.5% | 157.78 | 158.91 | +0.7% | Exact |
| Q09 | 652.92 | 628.53 | -3.7% | 1,512.33 | 1,481.87 | -2.0% | Exact |
| Q10 | 1,157.19 | 1,146.12 | -1.0% | 3,923.45 | 4,078.55 | +4.0% | Exact |
| Q11 | 1,462.00 | 1,493.91 | +2.2% | 5,259.68 | 5,421.17 | +3.1% | Exact |
| Q12 | 26.77 | 27.76 | +3.7% | 50.09 | 50.23 | +0.3% | Exact |

Wall time is the median of the two round medians. CPU is the mean cgroup CPU per measured request across both rounds. Each main/PR/PR/main round used two warmups and five measured requests per query, a 6 GiB cgroup with no swap, and a 30-second step over March 22–25, 2025. Both builds used native PromQL with selector and range caches disabled.

Ingestion and the first main timing pass ran from `2026-12-12T09:45:48Z` through `2026-12-12T20:03:09Z`.

Peak cgroup memory in round order was 1.80 GiB, 2.09 GiB, 1.83 GiB, 1.94 GiB. All four processes exited cleanly with zero OOM kills.

#### Storage

The fresh database used 13.60 GiB on disk after the main run, with 12.40 GiB excluding WAL. Both binaries queried that same database. Stage times below sum elapsed time across readers per request. The stage counters can overlap and do not sum to query latency.

| Query | Fetch, main → PR (ms) | Discovery, main → PR (ms) | Decode, main → PR (ms) | Fetched, main → PR (MB) |
| --- | ---: | ---: | ---: | ---: |
| Q01 | 0.23 → 0.22 | 0.25 → 0.20 | 0.18 → 0.17 | 0.06 → 0.06 |
| Q02 | 41.55 → 42.20 | 1.52 → 1.35 | 217.63 → 208.15 | 0.43 → 0.43 |
| Q03 | 84.15 → 83.01 | 3.08 → 2.63 | 373.69 → 351.15 | 0.67 → 0.67 |
| Q04 | 58.47 → 63.03 | 2.97 → 1.84 | 224.40 → 213.70 | 0.66 → 0.66 |
| Q05 | 152.75 → 129.70 | 6.33 → 4.63 | 748.40 → 704.03 | 1.09 → 1.09 |
| Q06 | 23.89 → 21.85 | 0.50 → 0.43 | 5.14 → 4.87 | 0.95 → 0.95 |
| Q07 | 41.45 → 43.09 | 0.66 → 0.57 | 5.58 → 5.35 | 0.94 → 0.94 |
| Q08 | 28.94 → 41.62 | 0.70 → 0.55 | 12.28 → 11.77 | 0.66 → 0.66 |
| Q09 | 400.02 → 381.85 | 4.35 → 3.05 | 112.76 → 105.51 | 2.80 → 2.80 |
| Q10 | 116.02 → 125.25 | 4.07 → 2.99 | 546.79 → 523.89 | 0.89 → 0.89 |
| Q11 | 303.81 → 302.29 | 10.76 → 10.68 | 768.35 → 726.38 | 1.99 → 1.99 |
| Q12 | 3.23 → 3.69 | 0.32 → 0.29 | 2.42 → 2.20 | 0.27 → 0.27 |

### Follow-up measurements

Use four rounds per build in BAAB ABBA order. Each round has two warmups followed by 30 scored requests for short queries or 10 for Q05, Q10 and Q11. Each row compares with its own contemporary main runs. All response digests matched. The main/main control for the heavy queries used seven scored requests per round.

| Revision | Query | Main p50 (ms) | Other p50 (ms) | Wall Δ | Main CPU (ms) | Other CPU (ms) | CPU Δ |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Main/main | Q05 | 1636.47 | 1674.57 | +2.3% | 5896.59 | 5968.38 | +1.2% |
| Main/main | Q10 | 1183.54 | 1110.34 | -6.2% | 3860.88 | 3901.12 | +1.0% |
| Main/main | Q11 | 1442.49 | 1444.55 | +0.1% | 5280.69 | 5281.09 | +0.0% |
| a09ba058 | Q08 | 64.73 | 65.27 | +0.8% | 157.17 | 158.08 | +0.6% |
| a09ba058 | Q12 | 26.82 | 26.78 | -0.1% | 48.13 | 48.37 | +0.5% |
| a09ba058 | Q05 | 1667.67 | 1711.22 | +2.6% | 5844.39 | 6075.59 | +4.0% |
| a09ba058 | Q10 | 1108.36 | 1123.67 | +1.4% | 3882.88 | 3984.58 | +2.6% |
| a09ba058 | Q11 | 1444.28 | 1517.19 | +5.0% | 5231.88 | 5352.44 | +2.3% |
| df041f53 | Q01 | 9.12 | 9.35 | +2.5% | 9.74 | 9.86 | +1.3% |
| df041f53 | Q05 | 1658.96 | 1668.93 | +0.6% | 5913.97 | 5801.98 | -1.9% |
| df041f53 | Q08 | 65.01 | 65.13 | +0.2% | 157.55 | 157.05 | -0.3% |
| df041f53 | Q10 | 1110.33 | 1085.91 | -2.2% | 3886.46 | 3807.88 | -2.0% |
| df041f53 | Q11 | 1484.83 | 1417.80 | -4.5% | 5230.23 | 5108.33 | -2.3% |
| df041f53 | Q12 | 26.54 | 26.99 | +1.7% | 48.02 | 48.61 | +1.2% |

The separate CPU profiles for a09ba058 showed AggregateRuntime::accumulate rising from 4.65% to 7.16% of samples on Q05, 4.38% to 9.15% on Q10 and 3.61% to 8.22% on Q11. The final build differs from a09ba058 only in aggregate.rs and aggregate/state.rs. Keep #10993, #11010 and #11011 together. Their individual contributions remain unmeasured. Q12 crossed the CPU threshold in the final full run, then measured +1.2% on repeat. Short-query rows use the idle rerun after local checksum work overlapped an earlier repeat.

### Final commits

- [`b0f0c19fdd`](https://github.com/evenyag/greptimedb/commit/b0f0c19fddd6ea301bd810889ab73962e6634291) revert(mito2): simplify the series varint cursor
- [`e487d541d2`](https://github.com/evenyag/greptimedb/commit/e487d541d28ce25c77e82f974106744f6aad0811) revert(promql): use one selection loop for instant evaluation
- [`5797a62253`](https://github.com/evenyag/greptimedb/commit/5797a622538ad8fdd2e1a7905b22f0324cc5c7f0) revert(table): remove scan adapter schema caching
- [`06fc4e2675`](https://github.com/evenyag/greptimedb/commit/06fc4e2675238af748b6d9b6de7048581af56f78) revert(query): restore distributed plan categorization at each decision
- [`df041f5328`](https://github.com/evenyag/greptimedb/commit/df041f5328dec6c37ca06c16975d3ea9bb0b5198) revert(query): remove planning context and region batch reuse

### Four-day revert comparison

Main [`9877c5e9`](https://github.com/GreptimeTeam/greptimedb/commit/9877c5e9ccfec087329105d8db6c725638acf4b9) and PR [`df041f53`](https://github.com/evenyag/greptimedb/commit/df041f5328dec6c37ca06c16975d3ea9bb0b5198) used the same database freshly written by main. Single-request ingestion completed for all 46,842 original files covering 4,684,147,200 samples, and the table flushed successfully.

The geometric mean change across queries was **-0.8% wall time** and **-0.6% server CPU**. All 12 queries matched exactly across all 240 measured and 96 warmup responses. Queries exceeding +5% wall time or +3% CPU include Q12.

| Query | Main p50 (ms) | PR p50 (ms) | Wall Δ | Main CPU (ms) | PR CPU (ms) | CPU Δ | Response |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Q01 | 9.33 | 9.70 | +4.0% | 10.34 | 10.36 | +0.1% | Exact |
| Q02 | 630.21 | 618.16 | -1.9% | 1,941.93 | 1,935.99 | -0.3% | Exact |
| Q03 | 1,138.61 | 1,133.81 | -0.4% | 3,769.97 | 3,752.30 | -0.5% | Exact |
| Q04 | 660.68 | 665.63 | +0.7% | 2,019.31 | 2,025.21 | +0.3% | Exact |
| Q05 | 1,675.46 | 1,738.96 | +3.8% | 5,868.47 | 5,769.31 | -1.7% | Exact |
| Q06 | 36.94 | 37.85 | +2.5% | 107.39 | 106.53 | -0.8% | Exact |
| Q07 | 33.46 | 32.03 | -4.3% | 87.49 | 85.00 | -2.9% | Exact |
| Q08 | 63.98 | 64.02 | +0.1% | 158.61 | 157.41 | -0.8% | Exact |
| Q09 | 655.87 | 594.92 | -9.3% | 1,505.35 | 1,447.21 | -3.9% | Exact |
| Q10 | 1,157.60 | 1,107.10 | -4.4% | 3,919.52 | 3,845.99 | -1.9% | Exact |
| Q11 | 1,460.64 | 1,447.68 | -0.9% | 5,250.25 | 5,261.27 | +0.2% | Exact |
| Q12 | 28.57 | 28.91 | +1.2% | 47.55 | 49.81 | +4.8% | Exact |

Wall time is the median of the two round medians. CPU is the mean cgroup CPU per measured request across both rounds. Each main/PR/PR/main round used two warmups and five measured requests per query, a 6 GiB cgroup with no swap, and a 30-second step over March 22–25, 2025. Both builds used native PromQL with selector and range caches disabled.

Ingestion and the first main timing pass ran from `2026-12-12T09:45:48Z` through `2026-12-12T20:03:09Z`.

Peak cgroup memory in round order was 1.99 GiB, 2.14 GiB, 2.32 GiB, 2.48 GiB. All four processes exited cleanly with zero OOM kills.

#### Storage

The fresh database used 13.60 GiB on disk after the main run, with 12.40 GiB excluding WAL. Both binaries queried that same database. Stage times below sum elapsed time across readers per request. The stage counters can overlap and do not sum to query latency.

| Query | Fetch, main → PR (ms) | Discovery, main → PR (ms) | Decode, main → PR (ms) | Fetched, main → PR (MB) |
| --- | ---: | ---: | ---: | ---: |
| Q01 | 0.22 → 0.23 | 0.19 → 0.24 | 0.17 → 0.16 | 0.06 → 0.06 |
| Q02 | 40.43 → 41.24 | 1.29 → 1.45 | 215.78 → 208.24 | 0.43 → 0.43 |
| Q03 | 81.35 → 82.21 | 2.49 → 2.87 | 372.97 → 351.54 | 0.67 → 0.67 |
| Q04 | 62.41 → 53.82 | 2.20 → 2.56 | 223.64 → 211.75 | 0.66 → 0.66 |
| Q05 | 155.04 → 137.03 | 5.11 → 5.64 | 747.11 → 699.97 | 1.09 → 1.09 |
| Q06 | 20.68 → 21.90 | 0.45 → 0.49 | 5.17 → 4.91 | 0.95 → 0.95 |
| Q07 | 38.17 → 36.79 | 0.55 → 0.67 | 5.63 → 5.26 | 0.94 → 0.94 |
| Q08 | 38.84 → 36.15 | 0.60 → 0.78 | 12.77 → 12.12 | 0.66 → 0.66 |
| Q09 | 366.29 → 367.34 | 2.89 → 2.92 | 111.90 → 105.71 | 2.80 → 2.80 |
| Q10 | 119.08 → 114.87 | 3.17 → 3.70 | 549.76 → 511.10 | 0.89 → 0.89 |
| Q11 | 307.92 → 286.21 | 10.91 → 10.42 | 762.35 → 718.35 | 1.99 → 1.99 |
| Q12 | 2.60 → 2.62 | 0.27 → 0.33 | 2.16 → 2.40 | 0.27 → 0.27 |

## Starting evidence

The first pair used the same data directory, 6 GiB per server, no swap, native PromQL, and disabled selector and range result caches. Main ran first. The PR build is [`3cea0837f`](https://github.com/evenyag/greptimedb/commit/3cea0837fa4abaf7e0549f79b72cd88ffc1d63dc), with the same Git tree as its original head [`97b8f2ba8`](https://github.com/evenyag/greptimedb/commit/97b8f2ba8d774e9873f263b00f45a7f096a825a0). Upstream main is [`7c307da7`](https://github.com/GreptimeTeam/greptimedb/commit/7c307da7be0bb6a58bc1eb83b1a5fb2426a89557). The two commits share base [`e6f7d06ad`](https://github.com/GreptimeTeam/greptimedb/commit/e6f7d06ad344d625a79d94cf6e54f0801f4fe42a), so the initial comparison includes unrelated upstream changes. At investigation start, PR head [`3a6c84cf`](https://github.com/evenyag/greptimedb/commit/3a6c84cfae9496df33dc3ed6f372d31ad19f4f9d) adds four test-only commits to the benchmarked revision.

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
- [x] **R1. Reproduce on the existing database.** Ran the pinned binaries in both orders under matched query and cache settings, and replayed their common base [`e6f7d06ad`](https://github.com/GreptimeTeam/greptimedb/commit/e6f7d06ad344d625a79d94cf6e54f0801f4fe42a). Saved per-attempt latency, cgroup CPU, memory and OOM evidence, and normalized response digests. Q04/Q05/Q10/Q11 reproduced against both controls.
- [x] **R1-A. Quantify repeated-run variation.** Run consecutive main A/A to establish a noise floor for near-equal queries such as Q03. A merge preview remains useful if a later experiment points to a main-only interaction.
- [x] **R2. Localize each reproduced regression.** Captured reader counters, server CPU, native plans and separate flamegraphs for Q04/Q05/Q10/Q11. Operator timings identify the wide `rate()` cost and the Q04 partial and final aggregation exchange. The decoder add-back isolates the smaller storage cost.
- [x] **R2-I. Test the series-index hypothesis on the affected workload.** Compared the published coverage, discovery counters, and matched short slices on both binaries. Measure broader index effects separately if later changes increase fallback work.
- [x] **R3. Test causal add-backs and reverts.** Start by restoring #10961 on the pinned PR tree, then test small groups from the reverted #11030 bundle guided by R2. Keep each experiment separately identifiable. Distinguish dense range and aggregation from storage/decoder effects, then test Q04 planner or grouped output changes. Confirm positive findings with the smallest individual patch and a reciprocal revert when feasible. Use the two available ECS hosts for optimized builds and transfer binaries to the single benchmark host. Build one candidate concurrently per ECS only while disk and memory allow.
- [x] **R4. Verify the fix.** Repeat the direct comparison in both orders on the four-day directory, test all 12 queries, and record value or tolerance parity plus Q06/Q07 guardrails. Record each conclusion with commit, exact patch, latency and CPU deltas, counters and profile evidence, and remaining uncertainty.

- [x] **R5. Update [#11075](https://github.com/GreptimeTeam/greptimedb/pull/11075).** The delivery messages name the exact and partial source-PR restores. All six delivery trees match the benchmark branch. Both integration checks passed, and the PR branch and description were updated.

## Commit and verification checklist

Use the full four-day database in place. Compare each candidate with its immediate baseline in `baseline, candidate, candidate, baseline` order. Use a fresh GreptimeDB process for each arm, native PromQL, the 6 GiB cgroup, zero swap, and the same 12-query file, three-day query window and disabled result caches. Keep profiling separate from the timed blocks. Check exact response digests before attributing any latency change.

| Task | Patch and base | Build | Replay | Evidence review |
| --- | --- | --- | --- | --- |
| R3-A | Revert [`7b5d6eb57`](https://github.com/evenyag/greptimedb/commit/7b5d6eb578bd766d8a9f8d6e46236ded7df020f5) on [`97b8f2ba8`](https://github.com/evenyag/greptimedb/commit/97b8f2ba8d774e9873f263b00f45a7f096a825a0) to restore [#10961](https://github.com/GreptimeTeam/greptimedb/pull/10961), candidate [`424e2ecb`](https://github.com/evenyag/greptimedb/commit/424e2ecb50a3df25c30ed3c10f181b598eb8cf74) | Verified | Done | Q05/Q10/Q11 recovered part of their latency. Q06 stayed within 1%; Q07 improved. |
| R3-B | Restrict batched range evaluation to complete input on main [`7c307da7`](https://github.com/GreptimeTeam/greptimedb/commit/7c307da7be0bb6a58bc1eb83b1a5fb2426a89557), candidate [`f3b9b0fc`](https://github.com/evenyag/greptimedb/commit/f3b9b0fcefae266e1b228ca85cf6586c469eb4ab) | Verified | Done | Wide rate CPU stayed within 1% of main. Keep as a negative control. |
| R3-C | On [`97b8f2ba8`](https://github.com/evenyag/greptimedb/commit/97b8f2ba8d774e9873f263b00f45a7f096a825a0), keep the multi-input `min` split and bypass the `max` split from the grouping change at [`97b8f2ba8`](https://github.com/evenyag/greptimedb/commit/97b8f2ba8d774e9873f263b00f45a7f096a825a0), candidate [`5832f580`](https://github.com/evenyag/greptimedb/commit/5832f58050c0bd44704fc60e63475fa7bdd0680b) | Verified | Done | Q04 returned to complete `max`; Q09 wall regressed 12.9%. A selective rule is needed. |
| R3-D | Restore common-base range evaluator, rate kernel and grid output from [`e6f7d06ad`](https://github.com/GreptimeTeam/greptimedb/commit/e6f7d06ad344d625a79d94cf6e54f0801f4fe42a) on the #10961 add-back [`424e2ecb`](https://github.com/evenyag/greptimedb/commit/424e2ecb50a3df25c30ed3c10f181b598eb8cf74), candidate [`646e9809`](https://github.com/evenyag/greptimedb/commit/646e98091f04e913d7f02f533fb4c3bd667c5417) | Verified | Done | Q05/Q10/Q11 CPU was within 1.8% of main. Exact responses and Q06/Q07/Q09 gains held. |
| R3-E | Restore the portable grouped float transpose from [#10975](https://github.com/GreptimeTeam/greptimedb/pull/10975) on [`97b8f2ba8`](https://github.com/evenyag/greptimedb/commit/97b8f2ba8d774e9873f263b00f45a7f096a825a0), candidate [`05c5c71d`](https://github.com/evenyag/greptimedb/commit/05c5c71db4501b2eba295ab88540fff285910232) | Verified | Verified | Decode time fell 32–35% across Q04/Q05/Q10/Q11. Server CPU fell 3.3–6.0% and all nine query digests matched. |
| R3-F | Add the [#11012](https://github.com/GreptimeTeam/greptimedb/pull/11012) reset-cursor and rate-factor series ([`982b3d973`](https://github.com/GreptimeTeam/greptimedb/pull/11012/commits/982b3d973da51fae744e2d77bb74f5029fb53d02), [`553ba058b`](https://github.com/GreptimeTeam/greptimedb/pull/11012/commits/553ba058befb1686919410e57c098079cdb6ef3f), [`0e77a6ea5`](https://github.com/GreptimeTeam/greptimedb/pull/11012/commits/0e77a6ea535dbc5584406ae514124e9a01636173), [`da0e0181b`](https://github.com/GreptimeTeam/greptimedb/pull/11012/commits/da0e0181b2cc7427f70228a63e2b38a4b904b1d4), [`8e8202d2d`](https://github.com/GreptimeTeam/greptimedb/pull/11012/commits/8e8202d2d6f18811caa349c67da405f1aa40b8aa)) on [`424e2ecb`](https://github.com/evenyag/greptimedb/commit/424e2ecb50a3df25c30ed3c10f181b598eb8cf74), candidate [`eb199aff`](https://github.com/evenyag/greptimedb/commit/eb199aff84ff5bc05b20deec7de3a64c5288572f) | Verified | Done | Rate-only saved 6.4–9.2% CPU versus #10961 alone and left Q05/Q10/Q11 5.4–8.7% above main in CPU. |
| R3-G | Port [#11022](https://github.com/GreptimeTeam/greptimedb/pull/11022) contiguous grid batching ([`d05fda8fd`](https://github.com/GreptimeTeam/greptimedb/pull/11022/commits/d05fda8fd87b3e1d0affc9066db4281b1a21550e), integrated derivative [`4ab07fd15`](https://github.com/GreptimeTeam/greptimedb/commit/4ab07fd15dbc0f7b90093eb083a0184a6b04480f)) on [`424e2ecb`](https://github.com/evenyag/greptimedb/commit/424e2ecb50a3df25c30ed3c10f181b598eb8cf74), candidate [`130047b18`](https://github.com/evenyag/greptimedb/commit/130047b18e229c1806d57f87170bc9b8619991aa) | Patch archived | Deferred | The R3-D/R3-F comparison measures the grid and output changes with the rate kernel in place. The standalone grid-only patch remains available. |
| R4 | On PR head [`3a6c84cf`](https://github.com/evenyag/greptimedb/commit/3a6c84cfae9496df33dc3ed6f372d31ad19f4f9d), restore #10961 and the common-base range implementation, and keep `max` complete when immediately consumed by `sum` | Verified [`ab81272c`](https://github.com/evenyag/greptimedb/commit/ab81272c0f821092014d7db46991b838b8393ebb) | Verified | Q04/Q05/Q10/Q11 p50 recovered to main or better with exact responses. Q04 uses complete `max` and Q09 retains its split. |
| R4b | Add the grouped float decoder to the R4 code, candidate [`84f15647`](https://github.com/evenyag/greptimedb/commit/84f156477ee40a97eed78c8c55a08d76f7e6bb49) | Verified | Verified | Lower CPU than R4 on the four recovered queries, exact responses across all 12, and the expected Q04 and Q09 plans. |

- [x] R3-A. Build, replay and verify #10961 alone.
- [x] R3-B. Build, replay and verify the main batch-eligibility control.
- [x] R3-C. Build and verify the candidate binary.
- [x] R3-C. Finish both replay orders and verify Q04 plan, cost and response parity.
- [x] R3-C2. Capture Q04/Q09 native plans for both arms and measure intermediate state volume.
- [x] R3-C3. Implement a selective split rule for `max` directly below `sum`.
- [x] R3-C3. Check that R4 recovers Q04 while keeping the split and its wall-latency benefit on Q09.
- [x] R3-D. Finish the matched replay and verify the full range-module add-back.
- [x] R3-F/R3-G. Evaluate the narrower rate-kernel build and compare with the full range add-back to determine whether it can shrink the verified change.
- [x] R3-E. Finish the decoder replay and profiles and record decode and query CPU separately.
- [x] R4b. Verify the combined decoder add-back against R4 and main.
- [x] R4b. Confirm Q04 and Q09 native plans on the decoder combination.
- [x] R3-F. Prepare the five-commit rate-kernel add-back on the #10961 control.
- [x] R3-F. Build and test the isolated #11012-style rate-kernel patch.
- [x] R3-G. Prepare the contiguous grid and output patch on the #10961 control.
- [x] R3-G. Evaluate whether a grid-only build is needed for the fix recommendation. It remains archived for an independent test.
- [x] R4. Assemble the first combined runtime candidate on the current PR head.
- [x] R4. Verify the full 12-query replay against main and the original PR.
- [x] R4. Pass the four focused multi-source planner tests.
- [x] R4. Pass both native PromQL integration checks. The Q04 assertions are in test-only commit [`14b330c5`](https://github.com/evenyag/greptimedb/commit/14b330c54db187a6c614c46e56e8d4199324e016).
- [x] R4/R4b. Run the PromQL crate tests and record the histogram assertion failure.
- [x] R4b. Verify the clipped-tail float decoder test.
- [x] R4. Keep the full range-and-grid bundle and include the verified decoder add-back.

## Experiment log

| ID | Status | Variant or evidence | Result |
| --- | --- | --- | --- |
| R0 | Done | [`7c307da7`](https://github.com/GreptimeTeam/greptimedb/commit/7c307da7be0bb6a58bc1eb83b1a5fb2426a89557) vs. [`3cea0837f`](https://github.com/evenyag/greptimedb/commit/3cea0837fa4abaf7e0549f79b72cd88ffc1d63dc), one shared-directory pair | Q05/Q10/Q11 are 23–32% slower on the PR. Q04 is 13% slower and Q03 is near noise. |
| R1 | Done | AB/BA plus common-base [`e6f7d06ad`](https://github.com/GreptimeTeam/greptimedb/commit/e6f7d06ad344d625a79d94cf6e54f0801f4fe42a) | Q04/Q05/Q10/Q11 reproduced with exact digests. |
| R1-A | Done | Consecutive main A/A | Q03/Q04/Q11 changed by less than 1% in wall time, Q05 by 4.0%, and Q10 by 5.0%. CPU variation stayed within 1.2% for all five. |
| R2 | Localized | Q04/Q05/Q10/Q11 CPU profiles, counters and native plans | Wide rate CPU on Q05/Q10/Q11. Multi-input partial/final `max` on Q04. Causal variants pending. |
| R2-I | Done | On-disk series-index inventory and covered/tail replays | The tail drove much more fallback discovery. PR spent less CPU than main on all three tail probes. |
| R3-A | Done | Restore #10961 alone by reverting [`7b5d6eb57`](https://github.com/evenyag/greptimedb/commit/7b5d6eb578bd766d8a9f8d6e46236ded7df020f5) on [`97b8f2ba8`](https://github.com/evenyag/greptimedb/commit/97b8f2ba8d774e9873f263b00f45a7f096a825a0) | [`424e2ecb`](https://github.com/evenyag/greptimedb/commit/424e2ecb50a3df25c30ed3c10f181b598eb8cf74) improved Q05/Q10/Q11 by 7.7%/15.1%/17.0% in wall time and 11.4%/12.4%/9.2% in CPU, with exact digests. |
| R3-B | Done | On main, batch float ranges only once all points are ready | [`f3b9b0fc`](https://github.com/evenyag/greptimedb/commit/f3b9b0fcefae266e1b228ca85cf6586c469eb4ab) kept Q05/Q10/Q11 CPU within 1% of main. The one-condition control isolates ready-window eligibility and preserves later output and rate-kernel changes. |
| R3-C | Done | Disable multi-input `max` state splitting on the PR | [`5832f580`](https://github.com/evenyag/greptimedb/commit/5832f58050c0bd44704fc60e63475fa7bdd0680b) recovered Q04 (−14.3% wall, −24.0% CPU, exact digests). Q09 wall rose 12.9%, so a global bypass has a tradeoff. |
| R3-D | Done | Restore common-base range evaluator and grid-builder files on top of #10961 | [`646e9809`](https://github.com/evenyag/greptimedb/commit/646e98091f04e913d7f02f533fb4c3bd667c5417) closed the remaining wide-rate cost gap with exact response digests. |
| R3-E | Done | Restore only #10975’s portable grouped shuffled-float decoder on the pinned PR | Variant [`05c5c71d`](https://github.com/evenyag/greptimedb/commit/05c5c71db4501b2eba295ab88540fff285910232) built on `.54`. Both timing and profiling passes completed with exact response digests across all nine timed queries. |

Statuses move from queued to running to done as artifacts are verified. Record negative experiments as well as positive ones. Keep raw profiles and benchmark data outside Git. Add reproducible commands, pinned commits and compact summaries to this branch.


## First replay observations

The first controlled pair reproduced Q04/Q05/Q10/Q11 and kept the Q06/Q07 improvements. Canonical response digests matched in these comparisons. For Q05 and Q10, PR CPU rose about 30% and 34%, while total measured discovery wait and payload fetch wait fell. PR also reported both indexed and unindexed discovery for these requests. Main reports the combined discovery wait without the split labels. These counters make missing index coverage less likely to explain the entire slowdown, and identify the covered-versus-tail replay and native range evaluation profiles as the next checks. Storage sums are cumulative across workers and describe activity, so they should not be subtracted from request wall time.


### AB/BA reproduction and common-base control

Main and PR each ran twice, in `main, PR, PR, main` order. Common base [`e6f7d06ad`](https://github.com/GreptimeTeam/greptimedb/commit/e6f7d06ad344d625a79d94cf6e54f0801f4fe42a) ran once afterward on the same directory. Each query received two warmups and five timed requests per arm. The table uses the median of the two round medians for main and PR, and CPU time is the average per request across rounds. Every timed response for each query had the same normalized digest across all five runs.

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

The common-base control also beats the PR on Q04/Q05/Q10/Q11, including on server CPU. This confirms those slowdowns predate the additional commits in [`7c307da7`](https://github.com/GreptimeTeam/greptimedb/commit/7c307da7be0bb6a58bc1eb83b1a5fb2426a89557). Q09 is a useful guardrail for the storage hypothesis since the PR had lower wall latency despite higher server CPU.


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

1. **Narrow the Q04 planner change.** Variant [`5832f580`](https://github.com/evenyag/greptimedb/commit/5832f58050c0bd44704fc60e63475fa7bdd0680b) restored the complete `max` plan and recovered Q04. Compare Q04 and Q09 plans and data shape to retain the useful split on Q09.
2. **Measure the rest of the range-path gap.** Compare [`646e9809`](https://github.com/evenyag/greptimedb/commit/646e98091f04e913d7f02f533fb4c3bd667c5417) against the #10961-only build. If it closes the gap, split the candidate into [#11012's rate-kernel work](https://github.com/GreptimeTeam/greptimedb/pull/11012) (reset cursor and extrapolation factor reuse) and [#11022's contiguous range-grid batching and output](https://github.com/GreptimeTeam/greptimedb/pull/11022). Test whichever isolated patch applies cleanly, and narrow further only if the results change the recommendation.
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


The timed decoder replay returned exact responses on all nine queries. Cumulative decode time dropped by 32–35% on Q04/Q05/Q10/Q11 with the same decoded row counts. Server CPU fell by 3.3%, 6.0%, 4.5% and 4.7% respectively. Q04, Q10 and Q11 p50 improved by 2.3%, 10.2% and 4.5%. Q05 p50 rose 1.3%. The codec add-back partly recovers the wide-query cost. The range and planner experiments recover the larger regressions.

| Query | Decode time, PR → decoder add-back (ms) | Shuffled-float decoder samples, PR → add-back | Fetched bytes Δ |
| --- | ---: | ---: | ---: |
| Q04 | 343 → 223 | 3.83% → 0.61% | 0.0% |
| Q05 | 948 → 613 | 4.93% → 0.54% | 0.0% |
| Q10 | 713 → 487 | 4.71% → 0.86% | +1.2% |
| Q11 | 924 → 619 | 4.01% → 1.03% | +1.1% |

The profile percentages use the busiest call path through the decoder in each diagnostic flamegraph. Fetch and discovery timing varied across runs with nearly the same fetched bytes and identical decoded rows. The counter and flamegraph changes agree that the add-back reduces decoder cost.

### Q04 planner isolation

[`5832f580`](https://github.com/evenyag/greptimedb/commit/5832f58050c0bd44704fc60e63475fa7bdd0680b) changed Q04 p50 from 805.46 to 690.22 ms and server CPU from 2,727.57 to 2,073.41 ms per request, against main's earlier 698.7 ms and 2,003.4 ms. Both candidate plans used a single complete `max` (106–107 ms of operator self-compute), replacing the original partial and final operators and eliminating 5.12 million intermediate state points. All nine query digests matched. Q09 wall latency increased 12.9% even as CPU fell 9.6%, so keep the blanket bypass as a causal control and test a selective rule. In the follow-up plans, Q09’s partial stage reduced 4.42 million input points to 276,512 state points before exchange, a 16× reduction. Q04 reduced 11.06 million to 5.12 million, about 2.16×. This difference makes pre-exchange reduction a candidate predictor. The current plans establish the state counts and differing latency behavior.

### Full range add-back

The paired replay of [`646e9809`](https://github.com/evenyag/greptimedb/commit/646e98091f04e913d7f02f533fb4c3bd667c5417) confirmed that the restored range and grid code recovers the remaining wide-rate cost. Q05 and Q10 p50 were +0.5% and −0.3% from pinned main. Q11 was 7.3% faster. Server CPU for all three was within 1.8% of main. All eight queries returned exact digests against the #10961-only control and main. Q06, Q07 and Q09 retained wall-latency gains of 64.2%, 57.4% and 30.1% against main. Q04 remained slower, as expected for a change confined to the range path.

The two Q05 diagnostic runs lowered cumulative `rate()` self-compute from 3.65–3.66 s to 2.59–2.69 s. Q10 fell from 2.71–2.73 s to 1.94–1.99 s, and Q11 from 3.37–3.64 s to 2.46–2.58 s.

### Rate kernel in isolation

The [#11012](https://github.com/GreptimeTeam/greptimedb/pull/11012) reset-cursor and extrapolation-factor series returned exact digests across eight queries. The rate-only build recovered part of the remaining wide-`rate()` CPU after #10961. Its main reference comes from the nearby R4 replay of the pinned main binary. Tested separately with matched controls, the full range-and-grid build used another 6.7–6.8% less CPU than the rate-only build on Q05/Q10/Q11.

| Query | CPU Δ vs #10961 alone | Rate-only CPU Δ vs main | Rate-only wall Δ vs main | Full range CPU (ms) | Rate-only CPU (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q05 | −6.4% | +8.1% | −0.1% | 5,248.38 | 5,623.01 |
| Q10 | −9.2% | +8.7% | +9.4% | 3,916.44 | 4,202.42 |
| Q11 | −8.1% | +5.4% | +2.9% | 5,252.25 | 5,629.42 |

Keep the validated range and grid bundle. The rate-only build leaves a repeatable CPU gap. R3-D adds the grid and output changes on top of the same rate kernel, which supports their contribution in combination. The grid-only patch remains unbenchmarked.

### First combined fix

Runtime candidate [`ab81272c`](https://github.com/evenyag/greptimedb/commit/ab81272c0f821092014d7db46991b838b8393ebb) combines #10961 and the common-base range evaluator with a narrower planner guard. For a `sum` directly consuming a `max`, the planner leaves `max` complete in its evaluated segment. Other extrema splits remain eligible, including `max` feeding the `topk` branch on Q09. A separate test-only commit [`14b330c5`](https://github.com/evenyag/greptimedb/commit/14b330c54db187a6c614c46e56e8d4199324e016) aligns the Q04 integration assertions with the new intended plan.

The verified build from `.57` completed `main, PR, fix, fix, PR, main` against the existing database. The Q04 and Q09 diagnostic plans confirm the expected native operators. The first planner run passed three tests. Its Q09 assertion expected the final `max` at the root of the fused tree. The benchmark plan and existing planner tests place it below ranking. Test-only commit [`44ea8d94`](https://github.com/evenyag/greptimedb/commit/44ea8d945f18690624989c8ec1a9d17ebba696ca) corrects the assertion. The focused codec test and all four planner tests passed on `.54`. Both integration tests passed in the library test target. The Q04 fixture verified complete `max` and labelled parity. The segmentation fixture verified the gather boundaries and matching answers. R3-F reproduced a partial improvement and supports keeping the full range patch. The [R4b branch](https://github.com/evenyag/greptimedb/tree/bench/pr11075-fix-with-decoder) adds the decoder commit [`84f15647`](https://github.com/evenyag/greptimedb/commit/84f156477ee40a97eed78c8c55a08d76f7e6bb49) on top. Its paired replay confirmed the incremental CPU benefit against R4. The same test-only correction is [`d9b7c0da`](https://github.com/evenyag/greptimedb/commit/d9b7c0daf2522f9b15b3a26c05d1fee49de26fdc) on that branch.

### Rust validation

The PromQL unit suite at [`84f15647`](https://github.com/evenyag/greptimedb/commit/84f156477ee40a97eed78c8c55a08d76f7e6bb49) reported 1,370 passed, one ignored and one failed. Separate filtered runs passed all 76 range-evaluation tests and all 26 grid tests. The one failure was `histogram_eval::legacy_bridge::tests::scale_and_divide_by_are_the_native_mul_and_div`. The existing histogram test expects bitwise equality from two arithmetic paths. Its `nan_sum` differed only by the sign bit of a quiet NaN, which Rust leaves unspecified for arithmetic results. The pinned PR baseline was not tested with this unit suite. [Rust floating-point documentation](https://doc.rust-lang.org/std/primitive.f64.html#nan-bit-patterns)

The focused Mito2 unit test `shuffled_float_transpose_preserves_clipped_values_and_tail` passed on the combined decoder candidate. All four tests under `native_fused_multi_source_` passed after the test-only ranking assertion correction.

The two integration tests `native_promql_real_query_q04_namespace_cpu_requests` and `native_promql_cuts_segments_only_where_a_gather_would_swallow_them` each ran and passed with the exact library test filter.

### Combined candidate commits

The [candidate branch](https://github.com/evenyag/greptimedb/tree/bench/pr11075-fix-candidate) stacks these commits on PR head [`3a6c84cf`](https://github.com/evenyag/greptimedb/commit/3a6c84cfae9496df33dc3ed6f372d31ad19f4f9d). The [experiment archive](https://github.com/evenyag/greptimedb/tree/bench/pr11075-regression-experiments) preserves the exact revisions used for the separate tests.

| Order | Commit | Change |
| ---: | --- | --- |
| 1 | [`721b066bb`](https://github.com/evenyag/greptimedb/commit/721b066bb9fd312cc61488ebebcf0d926cdd7410) | Restore float range batching from [#10961](https://github.com/GreptimeTeam/greptimedb/pull/10961). |
| 2 | [`741a57e75`](https://github.com/evenyag/greptimedb/commit/741a57e754cdd2896f8d1ff5ca172f97f63e3774) | Keep `max` complete when directly consumed by `sum`. |
| 3 | [`ab81272c`](https://github.com/evenyag/greptimedb/commit/ab81272c0f821092014d7db46991b838b8393ebb) | Restore the common-base range evaluator and grid output. This is the benchmark binary revision. |
| 4 | [`14b330c5`](https://github.com/evenyag/greptimedb/commit/14b330c54db187a6c614c46e56e8d4199324e016) | Update the Q04 integration assertions for the expected native PromQL plan. |
| 5 | [`44ea8d94`](https://github.com/evenyag/greptimedb/commit/44ea8d945f18690624989c8ec1a9d17ebba696ca) | Verify the final `max` within the ranked segment. Runtime code is unchanged by both test commits. |

### Combined replay result

The R4 binary recovered all four reproduced latency regressions. Q04, Q05, Q10 and Q11 are 12.8–24.6% faster than the original PR. Their server CPU use fell 23.1–25.3% from the original PR and is within 2.6% of pinned main. Q06, Q07 and Q09 kept their wall-latency gains against main. The six replay rounds produced 360 scored responses. Each query had identical canonical digests, series counts and point counts across all three binaries. All six processes exited cleanly with zero cgroup OOM kills.

`TQL ANALYZE VERBOSE` confirmed one complete `max` on Q04, with 104 ms self-compute across 11.06 million input samples. The original PR sent 5,124,113 intermediate state points through partial and final `max`. Q09 kept partial and final `max`, with 4,424,192 input points reduced to 276,512 intermediate points before exchange. These plans confirm that the selective guard recovers Q04 while preserving Q09’s split.

The R4 storage counters stayed close to the original PR. Across the four recovered queries, R4 decoded the same row counts and reported 303–932 ms of cumulative decode per request, 34–40% above main. Payload-fetch and discovery times remained below main. The latency recovery therefore holds with the PR reader and decoder in place. The R4b replay below measures the decoder optimization on top of this recovered runtime.

| Query | R4 p50 (ms) | Wall Δ vs main | CPU Δ vs main | Wall Δ vs original PR | CPU Δ vs original PR |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q04 | 685.41 | −1.3% | +2.3% | −12.8% | −23.6% |
| Q05 | 1,554.86 | −2.5% | −1.4% | −23.4% | −25.1% |
| Q10 | 1,138.29 | −1.8% | +1.7% | −24.6% | −23.1% |
| Q11 | 1,630.01 | −6.7% | −2.6% | −21.7% | −25.3% |
| Q06 | 38.59 | −64.3% | −47.8% | +0.6% | −0.6% |
| Q07 | 36.06 | −56.4% | −53.6% | −10.5% | −16.3% |
| Q09 | 520.29 | −28.8% | −0.9% | −8.8% | −11.3% |

### Delivered PR commits

The six commits below were fast-forwarded onto [GreptimeDB #11075](https://github.com/GreptimeTeam/greptimedb/pull/11075) after the integration checks passed. Each Git tree matches its benchmark counterpart. The delivery messages identify the exact #10961 patch and the portions from #10975, #11012 and #11022.

| Order | Delivered commit | Benchmark counterpart | Change |
| ---: | --- | --- | --- |
| 1 | [`8871c0bba`](https://github.com/evenyag/greptimedb/commit/8871c0bba4398793c1ee2eb912eb92614fcd1749) | [`721b066bb`](https://github.com/evenyag/greptimedb/commit/721b066bb9fd312cc61488ebebcf0d926cdd7410) | perf(promql): restore float range batching from #10961 |
| 2 | [`2828a524c`](https://github.com/evenyag/greptimedb/commit/2828a524cd3837c1e42f51d77d44b21ee0ba69db) | [`741a57e75`](https://github.com/evenyag/greptimedb/commit/741a57e754cdd2896f8d1ff5ca172f97f63e3774) | perf(promql): keep nested max complete before a sum |
| 3 | [`b714f691c`](https://github.com/evenyag/greptimedb/commit/b714f691c6854f683c64ce140023005ae61d3e0c) | [`ab81272c0`](https://github.com/evenyag/greptimedb/commit/ab81272c0f821092014d7db46991b838b8393ebb) | perf(promql): restore the rate kernel and contiguous grid output |
| 4 | [`88f38de4d`](https://github.com/evenyag/greptimedb/commit/88f38de4de96b963e0d3faab50453c5609522645) | [`14b330c54`](https://github.com/evenyag/greptimedb/commit/14b330c54db187a6c614c46e56e8d4199324e016) | test(promql): verify complete max in Q04 integration plans |
| 5 | [`c5198ad14`](https://github.com/evenyag/greptimedb/commit/c5198ad148a28f1f73ef6738c28b1bb2fb641364) | [`84f156477`](https://github.com/evenyag/greptimedb/commit/84f156477ee40a97eed78c8c55a08d76f7e6bb49) | perf(mito2): restore the grouped float decoder from #10975 |
| 6 | [`c2b5f3571`](https://github.com/evenyag/greptimedb/commit/c2b5f3571959e6b17d108232bde15b732f8a4305) | [`d9b7c0daf`](https://github.com/evenyag/greptimedb/commit/d9b7c0daf2522f9b15b3a26c05d1fee49de26fdc) | test(promql): find the final max inside the ranked segment |

### Recommended commit order

The [recommended branch](https://github.com/evenyag/greptimedb/tree/bench/pr11075-fix-with-decoder) applies these six commits to [PR head `3a6c84cf`](https://github.com/evenyag/greptimedb/commit/3a6c84cfae9496df33dc3ed6f372d31ad19f4f9d). [Compare the complete patch](https://github.com/evenyag/greptimedb/compare/3a6c84cfae9496df33dc3ed6f372d31ad19f4f9d...d9b7c0daf2522f9b15b3a26c05d1fee49de26fdc)

| Order | Commit | Change |
| ---: | --- | --- |
| 1 | [`721b066bb`](https://github.com/evenyag/greptimedb/commit/721b066bb9fd312cc61488ebebcf0d926cdd7410) | Restore the exact [#10961 patch](https://github.com/GreptimeTeam/greptimedb/commit/ed7b401be3f519461ef5bd257610bedba38442e9). Git reports identical patch IDs. |
| 2 | [`741a57e75`](https://github.com/evenyag/greptimedb/commit/741a57e754cdd2896f8d1ff5ca172f97f63e3774) | Keep the multi-source `max` complete directly below a `sum`. |
| 3 | [`ab81272c`](https://github.com/evenyag/greptimedb/commit/ab81272c0f821092014d7db46991b838b8393ebb) | Restore five range-evaluation and grid files from the common base, including [#11012](https://github.com/GreptimeTeam/greptimedb/pull/11012) rate-kernel work and the [#11022](https://github.com/GreptimeTeam/greptimedb/pull/11022) contiguous-grid work. |
| 4 | [`14b330c5`](https://github.com/evenyag/greptimedb/commit/14b330c54db187a6c614c46e56e8d4199324e016) | Update the Q04 integration plan assertions. |
| 5 | [`84f15647`](https://github.com/evenyag/greptimedb/commit/84f156477ee40a97eed78c8c55a08d76f7e6bb49) | Restore only the portable shuffled-float transpose and its codec test from [#10975](https://github.com/GreptimeTeam/greptimedb/pull/10975). This is the R4b binary revision. |
| 6 | [`d9b7c0da`](https://github.com/evenyag/greptimedb/commit/d9b7c0daf2522f9b15b3a26c05d1fee49de26fdc) | Check the final `max` within the ranked segment in the planner test. |

### R4b combined replay result

The final candidate was faster than its contemporaneous pinned main across all 12 queries, in both p50 and server CPU. The 12-query geometric means were 26.0% lower for p50 and 18.4% lower for CPU. This replay added another 360 scored requests with exact canonical digests, series counts and point counts for every query across main, R4 and R4b. All six processes exited cleanly with zero cgroup OOM kills. The query digests also match the R4 comparison with the original PR.

| Query | R4b p50 (ms) | Wall Δ vs main | CPU Δ vs main | Wall Δ vs R4 | CPU Δ vs R4 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q04 | 656.63 | −5.4% | −3.4% | −4.3% | −5.7% |
| Q05 | 1,385.40 | −9.1% | −6.7% | −7.1% | −5.1% |
| Q10 | 1,072.93 | −6.2% | −4.8% | −5.8% | −3.3% |
| Q11 | 1,548.82 | −11.6% | −9.3% | −0.3% | −5.9% |
| Q06 | 37.37 | −65.5% | −49.4% | −1.4% | −2.2% |
| Q07 | 35.38 | −57.5% | −55.4% | +3.1% | −0.5% |
| Q09 | 499.87 | −32.0% | −5.0% | −4.5% | −4.8% |

The grouped transpose reduced cumulative decode time by 28–33% versus R4 on the four recovered queries, with identical decoded row counts and nearly identical fetched bytes. CPU fell by 3.3–5.9% on those queries. Q06, Q07 and Q09 retained their gains against main. Q07 p50 was 1.1 ms above R4 and 57.5% below main. All four recovered queries spent less cumulative time decoding than pinned main.

The R4b diagnostic plan confirmed one complete `max` on Q04 and partial and final `max` on Q09. Its Q09 partial stage again reduced 4,424,192 input points to 276,512 intermediate points before exchange.

## Review follow-up

[PR #11075](https://github.com/GreptimeTeam/greptimedb/pull/11075) received five review threads on the delivered candidate. The five fixes were pushed together in [`1be33c3cc`](https://github.com/evenyag/greptimedb/commit/1be33c3cc8fee67e93d2710723b299a288018f7d).

| Review | Change |
| --- | --- |
| [Extrema tie order](https://github.com/GreptimeTeam/greptimedb/pull/11075#discussion_r4870647740) | Use complete aggregation for the multi-source extrema branches. Check the Q09 plan and performance separately. |
| [IPC bounds and cached keys](https://github.com/GreptimeTeam/greptimedb/pull/11075#discussion_r4870647766) | Check bounded reads against decoded timestamps. Validate each decoded key and its directory ID before caching. |
| [Discovery cache admission](https://github.com/GreptimeTeam/greptimedb/pull/11075#discussion_r4870647797) | Borrow filter literals and check cache availability and the size limit before copying them. |
| [Unseen resident keys](https://github.com/GreptimeTeam/greptimedb/pull/11075#discussion_r4870647818) | Validate sparse-key framing and labels when the exact-key lookup misses. |
| [Empty label mappings](https://github.com/GreptimeTeam/greptimedb/pull/11075#discussion_r4870647840) | Store the row count independently and use implicit zero sizes when there are no label columns. |

- [x] Implement the five review fixes and focused regression checks.
- [x] Passed four planner tests, 100 sample storage tests (one ignored), three cache tests and six label tests on `.54`.
- [x] Ran the first 12-query replay with the nightly binary from `.57` against the prior PR and pinned main, using the existing four-day database.
- [x] Push the single review commit to #11075.
- [x] Updated the PR description and verified all five review threads are resolved.

### First review replay

The first review build returned exact digests for all 360 requests. The narrow-query slowdown came with a loss of discovery-cache lookups. The borrowed literal accessor handled plain strings and missed dictionary-encoded tag literals. Q06 and Q07 unindexed discovery time rose from under 1 ms to 111 ms and 123 ms per request respectively.

| Query | Main p50 (ms) | Prior PR p50 (ms) | First review p50 (ms) |
| --- | ---: | ---: | ---: |
| Q06 | 107.18 | 37.68 | 151.82 |
| Q07 | 82.48 | 34.09 | 100.34 |
| Q09 | 733.11 | 498.21 | 781.29 |
| Q12 | 40.55 | 27.73 | 41.67 |

- [x] Pushed [`b09bf5868`](https://github.com/evenyag/greptimedb/commit/b09bf586834fc0c5b1116a16f0b8522d5a42811d) to restore borrowed dictionary lookup. All 96 record-batch tests passed, including the new dictionary-literal test.
- [x] Repeated the six rounds at the pushed dictionary follow-up and confirmed complete extrema on Q04 and Q09.

### Final review replay

The benchmark used [`b09bf5868`](https://github.com/evenyag/greptimedb/commit/b09bf586834fc0c5b1116a16f0b8522d5a42811d), the previous production-equivalent PR binary [`84f15647`](https://github.com/evenyag/greptimedb/commit/84f156477ee40a97eed78c8c55a08d76f7e6bb49), and pinned main [`7c307da7`](https://github.com/GreptimeTeam/greptimedb/commit/7c307da7be0bb6a58bc1eb83b1a5fb2426a89557). All six rounds used the same four-day database in place and produced 360 scored responses. Every query matched both references, all processes exited cleanly, and the cgroups recorded zero OOM kills. The latency shown is the median of the two round p50s. Server CPU is the mean per request across both rounds.

| Query | Main p50 (ms) | Prior PR p50 (ms) | Review p50 (ms) | p50 / CPU Δ vs main | p50 / CPU Δ vs prior PR | Result parity |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| Q01 | 14.00 | 10.88 | 11.23 | -19.7% / -21.5% | +3.2% / +0.3% | Exact |
| Q02 | 655.05 | 611.48 | 624.96 | -4.6% / -3.6% | +2.2% / +0.2% | Exact |
| Q03 | 1,171.55 | 1,103.22 | 1,111.32 | -5.1% / -3.6% | +0.7% / +0.9% | Exact |
| Q04 | 695.22 | 654.32 | 659.03 | -5.2% / -3.0% | +0.7% / +1.1% | Exact |
| Q05 | 1,633.91 | 1,451.39 | 1,465.02 | -10.3% / -6.4% | +0.9% / +2.3% | Exact |
| Q06 | 107.47 | 37.17 | 38.08 | -64.6% / -48.5% | +2.4% / +0.9% | Exact |
| Q07 | 82.86 | 35.00 | 33.78 | -59.2% / -55.0% | -3.5% / -0.3% | Exact |
| Q08 | 86.30 | 69.03 | 67.88 | -21.3% / -19.6% | -1.7% / -17.7% | Exact |
| Q09 | 725.12 | 497.68 | 587.42 | -19.0% / -13.5% | +18.0% / -9.7% | Exact |
| Q10 | 1,140.45 | 1,109.18 | 1,103.61 | -3.2% / -3.0% | -0.5% / +3.9% | Exact |
| Q11 | 1,723.87 | 1,501.98 | 1,507.52 | -12.6% / -7.0% | +0.4% / +1.7% | Exact |
| Q12 | 41.83 | 28.06 | 28.80 | -31.2% / -29.0% | +2.6% / +0.1% | Exact |

Geometric-mean p50 and server CPU were 24.7% and 20.0% below main. Against the prior PR, geometric-mean p50 was 2.0% higher and server CPU was 1.5% lower. Q06 and Q07 regained the prior build’s 14 and 28 discovery-cache hits per request. Q09 used a complete `max` in the diagnostic plan. It ran 18.0% slower than the prior PR and 19.0% faster than main in wall time. Its server CPU fell by 9.7% versus the prior PR.

## New main and fresh four-day run

The new baseline is [`a6f877ea`](https://github.com/GreptimeTeam/greptimedb/commit/a6f877ea5d40faf202dae1b0f667708322d1ef53). It includes the compact Narthex sample descriptors from [#11091](https://github.com/GreptimeTeam/greptimedb/pull/11091). The earlier run used the previous disk format. This run replays the original 46,842 remote-write files covering 4,684,147,200 samples into a fresh database.

- [x] Merge main in [`89d5f28b`](https://github.com/evenyag/greptimedb/commit/89d5f28b6551028d168a251c4c5dfbc097ac8667) and resolve conflicts in the columnar cache, sample reader, and sample tests. Keep main's descriptor format and the PR's layout-aware cache and reader changes.
- [x] Check formatting and verify the persisted sample format and writers match main.
- [x] Build both pinned nightly binaries and verify their checksums and embedded commits on the benchmark host.
- [x] Run focused Rust tests on the merge. Samples had 100 pass and one ignored. Columnar reader, discovery cache, and fused queries had 28, three, and four pass respectively.
- [x] Push the merge to [#11075](https://github.com/GreptimeTeam/greptimedb/pull/11075), confirm GitHub reports no conflicts, and link this rerun in the PR description.
- [x] Start fresh ingestion on main. The dataset metadata check passed and the first writes returned HTTP 204.
- [x] Ingest the full four-day source on the new main, check every remote-write response, flush, and validate the query window.
- [x] Open the same freshly ingested database with both builds. Run all 12 queries in main/PR/PR/main order with the same cache policy, 6 GiB memory, and no swap.
- [x] Record per-query latency, server CPU, and response parity against new main. Update the PR with the results.

### Fresh four-day result

Main [`a6f877ea`](https://github.com/GreptimeTeam/greptimedb/commit/a6f877ea5d40faf202dae1b0f667708322d1ef53) and PR [`89d5f28b`](https://github.com/evenyag/greptimedb/commit/89d5f28b6551028d168a251c4c5dfbc097ac8667) used the same database freshly written by main. Single-request ingestion completed for all 46,842 original files covering 4,684,147,200 samples, and the table flushed successfully.

The geometric mean change across queries was **-11.4% wall time** and **-11.8% server CPU**. All 12 queries matched exactly across all 240 measured and 96 warmup responses. Every query was within 5% of main or faster on both wall time and CPU.

| Query | Main p50 (ms) | PR p50 (ms) | Wall Δ | Main CPU (ms) | PR CPU (ms) | CPU Δ | Response |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Q01 | 9.15 | 8.87 | -3.0% | 9.62 | 9.25 | -3.8% | Exact |
| Q02 | 636.55 | 613.82 | -3.6% | 1,976.97 | 1,867.25 | -5.5% | Exact |
| Q03 | 1,169.58 | 1,101.01 | -5.9% | 3,834.01 | 3,594.48 | -6.2% | Exact |
| Q04 | 686.59 | 647.02 | -5.8% | 2,064.08 | 1,928.07 | -6.6% | Exact |
| Q05 | 1,571.65 | 1,411.77 | -10.2% | 5,415.62 | 4,912.82 | -9.3% | Exact |
| Q06 | 44.22 | 29.91 | -32.4% | 105.52 | 78.08 | -26.0% | Exact |
| Q07 | 36.85 | 27.28 | -26.0% | 88.43 | 60.84 | -31.2% | Exact |
| Q08 | 61.77 | 59.91 | -3.0% | 150.35 | 140.29 | -6.7% | Exact |
| Q09 | 595.62 | 541.57 | -9.1% | 1,434.45 | 1,273.93 | -11.2% | Exact |
| Q10 | 1,197.34 | 1,039.50 | -13.2% | 3,992.40 | 3,651.61 | -8.5% | Exact |
| Q11 | 1,486.17 | 1,359.92 | -8.5% | 5,273.48 | 4,828.19 | -8.4% | Exact |
| Q12 | 27.56 | 24.77 | -10.1% | 44.62 | 38.81 | -13.0% | Exact |

Wall time is the median of the two round medians. CPU is the mean cgroup CPU per measured request across both rounds. Each main/PR/PR/main round used two warmups and five measured requests per query, a 6 GiB cgroup with no swap, and a 30-second step over March 22–25, 2025. The previous disk format and dataset layout make the two benchmark generations separate comparisons.

Ingestion and the first main timing pass ran from `2026-12-10T13:25:33Z` through `2026-12-10T23:06:44Z`.

#### Storage

The fresh database used 13.64 GiB on disk after the main run, with 12.44 GiB excluding WAL. Both binaries queried that same database. Stage times below sum elapsed time across readers per request. The stage counters can overlap and do not sum to query latency.

| Query | Fetch, main → PR (ms) | Discovery, main → PR (ms) | Decode, main → PR (ms) | Fetched, main → PR (MB) |
| --- | ---: | ---: | ---: | ---: |
| Q04 | 49.88 → 23.35 | 8.67 → 6.29 | 238.57 → 221.58 | 0.36 → 0.39 |
| Q05 | 134.43 → 88.56 | 16.52 → 13.25 | 777.02 → 712.25 | 0.71 → 0.57 |
| Q10 | 83.39 → 36.14 | 11.11 → 8.85 | 574.96 → 530.43 | 0.46 → 0.39 |
| Q11 | 191.89 → 60.01 | 50.99 → 34.64 | 765.80 → 715.73 | 1.08 → 0.89 |

<!-- build-results:start -->
## Evaluation results by build

Each completed table compares the build with pinned upstream main [`7c307da7`](https://github.com/GreptimeTeam/greptimedb/commit/7c307da7be0bb6a58bc1eb83b1a5fb2426a89557) and its immediate experimental baseline. Both reference paths query the same existing four-day database with matched settings. Wall time is the median of the two per-round p50s. CPU is the mean per request across the two rounds. Main deltas use the reference below, or the contemporaneous main rounds when available. R3-F uses the nearby R4 main rounds. Response checks compare canonical digests against both the paired experimental baseline and the pinned main reference.

Reproduction, profiling, and the index-window control are reported in their sections above. This section records the commit-level experiments.

### Pinned main reference

| Query | Main p50 (ms) | Main CPU (ms) | Reference replay |
| --- | ---: | ---: | --- |
| Q01 | 14.27 | 14.94 | full |
| Q02 | 646.12 | 1,924.52 | full |
| Q03 | 1,167.75 | 3,661.04 | full |
| Q04 | 694.87 | 2,003.99 | full |
| Q05 | 1,549.93 | 5,206.94 | full |
| Q06 | 107.52 | 193.38 | full |
| Q07 | 81.86 | 189.54 | full |
| Q08 | 85.34 | 194.19 | full |
| Q09 | 728.39 | 1,621.79 | full |
| Q10 | 1,137.63 | 3,849.19 | full |
| Q11 | 1,694.28 | 5,300.34 | full |
| Q12 | 40.70 | 68.15 | full |

### R3-A · #10961 add-back

Baseline `pr`. Candidate [`424e2ecb`](https://github.com/evenyag/greptimedb/commit/424e2ecb50a3df25c30ed3c10f181b598eb8cf74).

| Query | Main p50 (ms) | Baseline p50 (ms) | Candidate p50 (ms) | Wall Δ vs main | Main CPU (ms) | Baseline CPU (ms) | Candidate CPU (ms) | CPU Δ vs main | Response vs baseline / main |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Q03 | 1,167.75 | 1,187.17 | 1,182.69 | +1.3% | 3,661.04 | 3,777.99 | 3,788.30 | +3.5% | Exact / Exact |
| Q04 | 694.87 | 805.01 | 809.74 | +16.5% | 2,003.99 | 2,749.35 | 2,760.89 | +37.8% | Exact / Exact |
| Q05 | 1,549.93 | 1,961.37 | 1,810.67 | +16.8% | 5,206.94 | 6,792.56 | 6,015.85 | +15.5% | Exact / Exact |
| Q06 | 107.52 | 38.90 | 38.71 | -64.0% | 193.38 | 102.51 | 102.84 | -46.8% | Exact / Exact |
| Q07 | 81.86 | 40.37 | 36.50 | -55.4% | 189.54 | 104.56 | 91.04 | -52.0% | Exact / Exact |
| Q09 | 728.39 | 569.58 | 546.98 | -24.9% | 1,621.79 | 1,834.79 | 1,725.68 | +6.4% | Exact / Exact |
| Q10 | 1,137.63 | 1,547.66 | 1,313.28 | +15.4% | 3,849.19 | 5,220.59 | 4,572.28 | +18.8% | Exact / Exact |
| Q11 | 1,694.28 | 2,211.68 | 1,835.04 | +8.3% | 5,300.34 | 6,730.09 | 6,111.71 | +15.3% | Exact / Exact |

### R3-B · Complete-input batch control

Baseline `main`. Candidate [`f3b9b0fc`](https://github.com/evenyag/greptimedb/commit/f3b9b0fcefae266e1b228ca85cf6586c469eb4ab).

| Query | Main p50 (ms) | Baseline p50 (ms) | Candidate p50 (ms) | Wall Δ vs main | Main CPU (ms) | Baseline CPU (ms) | Candidate CPU (ms) | CPU Δ vs main | Response vs baseline / main |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Q03 | 1,173.57 | 1,173.57 | 1,182.26 | +0.7% | 3,679.33 | 3,679.33 | 3,695.45 | +0.4% | Exact / Exact |
| Q04 | 705.44 | 705.44 | 702.32 | -0.4% | 2,036.55 | 2,036.55 | 2,025.32 | -0.6% | Exact / Exact |
| Q05 | 1,599.96 | 1,599.96 | 1,542.91 | -3.6% | 5,271.74 | 5,271.74 | 5,257.98 | -0.3% | Exact / Exact |
| Q06 | 109.19 | 109.19 | 107.97 | -1.1% | 194.07 | 194.07 | 194.81 | +0.4% | Exact / Exact |
| Q07 | 83.77 | 83.77 | 86.16 | +2.9% | 191.47 | 191.47 | 200.18 | +4.5% | Exact / Exact |
| Q09 | 726.07 | 726.07 | 761.28 | +4.8% | 1,624.00 | 1,624.00 | 1,711.89 | +5.4% | Exact / Exact |
| Q10 | 1,158.81 | 1,158.81 | 1,159.29 | +0.0% | 3,931.71 | 3,931.71 | 3,897.48 | -0.9% | Exact / Exact |
| Q11 | 1,707.93 | 1,707.93 | 1,692.89 | -0.9% | 5,388.36 | 5,388.36 | 5,392.44 | +0.1% | Exact / Exact |

### R3-C · Multi-input max split bypass

Baseline `pr`. Candidate [`5832f580`](https://github.com/evenyag/greptimedb/commit/5832f58050c0bd44704fc60e63475fa7bdd0680b).

| Query | Main p50 (ms) | Baseline p50 (ms) | Candidate p50 (ms) | Wall Δ vs main | Main CPU (ms) | Baseline CPU (ms) | Candidate CPU (ms) | CPU Δ vs main | Response vs baseline / main |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Q03 | 1,167.75 | 1,180.84 | 1,166.31 | -0.1% | 3,661.04 | 3,778.96 | 3,779.60 | +3.2% | Exact / Exact |
| Q04 | 694.87 | 805.46 | 690.22 | -0.7% | 2,003.99 | 2,727.57 | 2,073.41 | +3.5% | Exact / Exact |
| Q05 | 1,549.93 | 2,142.17 | 2,072.35 | +33.7% | 5,206.94 | 6,828.07 | 6,757.47 | +29.8% | Exact / Exact |
| Q06 | 107.52 | 39.00 | 38.65 | -64.1% | 193.38 | 102.24 | 102.33 | -47.1% | Exact / Exact |
| Q07 | 81.86 | 40.17 | 40.55 | -50.5% | 189.54 | 104.68 | 105.24 | -44.5% | Exact / Exact |
| Q08 | 85.34 | 72.83 | 70.41 | -17.5% | 194.19 | 198.12 | 165.08 | -15.0% | Exact / Exact |
| Q09 | 728.39 | 569.87 | 643.57 | -11.6% | 1,621.79 | 1,820.33 | 1,644.69 | +1.4% | Exact / Exact |
| Q10 | 1,137.63 | 1,536.36 | 1,517.76 | +33.4% | 3,849.19 | 5,216.64 | 5,193.51 | +34.9% | Exact / Exact |
| Q11 | 1,694.28 | 2,217.32 | 2,042.65 | +20.6% | 5,300.34 | 6,873.44 | 7,007.16 | +32.2% | Exact / Exact |

### R3-D · Common-base range evaluator

Baseline `add10961`. Candidate [`646e9809`](https://github.com/evenyag/greptimedb/commit/646e98091f04e913d7f02f533fb4c3bd667c5417).

| Query | Main p50 (ms) | Baseline p50 (ms) | Candidate p50 (ms) | Wall Δ vs main | Main CPU (ms) | Baseline CPU (ms) | Candidate CPU (ms) | CPU Δ vs main | Response vs baseline / main |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Q03 | 1,167.75 | 1,187.80 | 1,162.98 | -0.4% | 3,661.04 | 3,792.68 | 3,714.35 | +1.5% | Exact / Exact |
| Q04 | 694.87 | 815.38 | 789.35 | +13.6% | 2,003.99 | 2,762.74 | 2,709.59 | +35.2% | Exact / Exact |
| Q05 | 1,549.93 | 1,793.95 | 1,557.90 | +0.5% | 5,206.94 | 5,957.74 | 5,248.38 | +0.8% | Exact / Exact |
| Q06 | 107.52 | 38.51 | 38.49 | -64.2% | 193.38 | 101.34 | 100.96 | -47.8% | Exact / Exact |
| Q07 | 81.86 | 35.94 | 34.84 | -57.4% | 189.54 | 90.33 | 85.01 | -55.2% | Exact / Exact |
| Q09 | 728.39 | 566.60 | 509.21 | -30.1% | 1,621.79 | 1,737.73 | 1,611.76 | -0.6% | Exact / Exact |
| Q10 | 1,137.63 | 1,485.07 | 1,134.15 | -0.3% | 3,849.19 | 4,649.78 | 3,916.44 | +1.7% | Exact / Exact |
| Q11 | 1,694.28 | 1,906.84 | 1,570.84 | -7.3% | 5,300.34 | 6,110.83 | 5,252.25 | -0.9% | Exact / Exact |

### R3-E · #10975 decoder add-back

Baseline `pr`. Candidate [`05c5c71d`](https://github.com/evenyag/greptimedb/commit/05c5c71db4501b2eba295ab88540fff285910232).

| Query | Main p50 (ms) | Baseline p50 (ms) | Candidate p50 (ms) | Wall Δ vs main | Main CPU (ms) | Baseline CPU (ms) | Candidate CPU (ms) | CPU Δ vs main | Response vs baseline / main |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Q03 | 1,167.75 | 1,181.95 | 1,126.06 | -3.6% | 3,661.04 | 3,760.53 | 3,588.89 | -2.0% | Exact / Exact |
| Q04 | 694.87 | 802.60 | 784.05 | +12.8% | 2,003.99 | 2,744.43 | 2,654.16 | +32.4% | Exact / Exact |
| Q05 | 1,549.93 | 2,031.42 | 2,058.21 | +32.8% | 5,206.94 | 6,756.49 | 6,349.78 | +21.9% | Exact / Exact |
| Q06 | 107.52 | 38.83 | 37.76 | -64.9% | 193.38 | 101.19 | 100.70 | -47.9% | Exact / Exact |
| Q07 | 81.86 | 40.77 | 39.76 | -51.4% | 189.54 | 106.18 | 101.48 | -46.5% | Exact / Exact |
| Q08 | 85.34 | 73.09 | 71.99 | -15.6% | 194.19 | 196.53 | 194.21 | +0.0% | Exact / Exact |
| Q09 | 728.39 | 586.40 | 566.58 | -22.2% | 1,621.79 | 1,835.75 | 1,772.36 | +9.3% | Exact / Exact |
| Q10 | 1,137.63 | 1,621.81 | 1,457.12 | +28.1% | 3,849.19 | 5,206.93 | 4,974.65 | +29.2% | Exact / Exact |
| Q11 | 1,694.28 | 2,087.92 | 1,993.94 | +17.7% | 5,300.34 | 6,954.43 | 6,628.67 | +25.1% | Exact / Exact |

### R3-F · #11012 rate-kernel add-back

Baseline `add10961`. Candidate [`eb199aff`](https://github.com/evenyag/greptimedb/commit/eb199aff84ff5bc05b20deec7de3a64c5288572f).

| Query | Main p50 (ms) | Baseline p50 (ms) | Candidate p50 (ms) | Wall Δ vs main | Main CPU (ms) | Baseline CPU (ms) | Candidate CPU (ms) | CPU Δ vs main | Response vs baseline / main |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Q03 | 1,164.93 | 1,173.08 | 1,187.07 | +1.9% | 3,682.38 | 3,792.28 | 3,777.93 | +2.6% | Exact / Exact |
| Q04 | 694.64 | 805.60 | 803.28 | +15.6% | 2,008.87 | 2,754.60 | 2,744.64 | +36.6% | Exact / Exact |
| Q05 | 1,594.97 | 1,854.48 | 1,593.59 | -0.1% | 5,203.84 | 6,010.31 | 5,623.01 | +8.1% | Exact / Exact |
| Q06 | 108.09 | 38.37 | 38.70 | -64.2% | 193.41 | 101.86 | 102.05 | -47.2% | Exact / Exact |
| Q07 | 82.74 | 36.72 | 35.29 | -57.4% | 189.19 | 89.85 | 87.08 | -54.0% | Exact / Exact |
| Q09 | 730.53 | 539.88 | 539.21 | -26.2% | 1,627.48 | 1,723.13 | 1,706.33 | +4.8% | Exact / Exact |
| Q10 | 1,158.69 | 1,318.63 | 1,267.19 | +9.4% | 3,867.48 | 4,627.46 | 4,202.42 | +8.7% | Exact / Exact |
| Q11 | 1,747.22 | 1,787.66 | 1,798.56 | +2.9% | 5,341.17 | 6,127.12 | 5,629.42 | +5.4% | Exact / Exact |

### R4 · Combined range and nested-max fix

Baseline `pr`. Candidate [`ab81272c`](https://github.com/evenyag/greptimedb/commit/ab81272c0f821092014d7db46991b838b8393ebb).

| Query | Main p50 (ms) | Baseline p50 (ms) | Candidate p50 (ms) | Wall Δ vs main | Main CPU (ms) | Baseline CPU (ms) | Candidate CPU (ms) | CPU Δ vs main | Response vs baseline / main |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Q01 | 13.72 | 11.37 | 11.31 | -17.5% | 14.89 | 11.97 | 12.00 | -19.4% | Exact / Exact |
| Q02 | 650.35 | 653.61 | 652.21 | +0.3% | 1,925.06 | 1,979.21 | 1,983.03 | +3.0% | Exact / Exact |
| Q03 | 1,164.93 | 1,178.37 | 1,174.40 | +0.8% | 3,682.38 | 3,777.48 | 3,757.07 | +2.0% | Exact / Exact |
| Q04 | 694.64 | 786.28 | 685.41 | -1.3% | 2,008.87 | 2,690.64 | 2,055.77 | +2.3% | Exact / Exact |
| Q05 | 1,594.97 | 2,029.30 | 1,554.86 | -2.5% | 5,203.84 | 6,856.82 | 5,132.73 | -1.4% | Exact / Exact |
| Q06 | 108.09 | 38.37 | 38.59 | -64.3% | 193.41 | 101.68 | 101.03 | -47.8% | Exact / Exact |
| Q07 | 82.74 | 40.31 | 36.06 | -56.4% | 189.19 | 104.94 | 87.79 | -53.6% | Exact / Exact |
| Q08 | 86.86 | 72.63 | 72.19 | -16.9% | 192.63 | 197.17 | 196.67 | +2.1% | Exact / Exact |
| Q09 | 730.53 | 570.38 | 520.29 | -28.8% | 1,627.48 | 1,818.12 | 1,613.32 | -0.9% | Exact / Exact |
| Q10 | 1,158.69 | 1,510.51 | 1,138.29 | -1.8% | 3,867.48 | 5,117.48 | 3,934.88 | +1.7% | Exact / Exact |
| Q11 | 1,747.22 | 2,082.08 | 1,630.01 | -6.7% | 5,341.17 | 6,964.09 | 5,201.16 | -2.6% | Exact / Exact |
| Q12 | 42.63 | 27.85 | 27.62 | -35.2% | 70.65 | 49.63 | 50.97 | -27.9% | Exact / Exact |

### R4b · Combined fix with the grouped float decoder

Baseline `fix`. Candidate [`84f15647`](https://github.com/evenyag/greptimedb/commit/84f156477ee40a97eed78c8c55a08d76f7e6bb49).

| Query | Main p50 (ms) | Baseline p50 (ms) | Candidate p50 (ms) | Wall Δ vs main | Main CPU (ms) | Baseline CPU (ms) | Candidate CPU (ms) | CPU Δ vs main | Response vs baseline / main |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Q01 | 14.54 | 11.35 | 10.91 | -25.0% | 14.96 | 11.88 | 12.02 | -19.7% | Exact / Exact |
| Q02 | 652.80 | 650.90 | 612.44 | -6.2% | 1,929.98 | 1,981.12 | 1,854.04 | -3.9% | Exact / Exact |
| Q03 | 1,169.44 | 1,166.74 | 1,109.15 | -5.2% | 3,663.09 | 3,750.77 | 3,529.85 | -3.6% | Exact / Exact |
| Q04 | 694.48 | 686.03 | 656.63 | -5.4% | 2,000.09 | 2,049.83 | 1,932.35 | -3.4% | Exact / Exact |
| Q05 | 1,523.71 | 1,491.84 | 1,385.40 | -9.1% | 5,267.66 | 5,177.80 | 4,912.36 | -6.7% | Exact / Exact |
| Q06 | 108.25 | 37.89 | 37.37 | -65.5% | 194.95 | 100.94 | 98.73 | -49.4% | Exact / Exact |
| Q07 | 83.18 | 34.31 | 35.38 | -57.5% | 188.93 | 84.69 | 84.25 | -55.4% | Exact / Exact |
| Q08 | 85.82 | 72.53 | 71.14 | -17.1% | 191.53 | 196.04 | 188.59 | -1.5% | Exact / Exact |
| Q09 | 734.78 | 523.66 | 499.87 | -32.0% | 1,631.92 | 1,627.55 | 1,550.06 | -5.0% | Exact / Exact |
| Q10 | 1,144.01 | 1,139.54 | 1,072.93 | -6.2% | 3,892.06 | 3,833.89 | 3,706.17 | -4.8% | Exact / Exact |
| Q11 | 1,752.49 | 1,553.89 | 1,548.82 | -11.6% | 5,389.29 | 5,194.45 | 4,887.76 | -9.3% | Exact / Exact |
| Q12 | 41.13 | 28.78 | 28.12 | -31.6% | 69.13 | 49.86 | 49.04 | -29.1% | Exact / Exact |

<!-- build-results:end -->
