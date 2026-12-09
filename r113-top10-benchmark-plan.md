# R113 top-ten benchmark tracker

Test the ten highest-ranked items first and look for a smaller combination that preserves warm latency and CPU while improving repeatable cold latency. [Commit ranking](r113-commit-ranking.md)

## Task order

| ID | Task | Depends on | Status |
| --- | --- | --- | --- |
| T1 | Pin upstream main at `838521385` and dry-run the #11030 revert (`f5104acb7`) | — | Done · clean revert |
| T2 | Prepare unbundled main. Revert #11030 and #10961 (`ed7b401be`, rank 13). Check for equivalent bundled changes that survive | T1 | Done · base `e41db9c51` |
| T3 | Verify merged parity (`d1e022f5d`) and the VictoriaMetrics fixture on the benchmark host. Record the cold same-binary control | — | Done · 24 matching cases |
| T4 | Prepare, build, and replay the four candidates below | T2 for preparation. T3 for replays | Done · eight verified replays |
| T5 | Compare all candidates with merged parity and VictoriaMetrics. Record which items to keep and drop | T4 replays | Done · [results](r113-top10-benchmark-results.md) |

## Candidates

Prepare all four from the same pinned upstream base. Five top-ten items were merged separately and stay where selected. Apply the missing changes as scoped patches. Check each diff against the selected items and record any extra dependencies, including #10977's identity fix and scan-pool accounting if #11003's sequence bounds stay active. Up to four builds can run in parallel once the source diffs are ready.

| ID | Candidate | Items | Source | Build | Replay |
| --- | --- | --- | --- | --- | --- |
| T4a | Unbundled main control | T2. Keeps all five separately merged top-ten items | Ready · `e41db9c51` | Done on `.54` | Done · both orders |
| T4b | Warm top ten | #11021, #10954, #10977, #10958, #10960, #10953, #11023, #10957, #11003, #10987 | Ready · `83fa90cf7` | Done on `.58` | Done · both orders |
| T4c | Cold and warm shortlist | #11021, #10954, #10958, #10957, #11003. Their ranked reverts raised both latency measures | Ready · `2722318b5` | Done on `.59` | Done · both orders |
| T4d | Shortlist plus warm leaders | T4c selection plus #10977 and #10960 | Ready · `d6775de1f` | Done on `.57` | Done · both orders |

The three selected builds share storage support from #10974, #10981, #10982, #10984, #10985, #10988, #10992, #10994, #11001, #11002, #11008, #11013, #11014, and #11020. These are provisional dependencies for the first build round. #10953 supplies the typed block and sequence APIs used by #11003 in both shortlist variants. T4c bypasses #10977's IPC metadata reuse and #10987's decoded key-frame cache. T4d bypasses #10987's cache. The supporting APIs stay available to #11021. The builds retain #11003's mixed-unit and memory-allocation guards. T4b also carries #11023's split-series planner caller and evaluated-frame accounting guard. The provisional T4b compile found the missing planner argument and the guarded rebuild includes the fix.

## Cold-latency follow-up

Use T4b `83fa90cf7` as the common control. Replay each candidate twice with opposite starting arms. Compare per-query cold latency, warm latency, and warm CPU against T4b and VictoriaMetrics.

| ID | Change from T4b | Revision | Build | Replay |
| --- | --- | --- | --- | --- |
| T6a | Remove the scoped #11023 changes. Keep #10987 enabled | `0143876bd` | Done on `.58` | Done · both orders |
| T6b | Disable #11003 sequence elision and deferral. Use eager sequence decoding and the earlier merge path | `2bf7d6ff2` | Done on `.57` | Done · both orders |
| T6c | T6b plus restore the pre-#10953 scalar Put eligibility. Read other blocks through Arrow | `d7c01236d` | Done on `.59` | Done · both orders |

T6b and T6c retain shared type and reader interfaces for the other storage optimizations. T6c also materializes timestamps on the scalar Put path, matching the prior scalar path.

**Earlier top-ten selection: T6b `2bf7d6ff2`.** This build kept the other nine ranked items with their shared storage support.

[Follow-up results](r113-top10-benchmark-results.md#cold-latency-follow-up)

## Retest before PR

Build the original cold-and-warm shortlist T4c with #11003 removed. Keep #11021, #10954, #10958, #10957, and #10953 with T4c’s shared storage support and cache settings. Compare with T4c and merged parity in both starting orders and report ratios versus VictoriaMetrics.

| Task | Work | Depends on | Status | Result |
| --- | --- | --- | --- | --- |
| T7a | Replay the original T4c binary against itself in both starting orders | — | Done | −0.5% pooled cold, +0.4% warm, +0.1% warm CPU |
| T7b | Build T4c minus #11003 at `8ac41546b` | — | Done | Verified binary |
| T7c | Build the same shortlist ported to main at `949781e49` | — | Done | Verified binary |
| T7d | Build current main at `e6f7d06ad` | — | Done | Verified binary |
| T7e | Replay T4c minus #11003 against the original T4c twice | T7b | Done | -3.11% / +2.20% / +4.16% |
| T7f | Replay T4c minus #11003 against merged parity twice | T7b | Done | +22.28% / +61.68% / +91.82% |
| T7g | Replay the port against current main twice | T7c, T7d | Done | +5.72% / +1.96% / +21.02% |
| T7h | Publish cold and warm latency, warm CPU, and per-query results, including the VictoriaMetrics comparison | T7e–T7g | Done | [Report and per-query data](r113-top10-benchmark-results.md#t4c-retest-before-pr) |

## Upstream PR preparation

The requested target is now the full top ten minus #11003 from T6b. Prepare one PR against main using the net diff so the selected additions and the unselected #11030 removals land together. Keep #11021, #10954, #10977, #10958, #10960, #10953, #11023, #10957, and #10987 with their shared dependencies. The source also drops #10961 to match the tested selection.

| Task | Work | Status |
| --- | --- | --- |
| T8a | Port the selected behavior to upstream main `e6f7d06ad` | Done · `perf/r113-selected-main` at `3cea0837f` |
| T8b | Check formatting, unused dependencies, lint, and eager-sequence tests | Done · format, dependency check, scoped Clippy, and eight targeted tests passed |
| T8c | Build the PR revision and replay it against unmodified main twice | Done · [paired results](r113-top10-benchmark-results.md#upstream-pr-regression) |
| T8d | Document retained changes, removals, and the paired regression results in one upstream PR | Done · [#11075](https://github.com/GreptimeTeam/greptimedb/pull/11075) |
| T8e | Land #11075 through the upstream merge queue | Auto-merge enabled · waiting for review and CI |

## Results

Use the same 12 standalone K8s queries. Verify response equivalence. Reverse the query order and arm order within each replay. Start the second replay with the opposite arm to balance first-sweep effects. Record absolute cold and warm latency and warm server CPU, plus deltas against each reference. Use **+10% warm latency versus merged parity** as the working limit. Give priority to gains in both latency measures that exceed observed run-to-run variation.

References from the retained fixture. Latencies are geometric means across the 12 queries. Warm CPU is summed per suite with ten warm requests per query.

| Reference | Cold latency | Warm latency | Warm CPU |
| --- | ---: | ---: | ---: |
| Merged parity | 66.28 ms | 23.90 ms | 13.73 s |
| VictoriaMetrics | 58.01 ms | 15.83 ms | 12.65 s |

Same-binary cold deltas were −11.07% and −9.59% with the original starting arm, and +3.33% and −2.19% with the flipped order. The two pairs that each cover both orders measured −4.49% and −6.20% cold, with warm deltas within 1% and warm CPU deltas within 0.3%. Treat cold differences in this range as inconclusive. VictoriaMetrics responses matched merged parity on all 24 cases at the established numeric tolerance of `1e-9`.

[Results and keep-or-drop decision](r113-top10-benchmark-results.md)
