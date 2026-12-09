# R113 top-ten benchmark tracker

Test the ten highest-ranked items first and look for a smaller combination that preserves warm latency and CPU while improving repeatable cold latency. [Commit ranking](r113-commit-ranking.md)

## Task order

| ID | Task | Depends on | Status |
| --- | --- | --- | --- |
| T1 | Pin upstream main at `838521385` and dry-run the #11030 revert (`f5104acb7`) | — | Done · clean revert |
| T2 | Prepare unbundled main. Revert #11030 and #10961 (`ed7b401be`, rank 13). Check for equivalent bundled changes that survive | T1 | Done · base `e41db9c51` |
| T3 | Verify merged parity (`d1e022f5d`) and the VictoriaMetrics fixture on the benchmark host. Record the cold same-binary control | — | Done · 24 matching cases |
| T4 | Prepare, build, and replay the four candidates below | T2 for preparation. T3 for replays | In progress |
| T5 | Compare all candidates with merged parity and VictoriaMetrics. Record which items to keep and drop | T4 replays | Pending |

## Candidates

Prepare all four from the same pinned upstream base. Five top-ten items were merged separately and stay where selected. Apply the missing changes as scoped patches. Check each diff against the selected items and record any extra dependencies, including #10977's identity fix and scan-pool accounting if #11003's sequence bounds stay active. Up to four builds can run in parallel once the source diffs are ready.

| ID | Candidate | Items | Source | Build | Replay |
| --- | --- | --- | --- | --- | --- |
| T4a | Unbundled main control | T2. Keeps all five separately merged top-ten items | Ready · `e41db9c51` | Done on `.54` | Done · both orders |
| T4b | Warm top ten | #11021, #10954, #10977, #10958, #10960, #10953, #11023, #10957, #11003, #10987 | Ready · `83fa90cf7` | Compiling on `.58` | Queued |
| T4c | Cold and warm shortlist | #11021, #10954, #10958, #10957, #11003. Their ranked reverts raised both latency measures | Ready · `2722318b5` | Compiling on `.59` | Queued |
| T4d | Shortlist plus warm leaders | T4c selection plus #10977 and #10960 | Ready · `d6775de1f` | Compiling on `.57` | Queued |

The three selected builds share storage support from #10974, #10981, #10982, #10984, #10985, #10988, #10992, #10994, #11001, #11002, #11008, #11013, #11014, and #11020. These are provisional dependencies for the first build round. #10953 supplies the typed block and sequence APIs used by #11003 in both shortlist variants. T4c bypasses #10977's IPC metadata reuse and #10987's decoded key-frame cache. T4d bypasses #10987's cache. The supporting APIs stay available to #11021. The builds retain #11003's mixed-unit and memory-allocation guards. T4b also carries #11023's split-series planner caller and evaluated-frame accounting guard. The provisional T4b compile found the missing planner argument and the guarded rebuild includes the fix.

## Results

Use the same 12 standalone K8s queries. Verify response equivalence. Reverse the query order and arm order within each replay. Start the second replay with the opposite arm to balance first-sweep effects. Record absolute cold and warm latency and warm server CPU, plus deltas against each reference. Use **+10% warm latency versus merged parity** as the working limit. Give priority to gains in both latency measures that exceed observed run-to-run variation.

References from the retained fixture. Latencies are geometric means across the 12 queries. Warm CPU is summed per suite with ten warm requests per query.

| Reference | Cold latency | Warm latency | Warm CPU |
| --- | ---: | ---: | ---: |
| Merged parity | 66.28 ms | 23.90 ms | 13.73 s |
| VictoriaMetrics | 58.01 ms | 15.83 ms | 12.65 s |

Same-binary cold deltas were −11.07% and −9.59% with the original starting arm, and +3.33% and −2.19% with the flipped order. The two pairs that each cover both orders measured −4.49% and −6.20% cold, with warm deltas within 1% and warm CPU deltas within 0.3%. Treat cold differences in this range as inconclusive. VictoriaMetrics responses matched merged parity on all 24 cases at the established numeric tolerance of `1e-9`.

| Candidate | Commit | Cold / warm / CPU | Δ vs merged parity | Δ vs VictoriaMetrics | Replay evidence |
| --- | --- | --- | --- | --- | --- |
| T4a | `e41db9c51` | 80.05 ms / 49.05 ms / 31.06 s | +27.82% / +102.53% / +125.80% | +38.01% / +209.92% / +145.65% | 48 matched cases |
| T4b | `83fa90cf7` | — | — | — | — |
| T4c | `2722318b5` | — | — | — | — |
| T4d | `d6775de1f` | — | — | — | — |
