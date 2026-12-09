# R113 top-ten benchmark tracker

Test the ten highest-ranked items first and look for a smaller combination that preserves warm latency and CPU while improving repeatable cold latency. [Commit ranking](r113-commit-ranking.md)

## Task order

| ID | Task | Depends on | Status |
| --- | --- | --- | --- |
| T1 | Pin upstream main at `838521385` and dry-run the #11030 revert (`f5104acb7`) | — | Done · clean revert |
| T2 | Prepare unbundled main. Revert #11030 and #10961 (`ed7b401be`, rank 13). Check for equivalent bundled changes that survive | T1 | Base prepared at `e41db9c51` · candidate dependency checks underway |
| T3 | Verify merged parity (`d1e022f5d`) and the VictoriaMetrics fixture on the benchmark host. Record the cold same-binary control | — | Done · 24 matching cases |
| T4 | Prepare, build, and replay the four candidates below | T2 for preparation. T3 for replays | In progress |
| T5 | Compare all candidates with merged parity and VictoriaMetrics. Record which items to keep and drop | T4 replays | Pending |

## Candidates

Prepare all four from the same pinned upstream base. Five top-ten items were merged separately and stay where selected. Apply the missing changes as scoped patches. Check each diff against the selected items and record any extra dependencies, including #10977's identity fix and scan-pool accounting if #11003's sequence bounds stay active. Up to four builds can run in parallel once the source diffs are ready.

| ID | Candidate | Items | Source | Build | Replay |
| --- | --- | --- | --- | --- | --- |
| T4a | Unbundled main control | T2. Keeps all five separately merged top-ten items | Ready · `e41db9c51` | Compiling on `.54` | Queued |
| T4b | Warm top ten | #11021, #10954, #10977, #10958, #10960, #10953, #11023, #10957, #11003, #10987 | Porting storage dependencies | Pending | Pending |
| T4c | Cold and warm shortlist | #11021, #10954, #10958, #10957, #11003. Their ranked reverts raised both latency measures | Porting shared storage paths | Pending | Pending |
| T4d | Shortlist plus warm leaders | T4c selection plus #10977 and #10960 | #10977 port under compile check on `.57` | Pending | Pending |

## Results

Use the same 12 standalone K8s queries. Verify response equivalence and run reversed-order pairs. Record absolute cold and warm latency and warm server CPU, plus deltas against each reference. Use **+10% warm latency versus merged parity** as the working limit. Give priority to gains in both latency measures that exceed observed run-to-run variation.

References from the retained fixture. Latencies are geometric means across the 12 queries. Warm CPU is summed per suite with ten warm requests per query.

| Reference | Cold latency | Warm latency | Warm CPU |
| --- | ---: | ---: | ---: |
| Merged parity | 66.28 ms | 23.90 ms | 13.73 s |
| VictoriaMetrics | 58.01 ms | 15.83 ms | 12.65 s |

The fresh same-binary check varied by −11.07% on cold latency. VictoriaMetrics responses matched merged parity on all 24 cases at the established numeric tolerance of `1e-9`.

| Candidate | Commit | Cold / warm / CPU | Δ vs merged parity | Δ vs VictoriaMetrics | Replay evidence |
| --- | --- | --- | --- | --- | --- |
| T4a | — | — | — | — | — |
| T4b | — | — | — | — | — |
| T4c | — | — | — | — | — |
| T4d | — | — | — | — | — |
