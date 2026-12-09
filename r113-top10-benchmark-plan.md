# R113 top-ten benchmark plan

Try the ten highest-ranked items as one candidate. Prefer a smaller combination if it preserves warm latency and CPU and performs better on repeatable cold measurements. [Commit ranking](r113-commit-ranking.md)

## Prepare the candidates

Start at upstream `main` pinned to `838521385` so the first round shares the merged-parity control's upstream base. A Git dry run cleanly reverted #11030 (`f5104acb7`) at this pin. Five top-ten items are already on main as separate commits. Keep them where selected. Revert #10961 (`ed7b401be`, rank 13) for the reduced candidates, and check for equivalent changes that survive the bundle revert. Apply the selected missing changes as scoped patches. Merging the full parity branch at this step would restore the bundle's runtime changes.

Check the resulting diff against the allowlist. Keep the smallest required callers and correctness fixes, including #10977's identity fix and scan-pool accounting if #11003's sequence bounds stay active. Record every extra dependency as part of the candidate. If a selected item needs a bundled API, port the needed API or test the items together and record that scope.

## Build and replay

| Candidate | Items |
| --- | --- |
| Main-only control | Pinned main with #11030 and #10961 reverted. Leaves the five separately merged top-ten items in place. |
| Warm top ten | #11021, #10954, #10977, #10958, #10960, #10953, #11023, #10957, #11003, #10987. |
| Cold and warm shortlist | #11021, #10954, #10958, #10957, #11003. Their ranked reverts raised both latency measures. Confirm cold effects on the shared fixture. |
| Shortlist plus warm leaders | Add #10977 and #10960 to the shortlist to test their combined warm and CPU benefit. |

Prepare the patches and check compilation prerequisites before starting ECS. Then run up to four independent builds in parallel and reuse the retained **merged parity** binary (`d1e022f5d`) and **VictoriaMetrics** fixture on the benchmark host.

Replay the same 12 standalone K8s queries on every candidate, merged parity, and VictoriaMetrics. Verify response equivalence and record absolute cold and warm latency and warm server CPU, with deltas versus both references. Use reversed-order pairs and repeat the same-binary cold control. Use **+10% warm latency versus merged parity** as the working limit. Favor candidates that improve both latency measures beyond observed run-to-run variation, and show any CPU trade-off. Use the winning combination for the next round of removals.
