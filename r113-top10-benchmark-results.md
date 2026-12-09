# R113 top-ten benchmark results

**Keep merged parity.** The top-ten build was the fastest reduced candidate. It was **31.7% slower warm** and used **54.1% more warm CPU** than merged parity, missing the 10% warm-latency limit in both replays. Keep the omitted changes as a group until a smaller build meets that limit.

## Measurements

Each cell lists cold latency / warm latency / warm CPU. Positive deltas mean slower queries or higher CPU. GreptimeDB deltas use the matched parity arm from each replay. The displayed parity and VictoriaMetrics reference values come from their own reference replays.

| Build | Revision | Cold / warm / CPU | Δ vs merged parity | Δ vs VictoriaMetrics |
| --- | --- | --- | --- | --- |
| Merged parity | `d1e022f5d` | 66.28 ms / 23.90 ms / 13.73 s | — | +14.27% / +51.00% / +8.56% |
| VictoriaMetrics | — | 58.01 ms / 15.83 ms / 12.65 s | — | — |
| T4a · Unbundled main | `e41db9c51` | 80.05 ms / 49.05 ms / 31.06 s | +27.82% / +102.53% / +125.80% | +38.01% / +209.92% / +145.65% |
| T4b · Top ten | `83fa90cf7` | 72.31 ms / 32.51 ms / 21.27 s | +15.00% / +31.74% / +54.10% | +24.66% / +105.38% / +68.17% |
| T4c · Cold and warm shortlist | `2722318b5` | 79.37 ms / 39.08 ms / 25.38 s | +17.01% / +59.21% / +84.18% | +36.82% / +146.91% / +100.73% |
| T4d · Shortlist plus #10977 and #10960 | `d6775de1f` | 75.33 ms / 34.88 ms / 21.72 s | +17.78% / +42.35% / +57.89% | +29.86% / +120.37% / +71.72% |

The [per-query CSV](r113-top10-per-query.csv) includes cold and warm latency, warm CPU for ten requests, and deltas against both references for all four candidates.

## Keep and drop

- **Keep #10977 and #10960 in the reduced-build shortlist.** Adding them together cut warm latency by 10.7% and warm CPU by 14.5% versus the smaller shortlist. Adding #11023 and enabling #10987’s decoded key-frame cache cut another 6.8% of warm latency and 2.1% of CPU. These are combination comparisons using the measured candidate totals.
- **Keep #11030 and #10961 on main for now.** Removing both before adding anything back more than doubled warm latency and CPU. The top-ten build reduced warm latency by 33.7% and CPU by 31.5% versus that unbundled control. The remaining gap covers the combined omissions and their integration changes.
- If reducing parity further, test the omitted native PromQL group first, especially dense aggregates and range-grid evaluation. Q03, Q10, and Q05 were the largest warm regressions in the top-ten build (+70.4%, +51.5%, and +51.2%). Treat this as a starting point for the next comparison.

## Replay checks

Two paired replays per candidate covered both starting-arm orders and all 12 standalone K8s queries. All 192 paired cases matched GreptimeDB response digests and VictoriaMetrics responses agreed at numeric tolerance `1e-9`. Cold latency measures the first request after process start. Warm latency uses ten measured requests per query and CPU sums their cgroup time across the suite.

Top-ten warm latency was +31.3% to +32.2% across the two replays. Its cold delta varied from +6.4% to +24.4%. The balanced same-binary controls still differed by 4.5–6.2% cold. The cold data did not establish a win for any shortlist.

The candidates start from upstream main at `838521385`, with #11030 and #10961 reverted. All three reduced builds include shared storage dependencies and correctness guards. The [task tracker](r113-top10-benchmark-plan.md#candidates) lists the retained scope and exact build revisions.
