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

## Cold-latency follow-up

**Drop #11003 from the reduced shortlist and use T6b (`2bf7d6ff2`). Keep #11023 and #10953.** Against the full top ten, T6b measured +4.7% cold latency, +2.9% warm latency, and +4.8% warm CPU. This is the accepted cost of using eager sequence decoding and the earlier merge path. Reverting #11023 made Q09 18.6% slower cold and 41.3% slower warm. Also disabling #10953 raised warm CPU by 15.8% versus the full top ten.

Deltas are cold latency / warm latency / warm CPU. Each candidate ran twice against the full top ten (`83fa90cf7`), with opposite starting arms. All 144 paired cases matched GreptimeDB response digests and agreed with VictoriaMetrics within `1e-9`.

| Change from top ten | Revision | Cold / warm / CPU | Δ vs top ten | Δ vs VictoriaMetrics | Cold delta by replay |
| --- | --- | --- | --- | --- | --- |
| Remove #11023 | `0143876bd` | 70.64 ms / 34.01 ms / 21.59 s | +1.14% / +4.97% / +1.13% | +21.77% / +114.86% / +70.72% | +2.14% / +0.09% |
| Remove #11003 | `2bf7d6ff2` | 71.17 ms / 32.60 ms / 22.14 s | +4.68% / +2.89% / +4.78% | +22.69% / +105.98% / +75.05% | +3.55% / +6.01% |
| Remove #10953 + #11003 | `d7c01236d` | 70.16 ms / 33.88 ms / 24.36 s | +4.60% / +8.32% / +15.81% | +20.96% / +114.07% / +92.66% | +2.73% / +6.48% |

Pooling each same-binary control pair gave cold deltas of -2.61% and +1.77%. These measurements show no repeatable cold-latency improvement from any removal.

The two sequence variants disable sequence elision, deferral, and overlap preparation while retaining shared reader APIs. The combined variant also uses the earlier scalar Put eligibility and materializes its timestamps. Other blocks use Arrow. Both variants recorded zero omitted ranges and deferred decodes, while the #10987 key-frame cache hit counts matched their controls.

[Per-query results](r113-top10-followup-per-query.csv)

## T4c retest before PR

**Hold the PR for the T4c replacement.** The port used 21.0% more warm CPU than current main in the paired comparison. Cold latency rose 5.7% and warm latency rose 2.0%. The isolated #11003 removal had a small warm cost and gave opposite cold results in the two replays.

The retest keeps #11021, #10954, #10958, #10957, and #10953, along with T4c’s shared storage support and cache settings. The port applies that source selection to current main. All six paired replays matched response digests. Results agreed with the VictoriaMetrics reference within `1e-9`.

Each cell lists cold latency / warm latency / warm CPU.

| Candidate → control | Candidate cold / warm / CPU | Δ vs paired control | Δ vs VictoriaMetrics | Cold delta by replay |
| --- | --- | --- | --- | --- |
| `8ac41546b` → original T4c `2722318b5` | 77.97 ms / 38.27 ms / 25.98 s | -3.11% / +2.20% / +4.16% | +34.42% / +141.81% / +105.46% | -13.56% / +10.97% |
| `8ac41546b` → merged parity `d1e022f5d` | 74.16 ms / 39.69 ms / 26.39 s | +22.28% / +61.68% / +91.82% | +27.85% / +150.76% / +108.72% | +21.19% / +23.49% |
| Port `949781e49` → current main `e6f7d06ad` | 79.16 ms / 38.54 ms / 26.20 s | +5.72% / +1.96% / +21.02% | +36.46% / +143.51% / +107.21% | +1.89% / +9.60% |

Current main measured 74.87 ms / 37.80 ms / 21.65 s in the paired replays. The original T4c same-binary check measured −0.5% pooled cold.

[Per-query retest data](r113-t4c-retest-per-query.csv)

## Upstream PR regression

The PR revision `3cea0837f` ports T6b, the top ten without #11003, to the pinned upstream main `e6f7d06ad`. Two matched replays used opposite starting orders. All 48 paired cases matched response digests.

| Build | Cold / warm / CPU | Δ vs paired main | Δ vs VictoriaMetrics |
| --- | --- | --- | --- |
| Main `e6f7d06ad` | 71.15 ms / 37.60 ms / 21.49 s | — | — |
| PR `3cea0837f` | 67.71 ms / 31.78 ms / 21.94 s | -4.84% / -15.46% / +2.06% | +16.73% / +100.79% / +73.48% |

The same-binary main control measured -5.17% pooled cold, +0.46% warm, and +0.03% CPU. The measured cold change falls within the observed cold variation. Warm latency improved 15.4–15.5% across the two replays.

[Per-query PR regression data](r113-top-ten-pr-per-query.csv)
