# R113 grouped no-SIMD benchmark results

Snapshot from December 9, 2026. The benchmark uses the R113 12-query standard suite and the supplemental count suite. SSE2 sample transpose and AVX2 counter-reset indexing are reverted throughout.

Each result shows **warm latency change / total warm server CPU change**, followed by the number of paired replays in parentheses. Percentages are relative to the stated control. Positive values indicate slower queries or more CPU. `—` indicates a pending or unavailable result. All reported comparisons matched response digests.

Groups can overlap and use different controls. Their percentages cannot be added. Grouped replays cover all 96 in-scope history entries, including 18 runtime commits with isolated measurements at the time of this snapshot.

## Group removals against merged parity `d1e022f5d`

| Removed group | Standard | Counts |
| --- | ---: | ---: |
| Full parity history range | +100.91% / +114.62% (1) | +114.73% / +109.80% (1) |
| Changes after early sample varints | +95.08% / +97.14% (1) | +103.30% / +90.76% (1) |
| Changes after prepared rows | +93.25% / +104.68% (1) | +93.94% / +100.50% (1) |
| Discovery and follow-ups | +79.44% / +91.13% (1) | +85.21% / +86.73% (2) |
| Discovery range with known-key filtering kept | +65.57% / +84.39% (1) | +70.49% / +83.54% (1) |
| Sample preparation and follow-ups | +43.92% / +50.76% (1) | +41.42% / +50.12% (1) |
| Sorted series-ID pruning and follow-ups | +38.06% / +42.04% (1) | +23.27% / +41.74% (1) |
| Series frames and follow-ups | +37.76% / +40.95% (1) | +31.45% / +37.64% (2) |
| Late parity follow-ups | +36.47% / +39.56% (2) | — |
| Late follow-ups with the sample reader kept | +9.36% / +6.60% (2) | — |
| Native routing and range-grid batches | +8.08% / +5.35% (1) | +4.29% / +6.97% (1) |
| Grid spans and range-grid batches, with routing removed | +7.76% / +9.19% (1) | +13.63% / +10.39% (1) |
| Historical regional and nested count pushdowns | +7.49% / +9.18% (2) | +15.88% / +7.44% (2) |
| Dense sum and extrema | +6.52% / +8.15% (3) | — |
| Dense extrema changes, with dense sum kept | +3.98% / +4.48% (2) | — |
| Instant selection | +3.45% / +4.75% (3) | — |
| Distributed planning, sample decoding, and arithmetic | +3.38% / +1.50% (2) | −0.04% / +0.32% (2) |
| Five rate-window changes | +2.53% / +7.71% (3) | — |
| Dense instant windows, regular batches, and complete chunks | +1.79% / +3.10% (2) | — |
| Rate extrapolation and dispatch | +1.68% / +4.95% (2) | — |
| Planning context and dictionary schemas | +0.35% / +0.30% (2) | −1.22% / +0.28% (2) |

## Group comparisons with a narrower control

| Change tested | Control | Standard | Counts |
| --- | --- | ---: | ---: |
| Discovery-through-sequence range | Sample preparation and follow-ups removed | +25.94% / +26.30% (2) | +35.78% / +25.10% (2) |
| Full [#11021](https://github.com/GreptimeTeam/greptimedb/pull/11021) sample reader | Guarded parity | +23.27% / +26.27% (2) | +24.01% / +27.96% (2) |
| Late follow-ups | Sample reader removed | +7.38% / +5.11% (1) | — |
| Sample preparation changes | Series frames and follow-ups removed | +4.57% / +8.81% (2) | +7.66% / +8.15% (2) |
| [#11003](https://github.com/GreptimeTeam/greptimedb/pull/11003) sequence elision and deferral | Guarded parity | +3.64% / +7.98% (2) | −1.71% / +10.93% (2) |
| [#11023](https://github.com/GreptimeTeam/greptimedb/pull/11023) grouping, routing, and joins | Guarded parity | +3.60% / +4.15% (2) | +2.82% / +4.36% (2) |
| Remaining late changes | Native routing removed | +3.42% / +3.65% (1) | — |
| Full [#10959](https://github.com/GreptimeTeam/greptimedb/pull/10959) sample decoding | Earlier parity with prepared rows | +2.93% / +4.59% (2) | +1.77% / +4.70% (2) |
| Remaining late changes | Native routing and range-grid batches removed | +1.05% / +0.39% (3) | — |
| Remaining instant-selection changes | Dense windows, regular batches, and complete chunks removed | +0.16% / +0.55% (1) | — |
| Remaining rate-window changes | Extrapolation and dispatch removed | −0.03% / +1.70% (2) | — |
| [#11011](https://github.com/GreptimeTeam/greptimedb/pull/11011) dense extrema changes | Guarded parity | −0.35% / +0.64% (2) | +1.33% / +1.83% (2) |
| Early regional count pushdown and sample varints | Earlier parity through [#10967](https://github.com/GreptimeTeam/greptimedb/pull/10967) | −0.44% / +3.09% (2) | +0.78% / +2.49% (2) |
| Restore legacy evaluated-frame handoff | Guarded parity | −2.21% / −2.15% (2) | +0.14% / −0.13% (1) |

## Joint switches against the same binary with all options enabled

| Changes disabled together | Standard | Counts |
| --- | ---: | ---: |
| Guarded regional and nested count pushdowns | −0.06% / +0.01% (2) | +21.19% / +10.93% (2) |
| IPC metadata and dense key-frame caches | +8.10% / +4.81% (2) | +4.56% / +1.96% (2) |
| Grouped float decoding and dense vector matching | +1.41% / +1.69% (2) | +10.73% / +1.33% (2) |
| Prepared-label attachment and grid-run state export | +1.91% / +1.84% (2) | +2.99% / +1.65% (2) |
| Synchronous resident keys and grouped float decoding | −0.22% / +1.07% (2) | +0.92% / +1.36% (2) |
| All five rate-window changes | +0.93% / +6.54% (2) | — |
| Rate switches through alternating factors | +0.06% / +1.17% (1) | — |
| Rate switches through extrapolation reuse | +1.81% / +4.75% (1) | — |
| Rate switches through bounded reset search | +1.92% / +5.48% (1) | — |
| Instant switches through regular batches | +1.25% / +0.93% (1) | — |
| Instant switches through dense windows | +2.27% / +2.53% (1) | — |
| Instant switches through single-chunk input reuse | +4.04% / +3.80% (1) | — |
| All five instant-selection changes | +2.40% / +4.42% (1) | — |
