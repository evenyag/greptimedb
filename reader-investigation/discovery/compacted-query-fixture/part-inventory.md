# Disk part inventory for the March benchmark window

| Fixture | Sample SSTs | Sample parts | Separate series index parts |
|---|---:|---:|---:|
| Narthex original | 6 | 6 | 3 |
| Narthex compacted | 1 | 2 | 3 |
| VictoriaMetrics | — | 13 | 5 |

VictoriaMetrics has 11 small parts with 13,705,961 rows and two big parts
with 238,894,039 rows. Every part's time bounds overlap the all-query window
including its five-minute lookback. The total is 252,600,000 rows.
A part's time overlap does not establish that every query reads it.
These are engine-native layouts. Part counts, sizes and per-series
fragmentation differ, so the latency table measures end-to-end engine
behavior on those layouts.
