# Warm dense scan CPU on the buffered merge build

Profiles are 15-second HTTP query replays on the mixed-layout, fully indexed DB. Columns use one attribution per CPU sample. Fetch-inclusive reader stacks overlap these categories and should not be added to them.

| Query | Zstd | Dense sample codec excluding Zstd | Merge and dedup | PromQL range + aggregation |
|---|---:|---:|---:|---:|
| Q05 | 6.9% | 6.0% | 13.0% | 32.4% |
| Q10 | 9.1% | 7.1% | 14.3% | 34.8% |
| Q11 | 7.4% | 7.5% | 14.5% | 32.8% |

Zstd plus dense sample codec account for 12.9–16.2% of sampled CPU here. The inclusive varint cursor share is 4.1%, 4.8%, and 5.3%, respectively. Previous isolated decoder experiments did not show a direct L1 gain for one-shot Zstd, and the varint decoder experiments did not warrant a production change. The profiles still point to avoiding intermediate work at the scan/PromQL boundary for the larger queries. In particular, the VictoriaMetrics profiles show fused rate and incremental sum for Q10 and Q11, and the existing GreptimeDB TQL plans expose per-series rate output and partial-sum accumulation. These are CPU attribution results, with no direct conversion to HTTP response time.

Inputs: indexed-buffered-cpu-shares.md, ipc-byte-indexed-final/q{05,10,11}.svg, victoriametrics-cpu-profiles.md, and ipc-byte-indexed-final/q{10,11}-analyze.json.
