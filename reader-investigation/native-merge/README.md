# Q05 native merge probe

The fixture contains the exact keys, Float64 bit patterns, timestamps, sequences and operations of the 3,184,640 rows for table 1036 in six retained dense SSTs. All lanes were predecoded and Arrow arrays were populated before timing. Each source contains one strictly ordered chunk per series. All six sources contain the same 5,120 keys, their time ranges are disjoint for each key, and every row is a Put.

The reference uses Mito's optimized generic flat merge, last-row deduplication, and construction of RawSeriesChunk from contiguous dictionary key runs. The prototype checks the keys, timestamps and delete flags, sorts the six source runs by timestamp, and yields RawSeriesChunk with shared value and timestamp buffers. The two paths matched on the ordered stream of exact keys, timestamps and Float64 bit patterns, and marked the same number of final series. ABBA warm median was **83.65 ms** for the reference and **26.21 ms** for the prototype, including construction of the raw chunks.

Dense input decode, object reads, series discovery, labels, residual SQL predicates and PromQL execution are outside the timing. The direct prototype assumes the documented source shape and aborts on input outside it. The separate synthetic probe demonstrates sequence-aware equality handling and fallback for interleaving and tombstones.

## Merge with missing series and fallback

A second prototype chooses each next key from the source heads. It reuses the existing flat merge and dedup for a series with an overlap, delete or non-increasing timestamps. The dense arm uses the retained fixture. The missing arm removes about one in eleven blocks per source. The mixed arm adds a sparse source with newer duplicate samples and tombstones to the missing arm. All arms match the reference row, series and value digests.

| Input | Production flat merge + raw conversion | Source-head merge + raw conversion | Series using fallback |
|---|---:|---:|---:|
| dense | 82.49 ms | 35.66 ms | 0 / 5,120 |
| missing | 75.71 ms | 32.47 ms | 0 / 5,120 |
| mixed | 81.72 ms | 48.54 ms | 688 / 5,120 |

## Read from real sample SSTs

The timer starts before opening the sample readers and includes reading, decoding, merge, deduplication and emitting raw series chunks from a single Tokio worker. Each run creates new application caches, with filesystem cache retained. The table filter selects the real Q05 metric. Both paths use the same sample-to-Arrow adapter. The real mixed fixture adds four IPC SSTs and retains the six dense SSTs.

Every mixed-layout series has overlapping input timestamps. All 5,120 series contain individually increasing Put runs. The disjoint-only policy therefore falls back on every mixed series. The prefix prototype takes contiguous runs up to the next competing timestamp and uses the greatest sequence at a tie. It falls back when ties at equal sequence have conflicting values, when a series has a delete, or when a group would produce too many fragments. All reported paths matched the same verified digest for 3,184,640 rows and 5,120 series.

| Input | Production flat path (ms) | Direct path (ms) |
|---|---:|---:|
| Dense SSTs, disjoint prototype | 398.54 | 343.64 |
| Mixed IPC and dense SSTs, disjoint prototype | 488.94 | 542.39 |
| Mixed IPC and dense SSTs, prefix prototype | 485.31 | 376.14 |
| Mixed with two recoded SSTs, prefix prototype | 461.74 | 348.43 |

A smaller change to slice long prefixes out of the existing flat merge instead of gathering them preserved output but did not improve latency. The mixed storage stream changed **481.0 → 486.3 ms**, and the synthetic heavy overlap case changed **544.8 → 552.8 ms**. The prototype patch is retained with the results. The dedicated source-head prefix path remains the candidate.

## Second real metric

The same source-head prefix merge was tested on all series for table 1126, the metric used by Q11. This scan does not apply Q11's label filter. It returned the same digest across **6,359,040 rows and 10,240 series**, with overlaps for every series and no fallbacks. On the original fixture it reduced the single-worker storage-to-raw median **975.82 → 753.93 ms**. On the fixture with two recoded SSTs it reduced the median **910.51 → 686.33 ms**.
