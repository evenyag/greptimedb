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
