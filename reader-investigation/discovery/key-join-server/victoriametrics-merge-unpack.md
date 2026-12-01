# VictoriaMetrics query block unpack and merge

| Profile | Merge/dedup | Block decoding | Other unpack/read |
|---|---:|---:|---:|
| q03.pb.gz | 3.00% | 21.03% | 11.10% |
| q10.pb.gz | 3.79% | 14.23% | 14.64% |
| q11.pb.gz | 4.20% | 13.80% | 14.05% |

Samples are assigned once, in the displayed priority. The merge and dedup path is approximately 5.0, 7.6 and 11.1 CPU ms per warm request for Q03, Q10 and Q11 using separate cgroup totals. The read/decoding paths include code called by those wrapper stacks.

Source checkout v1.157.0 walks each series’s block references using pooled temporary blocks and sort buffers. It merges primitive time and value slices in sorted runs, and a single remaining block is appended directly. The query path reads encoded timestamps and values and decodes them per request. [Merge and unpack code](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/v1.157.0/app/vmselect/netstorage/netstorage.go#L460) · [Block read](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/v1.157.0/lib/storage/search.go#L74).
