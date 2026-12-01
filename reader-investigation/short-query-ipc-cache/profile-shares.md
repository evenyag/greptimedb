| Profile share | merge-disjoint-indexed-value-codecs-prefix-raw-routed-candidate Q06 | merge-disjoint-indexed-value-codecs-prefix-raw-routed-candidate Q10 |
|---|---:|---:|
| Zstd decode | 5.7% | 0.2% |
| Dense sample codec | 0.3% | 2.3% |
| Sample page cache | 3.0% | 1.6% |
| Merge key dictionary gather | 0.0% | 0.0% |
| Merge primitive gather | 0.0% | 0.0% |
| Merge output batch assembly | 0.0% | 0.0% |
| Dedup adjacent key and timestamp check | 0.0% | 0.0% |
| Dedup delete filtering | 0.0% | 0.0% |
| Direct raw chunk assembly | 0.4% | 2.1% |
| Direct raw cursor merge and dedup | 1.5% | 9.4% |
| Mito merge | 1.8% | 5.4% |
| Mito dedup | 0.0% | 0.0% |
| Raw series adaptation | 0.0% | 0.0% |
| Sample conversion | 0.1% | 0.0% |
| Native aggregation | 2.6% | 8.8% |
| PromQL range evaluation | 11.1% | 32.6% |
| IPC decode | 0.5% | 0.0% |
| Series index reads | 19.2% | 1.7% |
| Sparse key conversion | 1.5% | 3.1% |
| Query planning | 13.0% | 0.5% |
| Native frame pipeline | 2.7% | 2.3% |
| Scheduler and blocking I/O | 18.6% | 11.9% |
| Other Narthex scan | 16.6% | 18.1% |
| Other | 1.3% | 0.0% |
