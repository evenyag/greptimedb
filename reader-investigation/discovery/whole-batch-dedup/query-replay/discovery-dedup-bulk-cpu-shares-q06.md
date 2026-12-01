| Profile share | merge-disjoint-indexed-value-codecs-prefix-raw-routed-candidate Q06 | merge-disjoint-indexed-discovery-dedup-combined Q06 |
|---|---:|---:|
| Zstd decode | 5.7% | 6.7% |
| Dense sample codec | 0.3% | 0.6% |
| Sample page cache | 3.0% | 2.8% |
| Merge key dictionary gather | 0.0% | 0.0% |
| Merge primitive gather | 0.0% | 0.0% |
| Merge output batch assembly | 0.0% | 0.0% |
| Dedup adjacent key and timestamp check | 0.0% | 0.0% |
| Dedup delete filtering | 0.0% | 0.0% |
| Direct raw chunk assembly | 0.4% | 0.2% |
| Direct raw cursor merge and dedup | 1.5% | 0.9% |
| Mito merge | 1.8% | 1.9% |
| Mito dedup | 0.0% | 0.0% |
| Raw series adaptation | 0.0% | 0.0% |
| Sample conversion | 0.1% | 0.0% |
| Native aggregation | 2.6% | 2.4% |
| PromQL range evaluation | 11.1% | 13.7% |
| IPC decode | 0.5% | 0.5% |
| Series index reads | 19.2% | 20.4% |
| Sparse key conversion | 1.5% | 0.6% |
| Query planning | 13.0% | 11.9% |
| Native frame pipeline | 2.7% | 3.1% |
| Scheduler and blocking I/O | 18.6% | 18.1% |
| Other Narthex scan | 16.6% | 14.7% |
| Other | 1.3% | 1.5% |
