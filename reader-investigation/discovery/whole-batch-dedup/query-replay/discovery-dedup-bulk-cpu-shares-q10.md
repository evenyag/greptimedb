| Profile share | merge-disjoint-indexed-value-codecs-prefix-raw-routed-candidate Q10 | merge-disjoint-indexed-discovery-dedup-combined Q10 |
|---|---:|---:|
| Zstd decode | 0.2% | 0.3% |
| Dense sample codec | 2.3% | 2.6% |
| Sample page cache | 1.6% | 1.6% |
| Merge key dictionary gather | 0.0% | 0.0% |
| Merge primitive gather | 0.0% | 0.0% |
| Merge output batch assembly | 0.0% | 0.0% |
| Dedup adjacent key and timestamp check | 0.0% | 0.0% |
| Dedup delete filtering | 0.0% | 0.0% |
| Direct raw chunk assembly | 2.1% | 0.9% |
| Direct raw cursor merge and dedup | 9.4% | 6.8% |
| Mito merge | 5.4% | 4.9% |
| Mito dedup | 0.0% | 0.0% |
| Raw series adaptation | 0.0% | 0.0% |
| Sample conversion | 0.0% | 0.0% |
| Native aggregation | 8.8% | 8.7% |
| PromQL range evaluation | 32.6% | 34.7% |
| IPC decode | 0.0% | 0.0% |
| Series index reads | 1.7% | 1.8% |
| Sparse key conversion | 3.1% | 2.3% |
| Query planning | 0.5% | 0.5% |
| Native frame pipeline | 2.3% | 2.2% |
| Scheduler and blocking I/O | 11.9% | 13.4% |
| Other Narthex scan | 18.1% | 19.2% |
| Other | 0.0% | 0.0% |
