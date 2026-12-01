| Profile share | merge-disjoint-indexed-value-codecs-prefix-raw-routed-control Q11 | merge-disjoint-indexed-value-codecs-prefix-raw-routed-output-only Q11 | merge-disjoint-indexed-value-codecs-prefix-raw-routed-candidate Q11 |
|---|---:|---:|---:|
| Zstd decode | 0.2% | 0.5% | 0.5% |
| Dense sample codec | 1.6% | 2.2% | 2.7% |
| Sample page cache | 0.9% | 1.6% | 1.6% |
| Merge key dictionary gather | 1.4% | 0.0% | 0.0% |
| Merge primitive gather | 2.9% | 0.0% | 0.0% |
| Merge output batch assembly | 0.6% | 0.0% | 0.0% |
| Dedup adjacent key and timestamp check | 1.6% | 0.0% | 0.0% |
| Dedup delete filtering | 0.3% | 0.0% | 0.0% |
| Direct raw chunk assembly | 0.0% | 2.0% | 2.2% |
| Direct raw cursor merge and dedup | 0.0% | 8.2% | 8.6% |
| Mito merge | 9.9% | 9.4% | 4.9% |
| Mito dedup | 3.9% | 0.0% | 0.0% |
| Raw series adaptation | 0.0% | 0.0% | 0.0% |
| Sample conversion | 1.1% | 0.7% | 0.0% |
| Native aggregation | 4.5% | 6.2% | 6.4% |
| PromQL range evaluation | 22.7% | 33.3% | 32.4% |
| IPC decode | 0.0% | 0.0% | 0.0% |
| Series index reads | 1.7% | 2.0% | 2.1% |
| Sparse key conversion | 5.7% | 3.6% | 4.6% |
| Query planning | 0.2% | 0.4% | 0.4% |
| Native frame pipeline | 9.5% | 1.7% | 1.4% |
| Scheduler and blocking I/O | 16.9% | 11.7% | 13.9% |
| Other Narthex scan | 14.3% | 16.3% | 18.2% |
| Other | 0.0% | 0.1% | 0.0% |
