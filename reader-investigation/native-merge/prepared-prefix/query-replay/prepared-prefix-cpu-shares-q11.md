| Profile share | merge-disjoint-indexed-value-codecs-prefix-control Q11 | merge-disjoint-indexed-value-codecs-prefix-candidate Q11 |
|---|---:|---:|
| Zstd decode | 0.3% | 0.3% |
| Dense sample codec | 3.6% | 2.5% |
| Sample page cache | 1.4% | 1.1% |
| Merge key dictionary gather | 1.0% | 0.0% |
| Merge primitive gather | 1.5% | 0.0% |
| Merge output batch assembly | 0.7% | 0.0% |
| Dedup adjacent key and timestamp check | 1.6% | 0.0% |
| Dedup delete filtering | 0.7% | 0.0% |
| Mito merge | 9.5% | 0.0% |
| Mito dedup | 3.6% | 0.0% |
| Raw series adaptation | 0.4% | 0.6% |
| Sample conversion | 1.9% | 1.8% |
| Native aggregation | 4.2% | 3.6% |
| PromQL range evaluation | 21.4% | 15.5% |
| IPC decode | 0.0% | 0.0% |
| Series index reads | 1.6% | 1.1% |
| Sparse key conversion | 6.9% | 11.7% |
| Query planning | 0.2% | 0.3% |
| Native frame pipeline | 9.0% | 16.8% |
| Scheduler and blocking I/O | 16.1% | 32.3% |
| Other Narthex scan | 14.3% | 12.5% |
| Other | 0.2% | 0.0% |
