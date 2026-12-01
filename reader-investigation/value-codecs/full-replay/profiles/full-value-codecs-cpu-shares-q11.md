| Profile share | merge-disjoint-indexed-value-codecs-full-control Q11 | merge-disjoint-indexed-value-codecs-full-candidate Q11 |
|---|---:|---:|
| Zstd decode | 10.1% | 0.4% |
| Dense sample codec | 7.8% | 2.4% |
| Sample page cache | 1.1% | 1.0% |
| Merge key dictionary gather | 1.1% | 1.3% |
| Merge primitive gather | 1.9% | 2.1% |
| Merge output batch assembly | 0.4% | 0.6% |
| Dedup adjacent key and timestamp check | 1.3% | 1.5% |
| Dedup delete filtering | 0.2% | 0.3% |
| Mito merge | 9.0% | 9.2% |
| Mito dedup | 3.0% | 3.6% |
| Raw series adaptation | 0.4% | 0.3% |
| Sample conversion | 1.2% | 2.4% |
| Native aggregation | 3.7% | 4.6% |
| PromQL range evaluation | 17.5% | 21.4% |
| IPC decode | 0.0% | 0.0% |
| Series index reads | 1.3% | 1.7% |
| Sparse key conversion | 4.8% | 6.2% |
| Query planning | 0.1% | 0.2% |
| Native frame pipeline | 7.7% | 10.5% |
| Scheduler and blocking I/O | 14.3% | 16.3% |
| Other Narthex scan | 12.8% | 13.9% |
| Other | 0.0% | 0.1% |
