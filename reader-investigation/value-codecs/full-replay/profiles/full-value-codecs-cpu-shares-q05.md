| Profile share | merge-disjoint-indexed-value-codecs-full-control Q05 | merge-disjoint-indexed-value-codecs-full-candidate Q05 |
|---|---:|---:|
| Zstd decode | 10.9% | 0.1% |
| Dense sample codec | 7.7% | 2.2% |
| Sample page cache | 0.8% | 1.2% |
| Merge key dictionary gather | 1.1% | 1.3% |
| Merge primitive gather | 1.9% | 2.2% |
| Merge output batch assembly | 0.5% | 0.5% |
| Dedup adjacent key and timestamp check | 1.3% | 1.6% |
| Dedup delete filtering | 0.2% | 0.3% |
| Mito merge | 8.6% | 9.8% |
| Mito dedup | 3.6% | 3.9% |
| Raw series adaptation | 0.5% | 0.4% |
| Sample conversion | 1.2% | 1.9% |
| Native aggregation | 4.2% | 4.6% |
| PromQL range evaluation | 16.3% | 20.6% |
| IPC decode | 0.0% | 0.0% |
| Series index reads | 0.9% | 1.3% |
| Sparse key conversion | 4.3% | 5.9% |
| Query planning | 0.3% | 0.4% |
| Native frame pipeline | 9.8% | 11.5% |
| Scheduler and blocking I/O | 12.1% | 15.8% |
| Other Narthex scan | 13.9% | 14.6% |
| Other | 0.0% | 0.1% |
