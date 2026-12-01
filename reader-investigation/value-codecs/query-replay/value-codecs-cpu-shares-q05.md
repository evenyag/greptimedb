| Profile share | merge-disjoint-indexed-value-codecs-control Q05 | merge-disjoint-indexed-value-codecs-candidate Q05 |
|---|---:|---:|
| Zstd decode | 10.2% | 9.9% |
| Dense sample codec | 8.1% | 5.8% |
| Sample page cache | 0.6% | 0.9% |
| Merge key dictionary gather | 1.1% | 1.3% |
| Merge primitive gather | 1.8% | 1.9% |
| Merge output batch assembly | 0.6% | 0.5% |
| Dedup adjacent key and timestamp check | 1.4% | 1.4% |
| Dedup delete filtering | 0.3% | 0.3% |
| Mito merge | 8.2% | 9.1% |
| Mito dedup | 3.3% | 3.4% |
| Raw series adaptation | 0.4% | 0.6% |
| Sample conversion | 1.5% | 1.0% |
| Native aggregation | 3.7% | 3.9% |
| PromQL range evaluation | 17.6% | 16.0% |
| IPC decode | 0.0% | 0.0% |
| Series index reads | 1.0% | 1.0% |
| Sparse key conversion | 5.1% | 5.2% |
| Query planning | 0.3% | 0.4% |
| Native frame pipeline | 9.2% | 10.3% |
| Scheduler and blocking I/O | 12.8% | 13.3% |
| Other Narthex scan | 12.9% | 13.8% |
| Other | 0.0% | 0.0% |
