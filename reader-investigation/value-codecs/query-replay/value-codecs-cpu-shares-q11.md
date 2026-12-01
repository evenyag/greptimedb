| Profile share | merge-disjoint-indexed-value-codecs-control Q11 | merge-disjoint-indexed-value-codecs-candidate Q11 |
|---|---:|---:|
| Zstd decode | 10.7% | 8.8% |
| Dense sample codec | 8.2% | 6.3% |
| Sample page cache | 0.9% | 0.9% |
| Merge key dictionary gather | 1.2% | 1.3% |
| Merge primitive gather | 2.0% | 1.6% |
| Merge output batch assembly | 0.4% | 0.5% |
| Dedup adjacent key and timestamp check | 1.3% | 1.1% |
| Dedup delete filtering | 0.2% | 0.4% |
| Mito merge | 8.9% | 8.1% |
| Mito dedup | 3.1% | 3.5% |
| Raw series adaptation | 0.6% | 0.3% |
| Sample conversion | 1.4% | 1.6% |
| Native aggregation | 3.9% | 3.2% |
| PromQL range evaluation | 17.6% | 19.8% |
| IPC decode | 0.0% | 0.0% |
| Series index reads | 1.2% | 1.3% |
| Sparse key conversion | 4.5% | 5.8% |
| Query planning | 0.2% | 0.2% |
| Native frame pipeline | 8.7% | 8.6% |
| Scheduler and blocking I/O | 12.6% | 13.8% |
| Other Narthex scan | 12.1% | 12.9% |
| Other | 0.1% | 0.0% |
