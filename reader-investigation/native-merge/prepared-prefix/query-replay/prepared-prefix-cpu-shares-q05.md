| Profile share | merge-disjoint-indexed-value-codecs-prefix-control Q05 | merge-disjoint-indexed-value-codecs-prefix-candidate Q05 |
|---|---:|---:|
| Zstd decode | 0.1% | 0.1% |
| Dense sample codec | 2.3% | 2.3% |
| Sample page cache | 1.1% | 0.8% |
| Merge key dictionary gather | 1.4% | 0.0% |
| Merge primitive gather | 1.6% | 0.0% |
| Merge output batch assembly | 0.4% | 0.0% |
| Dedup adjacent key and timestamp check | 1.9% | 0.0% |
| Dedup delete filtering | 0.5% | 0.0% |
| Mito merge | 9.2% | 0.0% |
| Mito dedup | 3.5% | 0.0% |
| Raw series adaptation | 0.5% | 0.7% |
| Sample conversion | 1.8% | 1.0% |
| Native aggregation | 5.4% | 4.1% |
| PromQL range evaluation | 21.7% | 15.4% |
| IPC decode | 0.0% | 0.0% |
| Series index reads | 1.1% | 0.9% |
| Sparse key conversion | 6.2% | 11.1% |
| Query planning | 0.3% | 0.2% |
| Native frame pipeline | 10.1% | 18.3% |
| Scheduler and blocking I/O | 16.0% | 32.0% |
| Other Narthex scan | 14.9% | 13.2% |
| Other | 0.1% | 0.0% |
