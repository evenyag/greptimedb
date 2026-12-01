| Profile share | control Q05 | fast Q05 | decoded-cache Q05 |
|---|---:|---:|---:|
| Zstd decode | 9.7% | 9.6% | 0.1% |
| Dense sample codec | 8.6% | 8.3% | 4.5% |
| Sample page cache | 2.3% | 2.3% | 3.3% |
| Merge key dictionary gather | 0.4% | 0.4% | 0.4% |
| Merge primitive gather | 2.7% | 0.7% | 1.3% |
| Merge output batch assembly | 2.3% | 1.6% | 1.8% |
| Dedup adjacent key and timestamp check | 2.9% | 0.9% | 1.2% |
| Dedup delete filtering | 0.3% | 0.4% | 0.5% |
| Mito merge | 5.1% | 4.9% | 6.0% |
| Mito dedup | 2.7% | 2.8% | 3.5% |
| Raw series adaptation | 0.5% | 0.4% | 0.5% |
| Sample conversion | 3.7% | 3.3% | 3.7% |
| Native aggregation | 3.0% | 3.4% | 3.1% |
| PromQL range evaluation | 13.0% | 13.8% | 17.2% |
| IPC decode | 0.0% | 0.0% | 0.0% |
| Series index reads | 0.8% | 0.7% | 0.8% |
| Sparse key conversion | 3.5% | 4.3% | 5.1% |
| Query planning | 0.1% | 0.1% | 0.2% |
| Native frame pipeline | 13.7% | 15.1% | 17.2% |
| Scheduler and blocking I/O | 9.9% | 10.4% | 13.6% |
| Other Narthex scan | 14.9% | 16.7% | 15.9% |
| Other | 0.0% | 0.0% | 0.0% |
