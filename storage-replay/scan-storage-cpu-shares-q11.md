| Profile share | control Q11 | fast Q11 | decoded-cache Q11 |
|---|---:|---:|---:|
| Zstd decode | 9.7% | 10.3% | 0.3% |
| Dense sample codec | 9.8% | 10.6% | 4.4% |
| Sample page cache | 1.8% | 1.6% | 2.5% |
| Merge key dictionary gather | 0.4% | 0.2% | 0.6% |
| Merge primitive gather | 2.5% | 1.0% | 1.4% |
| Merge output batch assembly | 2.6% | 2.1% | 2.1% |
| Dedup adjacent key and timestamp check | 2.7% | 1.0% | 1.5% |
| Dedup delete filtering | 0.3% | 0.2% | 0.5% |
| Mito merge | 6.2% | 5.9% | 6.2% |
| Mito dedup | 3.6% | 2.9% | 4.1% |
| Raw series adaptation | 0.5% | 0.6% | 0.8% |
| Sample conversion | 3.9% | 4.1% | 4.2% |
| Native aggregation | 2.3% | 3.5% | 3.7% |
| PromQL range evaluation | 13.9% | 14.6% | 16.4% |
| IPC decode | 0.0% | 0.0% | 0.0% |
| Series index reads | 0.9% | 1.0% | 1.3% |
| Sparse key conversion | 4.1% | 3.8% | 5.5% |
| Query planning | 0.2% | 0.3% | 0.2% |
| Native frame pipeline | 9.6% | 9.7% | 12.9% |
| Scheduler and blocking I/O | 9.9% | 11.4% | 14.6% |
| Other Narthex scan | 15.0% | 15.2% | 16.8% |
| Other | 0.0% | 0.0% | 0.1% |
