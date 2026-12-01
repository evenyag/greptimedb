| Profile share | Q10 control | Q10 whole-batch passthrough |
|---|---:|---:|
| Zstd decode | 6.9% | 6.9% |
| Dense sample codec | 8.3% | 6.6% |
| Sample page cache | 1.4% | 1.1% |
| Mito merge and dedup | 27.7% | 7.5% |
| Sample conversion | 2.6% | 2.3% |
| Native aggregation | 10.4% | 8.6% |
| PromQL range evaluation | 18.7% | 19.5% |
| IPC decode | 0.0% | 0.0% |
| Series index reads | 0.7% | 0.4% |
| Sparse key conversion | 1.6% | 6.5% |
| Query planning | 0.2% | 0.2% |
| Native frame pipeline | 4.1% | 11.6% |
| Scheduler and blocking I/O | 4.8% | 17.6% |
| Other Narthex scan | 12.5% | 11.2% |
| Other | 0.0% | 0.0% |
