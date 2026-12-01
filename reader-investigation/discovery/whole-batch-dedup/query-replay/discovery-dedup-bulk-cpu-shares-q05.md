| Profile share | merge-disjoint-indexed-discovery-dedup-reference Q05 | merge-disjoint-indexed-discovery-dedup-bulk Q05 | merge-disjoint-indexed-discovery-dedup-combined Q05 |
|---|---:|---:|---:|
| Zstd decode | 0.2% | 0.3% | 0.2% |
| Dense sample codec | 2.1% | 3.0% | 3.0% |
| Sample page cache | 1.3% | 1.7% | 1.3% |
| Merge key dictionary gather | 0.0% | 0.0% | 0.0% |
| Merge primitive gather | 0.0% | 0.0% | 0.0% |
| Merge output batch assembly | 0.0% | 0.0% | 0.0% |
| Dedup adjacent key and timestamp check | 0.0% | 0.0% | 0.0% |
| Dedup delete filtering | 0.0% | 0.0% | 0.0% |
| Direct raw chunk assembly | 2.6% | 0.7% | 0.8% |
| Direct raw cursor merge and dedup | 8.8% | 6.7% | 6.3% |
| Mito merge | 5.1% | 4.7% | 4.6% |
| Mito dedup | 0.0% | 0.0% | 0.0% |
| Raw series adaptation | 0.0% | 0.0% | 0.0% |
| Sample conversion | 0.0% | 0.0% | 0.0% |
| Native aggregation | 6.7% | 7.6% | 8.3% |
| PromQL range evaluation | 30.9% | 31.1% | 34.4% |
| IPC decode | 0.0% | 0.0% | 0.0% |
| Series index reads | 1.7% | 1.4% | 1.9% |
| Sparse key conversion | 4.1% | 3.8% | 3.7% |
| Query planning | 0.5% | 0.4% | 0.4% |
| Native frame pipeline | 4.0% | 5.0% | 5.1% |
| Scheduler and blocking I/O | 13.5% | 14.2% | 12.0% |
| Other Narthex scan | 18.5% | 19.2% | 18.0% |
| Other | 0.0% | 0.1% | 0.0% |
