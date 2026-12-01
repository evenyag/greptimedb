| Profile share | merge-disjoint-indexed-discovery-dedup-reference Q11 | merge-disjoint-indexed-discovery-dedup-bulk Q11 | merge-disjoint-indexed-discovery-dedup-combined Q11 |
|---|---:|---:|---:|
| Zstd decode | 0.6% | 0.7% | 0.6% |
| Dense sample codec | 2.7% | 2.7% | 3.1% |
| Sample page cache | 1.6% | 1.8% | 1.3% |
| Merge key dictionary gather | 0.0% | 0.0% | 0.0% |
| Merge primitive gather | 0.0% | 0.0% | 0.0% |
| Merge output batch assembly | 0.0% | 0.0% | 0.0% |
| Dedup adjacent key and timestamp check | 0.0% | 0.0% | 0.0% |
| Dedup delete filtering | 0.0% | 0.0% | 0.0% |
| Direct raw chunk assembly | 2.1% | 0.9% | 0.5% |
| Direct raw cursor merge and dedup | 8.2% | 6.1% | 7.0% |
| Mito merge | 4.9% | 5.0% | 5.1% |
| Mito dedup | 0.0% | 0.0% | 0.0% |
| Raw series adaptation | 0.0% | 0.0% | 0.0% |
| Sample conversion | 0.0% | 0.0% | 0.0% |
| Native aggregation | 6.7% | 5.9% | 7.1% |
| PromQL range evaluation | 33.2% | 36.2% | 34.5% |
| IPC decode | 0.1% | 0.1% | 0.0% |
| Series index reads | 2.4% | 2.6% | 2.5% |
| Sparse key conversion | 4.2% | 4.3% | 2.9% |
| Query planning | 0.5% | 0.4% | 0.4% |
| Native frame pipeline | 1.8% | 1.9% | 1.5% |
| Scheduler and blocking I/O | 13.5% | 12.9% | 13.6% |
| Other Narthex scan | 17.5% | 18.5% | 19.7% |
| Other | 0.2% | 0.1% | 0.1% |
