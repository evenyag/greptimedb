| Profile share | merge-disjoint-indexed-value-codecs-prefix-raw-routed-control Q05 | merge-disjoint-indexed-value-codecs-prefix-raw-routed-output-only Q05 | merge-disjoint-indexed-value-codecs-prefix-raw-routed-candidate Q05 |
|---|---:|---:|---:|
| Zstd decode | 0.1% | 0.4% | 0.2% |
| Dense sample codec | 2.1% | 2.8% | 2.5% |
| Sample page cache | 1.1% | 1.2% | 1.6% |
| Merge key dictionary gather | 1.6% | 0.0% | 0.0% |
| Merge primitive gather | 2.2% | 0.0% | 0.0% |
| Merge output batch assembly | 0.4% | 0.0% | 0.0% |
| Dedup adjacent key and timestamp check | 1.9% | 0.0% | 0.0% |
| Dedup delete filtering | 0.3% | 0.0% | 0.0% |
| Direct raw chunk assembly | 0.0% | 2.0% | 1.9% |
| Direct raw cursor merge and dedup | 0.0% | 7.9% | 8.9% |
| Mito merge | 9.7% | 9.2% | 5.3% |
| Mito dedup | 3.4% | 0.0% | 0.0% |
| Raw series adaptation | 0.0% | 0.0% | 0.0% |
| Sample conversion | 1.0% | 1.2% | 0.0% |
| Native aggregation | 5.4% | 6.7% | 8.2% |
| PromQL range evaluation | 21.2% | 28.9% | 31.4% |
| IPC decode | 0.0% | 0.0% | 0.0% |
| Series index reads | 1.0% | 1.7% | 1.9% |
| Sparse key conversion | 6.2% | 3.5% | 3.6% |
| Query planning | 0.3% | 0.4% | 0.5% |
| Native frame pipeline | 11.2% | 4.4% | 4.1% |
| Scheduler and blocking I/O | 16.2% | 11.5% | 12.5% |
| Other Narthex scan | 14.5% | 18.0% | 17.4% |
| Other | 0.0% | 0.1% | 0.1% |
