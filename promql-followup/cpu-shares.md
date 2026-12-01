| Profile share | merge-disjoint-indexed-followup Q05 | merge-disjoint-indexed-followup Q09 | merge-disjoint-indexed-followup Q11 |
|---|---:|---:|---:|
| Zstd decode | 9.9% | 6.5% | 9.9% |
| Dense sample codec | 7.4% | 4.5% | 8.3% |
| Sample page cache | 2.3% | 2.4% | 2.0% |
| Merge key dictionary gather | 1.7% | 2.1% | 2.0% |
| Merge primitive gather | 2.4% | 2.1% | 2.9% |
| Merge output batch assembly | 0.4% | 0.5% | 0.6% |
| Dedup adjacent key and timestamp check | 2.2% | 2.7% | 3.0% |
| Dedup delete filtering | 0.3% | 0.1% | 0.3% |
| Mito merge | 5.2% | 4.9% | 6.1% |
| Mito dedup | 2.8% | 3.1% | 3.4% |
| Raw series adaptation | 0.0% | 0.0% | 0.0% |
| Sample conversion | 4.6% | 3.5% | 4.4% |
| Native aggregation | 3.2% | 1.8% | 3.0% |
| PromQL range evaluation | 13.5% | 5.2% | 14.4% |
| IPC decode | 0.0% | 0.1% | 0.0% |
| Other Narthex scan | 16.9% | 17.0% | 16.6% |
| Other | 27.2% | 43.3% | 23.2% |
