# Dense SST bytes by component

Both arms contain 252.6 million rows and 2,439,660 dense blocks. The totals reconcile to the actual sizes of the samples files. Part manifests and the four IPC SSTs are outside this table.

| Component | Original codec | Adaptive codec | Share after rewrite |
|---|---:|---:|---:|
| Primary key area | 1,168.56 MiB | 1,168.56 MiB | 44.4% |
| Sequence numbers | 733.92 MiB | 733.92 MiB | 27.9% |
| Values | 758.92 MiB | 605.00 MiB | 23.0% |
| Metadata pages | 83.96 MiB | 83.33 MiB | 3.2% |
| Timestamps | 37.23 MiB | 37.23 MiB | 1.4% |
| Operation types | 2.33 MiB | 2.33 MiB | 0.1% |
| Header, directory and footer | 0.06 MiB | 0.06 MiB | 0.0% |
| Total | 2,784.97 MiB | 2,630.43 MiB | 100.0% |
