merge-disjoint-indexed-storage-control cold request latencies (ms): 515.93
merge-disjoint-indexed-storage-fast cold request latencies (ms): 465.50
| Metric per request | merge-disjoint-indexed-storage-control | merge-disjoint-indexed-storage-fast |
|---|---:|---:|
| columnar_prepare_wall (ms) | 37.27 | 35.09 |
| columnar_prepare_discovery_wall (ms) | 17.67 | 17.91 |
| columnar_prepare_candidates (ms) | 18.64 | 16.23 |
| columnar_prepare_coverage (ms) | 0.21 | 0.19 |
| columnar_prepare_open_series (ms) | 0.13 | 0.12 |
| columnar_prepare_open_samples (ms) | 0.08 | 0.07 |
| columnar_metadata_wall (ms) | 2.30 | 2.25 |
| columnar_payload_fetch_wall (ms) | 59.19 | 55.48 |
| columnar_payload_cache_reserve (ms) | 5.48 | 5.40 |
| columnar_payload_cache_read (ms) | 35.79 | 33.01 |
| columnar_payload_cache_copy (ms) | 13.95 | 13.04 |
| ipc_group_range_wall (ms) | 0.65 | 4.36 |
| columnar_decode (ms) | 370.25 | 368.66 |
| columnar_sample_adapt (ms) | 76.82 | 78.49 |
| flat_merge (ms) | 926.11 | 825.13 |
| flat_merge_fetch (ms) | 723.44 | 699.16 |
| flat_merge_init (ms) | 7.49 | 10.96 |
| flat_dedup (ms) | 154.60 | 62.07 |
| prepare_unique_series (count) | 5,120.00 | 5,120.00 |
| blocks (count) | 30,720.00 | 30,720.00 |
| decoded_rows (count) | 3,179,520.00 | 3,179,520.00 |
| sample_payload_rows (count) | 3,179,520.00 | 3,179,520.00 |
| ipc_group_read (count) | 4.00 | 4.00 |
| ipc_flat_batches (count) | 12.00 | 12.00 |
| payload_reads (count) | 4.00 | 4.00 |
| flat_merge_buffered_run_rows (count) | 2,548,892.00 | 2,548,892.00 |
| flat_merge_fetch_by_batch_calls (count) | 5,180.00 | 5,180.00 |
| flat_merge_fetch_by_row_calls (count) | 56,200.00 | 56,200.00 |
| fetched (bytes) | 293,664.00 | 293,664.00 |
| ipc_group_read (bytes) | 406,417.00 | 406,417.00 |
| ipc_storage_fetched (bytes) | 406,417.00 | 406,417.00 |
