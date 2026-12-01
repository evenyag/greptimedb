merge-disjoint-indexed-value-codecs-prefix-borrow-cache-control-profile cold request latencies (ms): 348.57
merge-disjoint-indexed-value-codecs-prefix-borrow-cache-candidate-profile cold request latencies (ms): 343.92
| Metric per request | merge-disjoint-indexed-value-codecs-prefix-borrow-cache-control-profile | merge-disjoint-indexed-value-codecs-prefix-borrow-cache-candidate-profile |
|---|---:|---:|
| columnar_prepare_wall (ms) | 34.94 | 34.29 |
| columnar_prepare_discovery_wall (ms) | 17.12 | 16.81 |
| columnar_prepare_candidates (ms) | 16.80 | 16.54 |
| columnar_prepare_coverage (ms) | 0.20 | 0.20 |
| columnar_prepare_open_series (ms) | 0.12 | 0.12 |
| columnar_prepare_open_samples (ms) | 0.07 | 0.08 |
| columnar_metadata_wall (ms) | 2.20 | 2.14 |
| columnar_payload_fetch_wall (ms) | 31.05 | 21.31 |
| columnar_payload_cache_reserve (ms) | 2.61 | 2.54 |
| columnar_payload_cache_read (ms) | 13.10 | 12.21 |
| columnar_payload_cache_copy (ms) | 13.86 | 5.97 |
| ipc_group_range_wall (ms) | 1.21 | 0.67 |
| columnar_decode (ms) | 96.34 | 94.67 |
| dense_timestamp_numbers (ms) | 8.52 | 8.82 |
| dense_sequence_numbers (ms) | 13.18 | 13.42 |
| dense_operations (ms) | 8.01 | 4.97 |
| dense_float_numbers (ms) | 9.83 | 10.25 |
| dense_arrow_batch (ms) | 5.92 | 5.78 |
| columnar_sample_adapt (ms) | 60.95 | 63.00 |
| sample_adapt_to_flat (ms) | 34.47 | 35.82 |
| sample_adapt_visibility (ms) | 20.69 | 21.41 |
| flat_merge (ms) | 476.14 | 469.73 |
| flat_merge_fetch (ms) | 359.24 | 353.14 |
| flat_merge_init (ms) | 7.69 | 7.17 |
| flat_dedup (ms) | 59.96 | 60.76 |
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
