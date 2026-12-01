merge-disjoint-indexed-value-codecs-prefix-borrow-cache-control-profile cold request latencies (ms): 354.36
merge-disjoint-indexed-value-codecs-prefix-borrow-cache-candidate-profile cold request latencies (ms): 358.06
| Metric per request | merge-disjoint-indexed-value-codecs-prefix-borrow-cache-control-profile | merge-disjoint-indexed-value-codecs-prefix-borrow-cache-candidate-profile |
|---|---:|---:|
| columnar_prepare_wall (ms) | 29.81 | 30.79 |
| columnar_prepare_discovery_wall (ms) | 12.87 | 14.08 |
| columnar_prepare_candidates (ms) | 16.04 | 15.73 |
| columnar_prepare_coverage (ms) | 0.18 | 0.26 |
| columnar_prepare_open_series (ms) | 0.11 | 0.14 |
| columnar_prepare_open_samples (ms) | 0.07 | 0.09 |
| columnar_metadata_wall (ms) | 1.44 | 1.54 |
| columnar_payload_fetch_wall (ms) | 22.94 | 18.14 |
| columnar_payload_cache_reserve (ms) | 2.23 | 2.27 |
| columnar_payload_cache_read (ms) | 10.47 | 10.47 |
| columnar_payload_cache_copy (ms) | 9.14 | 4.98 |
| ipc_group_range_wall (ms) | 2.13 | 1.37 |
| columnar_decode (ms) | 96.32 | 94.37 |
| dense_timestamp_numbers (ms) | 8.29 | 8.45 |
| dense_sequence_numbers (ms) | 13.37 | 13.64 |
| dense_operations (ms) | 5.81 | 4.88 |
| dense_float_numbers (ms) | 9.98 | 9.83 |
| dense_arrow_batch (ms) | 7.54 | 6.33 |
| columnar_sample_adapt (ms) | 63.23 | 61.42 |
| sample_adapt_to_flat (ms) | 35.73 | 34.65 |
| sample_adapt_visibility (ms) | 20.44 | 20.93 |
| flat_merge (ms) | 468.88 | 463.88 |
| flat_merge_fetch (ms) | 351.95 | 343.38 |
| flat_merge_init (ms) | 12.01 | 11.08 |
| flat_dedup (ms) | 62.95 | 65.02 |
| prepare_unique_series (count) | 5,120.00 | 5,120.00 |
| blocks (count) | 30,720.00 | 30,720.00 |
| decoded_rows (count) | 3,184,640.00 | 3,184,640.00 |
| sample_payload_rows (count) | 3,184,640.00 | 3,184,640.00 |
| ipc_group_read (count) | 4.00 | 4.00 |
| ipc_flat_batches (count) | 9.00 | 9.00 |
| payload_reads (count) | 4.00 | 4.00 |
| flat_merge_buffered_run_rows (count) | 2,550,389.00 | 2,550,389.00 |
| flat_merge_fetch_by_batch_calls (count) | 5,165.00 | 5,165.00 |
| flat_merge_fetch_by_row_calls (count) | 56,230.00 | 56,230.00 |
| fetched (bytes) | 204,387.00 | 204,387.00 |
| ipc_group_read (bytes) | 288,743.00 | 288,743.00 |
| ipc_storage_fetched (bytes) | 288,743.00 | 288,743.00 |
