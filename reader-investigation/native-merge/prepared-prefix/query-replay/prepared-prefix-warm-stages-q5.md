merge-disjoint-indexed-value-codecs-prefix-control-profile cold request latencies (ms): 361.14
merge-disjoint-indexed-value-codecs-prefix-candidate-profile cold request latencies (ms): 447.54
| Metric per request | merge-disjoint-indexed-value-codecs-prefix-control-profile | merge-disjoint-indexed-value-codecs-prefix-candidate-profile |
|---|---:|---:|
| columnar_prepare_wall (ms) | 32.16 | 30.05 |
| columnar_prepare_discovery_wall (ms) | 14.34 | 12.55 |
| columnar_prepare_candidates (ms) | 16.85 | 16.55 |
| columnar_prepare_coverage (ms) | 0.22 | 0.21 |
| columnar_prepare_open_series (ms) | 0.13 | 0.13 |
| columnar_prepare_open_samples (ms) | 0.08 | 0.07 |
| columnar_metadata_wall (ms) | 1.50 | 1.67 |
| columnar_payload_fetch_wall (ms) | 23.48 | 23.57 |
| columnar_payload_cache_reserve (ms) | 2.34 | 2.21 |
| columnar_payload_cache_read (ms) | 10.59 | 10.89 |
| columnar_payload_cache_copy (ms) | 9.35 | 9.36 |
| ipc_group_range_wall (ms) | 0.48 | 0.62 |
| columnar_decode (ms) | 93.13 | 104.47 |
| dense_timestamp_numbers (ms) | 8.22 | 7.92 |
| dense_sequence_numbers (ms) | 13.02 | 15.60 |
| dense_operations (ms) | 4.98 | 4.98 |
| dense_float_numbers (ms) | 9.95 | 11.54 |
| dense_arrow_batch (ms) | 6.14 | 6.94 |
| columnar_sample_adapt (ms) | 59.91 | 70.27 |
| sample_adapt_to_flat (ms) | 33.95 | 41.63 |
| sample_adapt_visibility (ms) | 20.28 | 21.39 |
| flat_merge (ms) | 479.54 | — |
| flat_merge_fetch (ms) | 350.46 | — |
| flat_merge_init (ms) | 11.65 | — |
| flat_dedup (ms) | 62.11 | 0.00 |
| prepare_unique_series (count) | 5,120.00 | 5,120.00 |
| blocks (count) | 30,720.00 | 30,720.00 |
| decoded_rows (count) | 3,184,640.00 | 3,184,640.00 |
| sample_payload_rows (count) | 3,184,640.00 | 3,184,640.00 |
| ipc_group_read (count) | 4.00 | 4.00 |
| ipc_flat_batches (count) | 9.00 | — |
| payload_reads (count) | 4.00 | 4.00 |
| flat_merge_buffered_run_rows (count) | 2,550,389.00 | — |
| flat_merge_fetch_by_batch_calls (count) | 5,165.00 | — |
| flat_merge_fetch_by_row_calls (count) | 56,230.00 | — |
| fetched (bytes) | 204,387.00 | 204,387.00 |
| ipc_group_read (bytes) | 288,743.00 | 288,743.00 |
| ipc_storage_fetched (bytes) | 288,743.00 | 288,743.00 |
