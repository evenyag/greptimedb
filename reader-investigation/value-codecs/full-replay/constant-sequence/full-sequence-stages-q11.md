merge-disjoint-indexed-value-codecs-prefix-sequence-control-profile cold request latencies (ms): 358.70
merge-disjoint-indexed-value-codecs-prefix-sequence-constant-profile cold request latencies (ms): 375.72
| Metric per request | merge-disjoint-indexed-value-codecs-prefix-sequence-control-profile | merge-disjoint-indexed-value-codecs-prefix-sequence-constant-profile |
|---|---:|---:|
| columnar_prepare_wall (ms) | 34.47 | 40.38 |
| columnar_prepare_discovery_wall (ms) | 16.75 | 19.31 |
| columnar_prepare_candidates (ms) | 16.70 | 20.05 |
| columnar_prepare_coverage (ms) | 0.22 | 0.19 |
| columnar_prepare_open_series (ms) | 0.11 | 0.12 |
| columnar_prepare_open_samples (ms) | 0.10 | 0.07 |
| columnar_metadata_wall (ms) | 4.34 | 2.22 |
| columnar_payload_fetch_wall (ms) | 30.13 | 25.33 |
| columnar_payload_cache_reserve (ms) | 2.73 | 2.64 |
| columnar_payload_cache_read (ms) | 14.52 | 12.46 |
| columnar_payload_cache_copy (ms) | 11.45 | 8.90 |
| ipc_group_range_wall (ms) | 1.13 | 1.66 |
| columnar_decode (ms) | 114.02 | 89.69 |
| dense_timestamp_numbers (ms) | 9.62 | 8.85 |
| dense_sequence_numbers (ms) | 13.15 | 3.53 |
| dense_operations (ms) | 8.59 | 4.81 |
| dense_float_numbers (ms) | 14.52 | 10.84 |
| dense_arrow_batch (ms) | 7.29 | 5.97 |
| columnar_sample_adapt (ms) | 63.76 | 71.69 |
| sample_adapt_to_flat (ms) | 33.61 | 40.07 |
| sample_adapt_visibility (ms) | 20.53 | 25.35 |
| flat_merge (ms) | 514.30 | 496.30 |
| flat_merge_fetch (ms) | 389.38 | 372.35 |
| flat_merge_init (ms) | 7.89 | 7.85 |
| flat_dedup (ms) | 63.24 | 64.39 |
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
