merge-disjoint-indexed-value-codecs-prefix-control-profile cold request latencies (ms): 356.02
merge-disjoint-indexed-value-codecs-prefix-candidate-profile cold request latencies (ms): 454.68
| Metric per request | merge-disjoint-indexed-value-codecs-prefix-control-profile | merge-disjoint-indexed-value-codecs-prefix-candidate-profile |
|---|---:|---:|
| columnar_prepare_wall (ms) | 34.76 | 37.27 |
| columnar_prepare_discovery_wall (ms) | 16.92 | 17.65 |
| columnar_prepare_candidates (ms) | 16.88 | 18.53 |
| columnar_prepare_coverage (ms) | 0.23 | 0.21 |
| columnar_prepare_open_series (ms) | 0.15 | 0.14 |
| columnar_prepare_open_samples (ms) | 0.08 | 0.07 |
| columnar_metadata_wall (ms) | 2.37 | 2.14 |
| columnar_payload_fetch_wall (ms) | 30.55 | 27.29 |
| columnar_payload_cache_reserve (ms) | 2.61 | 2.66 |
| columnar_payload_cache_read (ms) | 12.54 | 12.60 |
| columnar_payload_cache_copy (ms) | 14.00 | 10.68 |
| ipc_group_range_wall (ms) | 0.49 | 5.00 |
| columnar_decode (ms) | 105.64 | 118.17 |
| dense_timestamp_numbers (ms) | 12.98 | 9.54 |
| dense_sequence_numbers (ms) | 12.91 | 19.05 |
| dense_operations (ms) | 7.23 | 5.07 |
| dense_float_numbers (ms) | 9.71 | 12.17 |
| dense_arrow_batch (ms) | 6.10 | 8.11 |
| columnar_sample_adapt (ms) | 60.27 | 71.81 |
| sample_adapt_to_flat (ms) | 33.36 | 43.46 |
| sample_adapt_visibility (ms) | 21.02 | 21.19 |
| flat_merge (ms) | 494.64 | — |
| flat_merge_fetch (ms) | 377.99 | — |
| flat_merge_init (ms) | 7.64 | — |
| flat_dedup (ms) | 59.06 | 0.00 |
| prepare_unique_series (count) | 5,120.00 | 5,120.00 |
| blocks (count) | 30,720.00 | 30,720.00 |
| decoded_rows (count) | 3,179,520.00 | 3,179,520.00 |
| sample_payload_rows (count) | 3,179,520.00 | 3,179,520.00 |
| ipc_group_read (count) | 4.00 | 4.00 |
| ipc_flat_batches (count) | 12.00 | — |
| payload_reads (count) | 4.00 | 4.00 |
| flat_merge_buffered_run_rows (count) | 2,548,892.00 | — |
| flat_merge_fetch_by_batch_calls (count) | 5,180.00 | — |
| flat_merge_fetch_by_row_calls (count) | 56,200.00 | — |
| fetched (bytes) | 293,664.00 | 293,664.00 |
| ipc_group_read (bytes) | 406,417.00 | 406,417.00 |
| ipc_storage_fetched (bytes) | 406,417.00 | 406,417.00 |
