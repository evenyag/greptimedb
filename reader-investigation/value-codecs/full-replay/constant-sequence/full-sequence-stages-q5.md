merge-disjoint-indexed-value-codecs-prefix-sequence-control-profile cold request latencies (ms): 357.80
merge-disjoint-indexed-value-codecs-prefix-sequence-constant-profile cold request latencies (ms): 353.46
| Metric per request | merge-disjoint-indexed-value-codecs-prefix-sequence-control-profile | merge-disjoint-indexed-value-codecs-prefix-sequence-constant-profile |
|---|---:|---:|
| columnar_prepare_wall (ms) | 31.03 | 29.88 |
| columnar_prepare_discovery_wall (ms) | 13.30 | 12.48 |
| columnar_prepare_candidates (ms) | 16.74 | 16.48 |
| columnar_prepare_coverage (ms) | 0.18 | 0.20 |
| columnar_prepare_open_series (ms) | 0.11 | 0.12 |
| columnar_prepare_open_samples (ms) | 0.07 | 0.08 |
| columnar_metadata_wall (ms) | 1.48 | 1.43 |
| columnar_payload_fetch_wall (ms) | 23.09 | 26.62 |
| columnar_payload_cache_reserve (ms) | 2.21 | 2.15 |
| columnar_payload_cache_read (ms) | 10.38 | 14.48 |
| columnar_payload_cache_copy (ms) | 9.24 | 7.00 |
| ipc_group_range_wall (ms) | 1.35 | 3.84 |
| columnar_decode (ms) | 93.30 | 88.83 |
| dense_timestamp_numbers (ms) | 8.36 | 8.21 |
| dense_sequence_numbers (ms) | 13.22 | 6.85 |
| dense_operations (ms) | 5.03 | 4.87 |
| dense_float_numbers (ms) | 9.74 | 12.21 |
| dense_arrow_batch (ms) | 5.56 | 6.06 |
| columnar_sample_adapt (ms) | 62.77 | 60.90 |
| sample_adapt_to_flat (ms) | 36.95 | 33.26 |
| sample_adapt_visibility (ms) | 19.89 | 21.69 |
| flat_merge (ms) | 478.86 | 465.64 |
| flat_merge_fetch (ms) | 355.84 | 341.44 |
| flat_merge_init (ms) | 11.65 | 13.32 |
| flat_dedup (ms) | 62.97 | 66.31 |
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
