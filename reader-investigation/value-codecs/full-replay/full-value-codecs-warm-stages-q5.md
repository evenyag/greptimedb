merge-disjoint-indexed-value-codecs-full-control-profile cold request latencies (ms): 427.83
merge-disjoint-indexed-value-codecs-full-candidate-profile cold request latencies (ms): 365.33
| Metric per request | merge-disjoint-indexed-value-codecs-full-control-profile | merge-disjoint-indexed-value-codecs-full-candidate-profile |
|---|---:|---:|
| columnar_prepare_wall (ms) | 32.29 | 29.94 |
| columnar_prepare_discovery_wall (ms) | 14.30 | 13.62 |
| columnar_prepare_candidates (ms) | 17.01 | 15.41 |
| columnar_prepare_coverage (ms) | 0.22 | 0.20 |
| columnar_prepare_open_series (ms) | 0.13 | 0.12 |
| columnar_prepare_open_samples (ms) | 0.08 | 0.07 |
| columnar_metadata_wall (ms) | 1.54 | 1.49 |
| columnar_payload_fetch_wall (ms) | 26.53 | 23.18 |
| columnar_payload_cache_reserve (ms) | 2.12 | 2.09 |
| columnar_payload_cache_read (ms) | 12.79 | 10.50 |
| columnar_payload_cache_copy (ms) | 10.49 | 9.48 |
| ipc_group_range_wall (ms) | 0.84 | 0.59 |
| columnar_decode (ms) | 352.76 | 93.20 |
| dense_payload_decompress (ms) | 168.80 | — |
| dense_timestamp_numbers (ms) | 10.59 | 8.14 |
| dense_sequence_numbers (ms) | 12.80 | 12.69 |
| dense_operations (ms) | 4.86 | 5.00 |
| dense_float_numbers (ms) | 92.91 | 9.60 |
| dense_arrow_batch (ms) | 8.18 | 5.73 |
| columnar_sample_adapt (ms) | 66.47 | 64.41 |
| sample_adapt_to_flat (ms) | 37.75 | 35.98 |
| sample_adapt_visibility (ms) | 22.64 | 22.56 |
| flat_merge (ms) | 741.84 | 466.52 |
| flat_merge_fetch (ms) | 617.45 | 343.35 |
| flat_merge_init (ms) | 11.66 | 11.07 |
| flat_dedup (ms) | 59.13 | 60.37 |
| prepare_unique_series (count) | 5,120.00 | 5,120.00 |
| blocks (count) | 30,720.00 | 30,720.00 |
| decoded_rows (count) | 3,184,640.00 | 3,184,640.00 |
| sample_payload_rows (count) | 3,184,640.00 | 3,184,640.00 |
| ipc_group_read (count) | 4.00 | 4.00 |
| ipc_flat_batches (count) | 9.00 | 9.00 |
| payload_reads (count) | 4.00 | 4.00 |
| dense_compressed_payloads (count) | 30,720.00 | — |
| flat_merge_buffered_run_rows (count) | 2,550,389.00 | 2,550,389.00 |
| flat_merge_fetch_by_batch_calls (count) | 5,165.00 | 5,165.00 |
| flat_merge_fetch_by_row_calls (count) | 56,230.00 | 56,230.00 |
| fetched (bytes) | 204,387.00 | 204,387.00 |
| ipc_group_read (bytes) | 288,743.00 | 288,743.00 |
| ipc_storage_fetched (bytes) | 288,743.00 | 288,743.00 |
| dense_decompressed_payload (bytes) | 22,650,880.00 | — |
