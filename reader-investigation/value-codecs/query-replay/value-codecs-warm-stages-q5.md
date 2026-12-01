merge-disjoint-indexed-value-codecs-control-profile cold request latencies (ms): 469.54
merge-disjoint-indexed-value-codecs-candidate-profile cold request latencies (ms): 416.66
| Metric per request | merge-disjoint-indexed-value-codecs-control-profile | merge-disjoint-indexed-value-codecs-candidate-profile |
|---|---:|---:|
| columnar_prepare_wall (ms) | 32.96 | 30.93 |
| columnar_prepare_discovery_wall (ms) | 13.53 | 13.00 |
| columnar_prepare_candidates (ms) | 18.47 | 17.03 |
| columnar_prepare_coverage (ms) | 0.19 | 0.20 |
| columnar_prepare_open_series (ms) | 0.11 | 0.13 |
| columnar_prepare_open_samples (ms) | 0.07 | 0.07 |
| columnar_metadata_wall (ms) | 1.47 | 1.58 |
| columnar_payload_fetch_wall (ms) | 27.48 | 24.22 |
| columnar_payload_cache_reserve (ms) | 2.07 | 2.09 |
| columnar_payload_cache_read (ms) | 10.94 | 11.83 |
| columnar_payload_cache_copy (ms) | 13.30 | 9.15 |
| ipc_group_range_wall (ms) | 1.48 | 0.44 |
| columnar_decode (ms) | 359.14 | 285.30 |
| dense_payload_decompress (ms) | 172.99 | 126.74 |
| dense_timestamp_numbers (ms) | 9.18 | 8.83 |
| dense_sequence_numbers (ms) | 16.45 | 12.95 |
| dense_operations (ms) | 5.35 | 5.16 |
| dense_float_numbers (ms) | 91.44 | 69.05 |
| dense_arrow_batch (ms) | 7.05 | 6.47 |
| columnar_sample_adapt (ms) | 67.92 | 62.56 |
| sample_adapt_to_flat (ms) | 39.10 | 34.30 |
| sample_adapt_visibility (ms) | 22.58 | 22.15 |
| flat_merge (ms) | 757.67 | 679.39 |
| flat_merge_fetch (ms) | 623.30 | 540.71 |
| flat_merge_init (ms) | 11.68 | 11.10 |
| flat_dedup (ms) | 61.67 | 65.40 |
| prepare_unique_series (count) | 5,120.00 | 5,120.00 |
| blocks (count) | 30,720.00 | 30,720.00 |
| decoded_rows (count) | 3,184,640.00 | 3,184,640.00 |
| sample_payload_rows (count) | 3,184,640.00 | 3,184,640.00 |
| ipc_group_read (count) | 4.00 | 4.00 |
| ipc_flat_batches (count) | 9.00 | 9.00 |
| payload_reads (count) | 4.00 | 4.00 |
| dense_compressed_payloads (count) | 30,720.00 | 20,480.00 |
| flat_merge_buffered_run_rows (count) | 2,550,389.00 | 2,550,389.00 |
| flat_merge_fetch_by_batch_calls (count) | 5,165.00 | 5,165.00 |
| flat_merge_fetch_by_row_calls (count) | 56,230.00 | 56,230.00 |
| fetched (bytes) | 204,387.00 | 204,387.00 |
| ipc_group_read (bytes) | 288,743.00 | 288,743.00 |
| ipc_storage_fetched (bytes) | 288,743.00 | 288,743.00 |
| dense_decompressed_payload (bytes) | 22,650,880.00 | 15,667,200.00 |
