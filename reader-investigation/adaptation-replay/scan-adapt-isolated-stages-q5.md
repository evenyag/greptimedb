merge-disjoint-indexed-adapt-isolated-control-profile cold request latencies (ms): 445.32
merge-disjoint-indexed-adapt-isolated-adapter-profile cold request latencies (ms): 429.69
| Metric per request | merge-disjoint-indexed-adapt-isolated-control-profile | merge-disjoint-indexed-adapt-isolated-adapter-profile |
|---|---:|---:|
| columnar_prepare_wall (ms) | 29.99 | 30.09 |
| columnar_prepare_discovery_wall (ms) | 13.09 | 13.09 |
| columnar_prepare_candidates (ms) | 15.96 | 16.12 |
| columnar_prepare_coverage (ms) | 0.20 | 0.18 |
| columnar_prepare_open_series (ms) | 0.12 | 0.11 |
| columnar_prepare_open_samples (ms) | 0.08 | 0.06 |
| columnar_metadata_wall (ms) | 1.55 | 1.42 |
| columnar_payload_fetch_wall (ms) | 27.21 | 28.79 |
| columnar_payload_cache_reserve (ms) | 2.11 | 2.13 |
| columnar_payload_cache_read (ms) | 10.56 | 15.36 |
| columnar_payload_cache_copy (ms) | 11.42 | 10.15 |
| ipc_group_range_wall (ms) | 0.95 | 0.63 |
| columnar_decode (ms) | 358.64 | 331.59 |
| dense_payload_decompress (ms) | 178.50 | 157.59 |
| dense_timestamp_numbers (ms) | 12.33 | 9.21 |
| dense_sequence_numbers (ms) | 14.55 | 12.53 |
| dense_operations (ms) | 7.08 | 7.28 |
| dense_float_numbers (ms) | 84.34 | 81.92 |
| dense_arrow_batch (ms) | 6.32 | 6.40 |
| columnar_sample_adapt (ms) | 84.62 | 81.57 |
| sample_adapt_to_flat (ms) | 56.03 | 37.88 |
| sample_adapt_visibility (ms) | 22.28 | 33.37 |
| flat_merge (ms) | 776.73 | 758.19 |
| flat_merge_fetch (ms) | 646.35 | 629.30 |
| flat_merge_init (ms) | 12.62 | 12.04 |
| flat_dedup (ms) | 65.65 | 60.27 |
| prepare_unique_series (count) | 5,120.00 | 5,120.00 |
| blocks (count) | 30,720.00 | 30,720.00 |
| decoded_rows (count) | 3,184,640.00 | 3,184,640.00 |
| sample_payload_rows (count) | 3,184,640.00 | 3,184,640.00 |
| ipc_group_read (count) | 4.00 | 4.00 |
| ipc_flat_batches (count) | 9.00 | 9.00 |
| payload_reads (count) | 4.00 | 4.00 |
| dense_compressed_payloads (count) | 30,720.00 | 30,720.00 |
| flat_merge_buffered_run_rows (count) | 2,550,389.00 | 2,550,389.00 |
| flat_merge_fetch_by_batch_calls (count) | 5,165.00 | 5,165.00 |
| flat_merge_fetch_by_row_calls (count) | 56,230.00 | 56,230.00 |
| fetched (bytes) | 204,387.00 | 204,387.00 |
| ipc_group_read (bytes) | 288,743.00 | 288,743.00 |
| ipc_storage_fetched (bytes) | 288,743.00 | 288,743.00 |
| dense_decompressed_payload (bytes) | 22,650,880.00 | 22,650,880.00 |
