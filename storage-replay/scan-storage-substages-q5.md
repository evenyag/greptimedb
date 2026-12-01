merge-disjoint-indexed-storage-profile cold request latencies (ms): 511.05
merge-disjoint-indexed-storage-decoded-profile cold request latencies (ms): 478.27
| Metric per request | merge-disjoint-indexed-storage-profile | merge-disjoint-indexed-storage-decoded-profile |
|---|---:|---:|
| columnar_prepare_wall (ms) | 31.56 | 31.17 |
| columnar_prepare_discovery_wall (ms) | 14.80 | 13.50 |
| columnar_prepare_candidates (ms) | 15.88 | 16.70 |
| columnar_prepare_coverage (ms) | 0.19 | 0.21 |
| columnar_prepare_open_series (ms) | 0.12 | 0.14 |
| columnar_prepare_open_samples (ms) | 0.07 | 0.07 |
| columnar_metadata_wall (ms) | 1.53 | 1.53 |
| columnar_payload_fetch_wall (ms) | 75.28 | 64.72 |
| columnar_payload_cache_reserve (ms) | 8.42 | 6.16 |
| columnar_payload_cache_read (ms) | 48.73 | 40.59 |
| columnar_payload_cache_copy (ms) | 11.39 | 12.28 |
| ipc_group_range_wall (ms) | 1.57 | 1.14 |
| columnar_decode (ms) | 421.30 | 145.20 |
| dense_payload_decompress (ms) | 203.92 | 0.00 |
| dense_timestamp_numbers (ms) | 8.94 | 8.39 |
| dense_sequence_numbers (ms) | 50.73 | 44.34 |
| dense_operations (ms) | 5.59 | 5.77 |
| dense_float_numbers (ms) | 85.12 | 0.00 |
| dense_arrow_batch (ms) | 7.48 | 7.88 |
| columnar_sample_adapt (ms) | 88.62 | 82.96 |
| sample_adapt_to_flat (ms) | 58.44 | 56.28 |
| sample_adapt_visibility (ms) | 22.97 | 20.53 |
| flat_merge (ms) | 937.13 | 615.14 |
| flat_merge_fetch (ms) | 809.33 | 492.25 |
| flat_merge_init (ms) | 11.52 | 11.17 |
| flat_dedup (ms) | 67.15 | 66.34 |
| prepare_unique_series (count) | 5,120.00 | 5,120.00 |
| blocks (count) | 30,720.00 | 30,720.00 |
| decoded_rows (count) | 3,184,640.00 | 3,184,640.00 |
| sample_payload_rows (count) | 3,184,640.00 | 3,184,640.00 |
| ipc_group_read (count) | 4.00 | 4.00 |
| ipc_flat_batches (count) | 9.00 | 9.00 |
| payload_reads (count) | 4.00 | 4.00 |
| dense_compressed_payloads (count) | 30,720.00 | 0.00 |
| dense_decoded_float_cache_hit (count) | — | 30,720.00 |
| dense_decoded_float_cache_miss (count) | — | 0.00 |
| flat_merge_buffered_run_rows (count) | 2,550,389.00 | 2,550,389.00 |
| flat_merge_fetch_by_batch_calls (count) | 5,165.00 | 5,165.00 |
| flat_merge_fetch_by_row_calls (count) | 56,230.00 | 56,230.00 |
| fetched (bytes) | 204,387.00 | 204,387.00 |
| ipc_group_read (bytes) | 288,743.00 | 288,743.00 |
| ipc_storage_fetched (bytes) | 288,743.00 | 288,743.00 |
| dense_decompressed_payload (bytes) | 22,650,880.00 | 0.00 |
