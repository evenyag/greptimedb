merge-disjoint-indexed-reader-control cold request latencies (ms): 508.08
merge-disjoint-indexed-reader-profile cold request latencies (ms): 467.70
| Metric per request | merge-disjoint-indexed-reader-control | merge-disjoint-indexed-reader-profile |
|---|---:|---:|
| columnar_prepare_wall (ms) | 37.79 | 37.66 |
| columnar_prepare_discovery_wall (ms) | 18.81 | 18.75 |
| columnar_prepare_candidates (ms) | 17.73 | 17.83 |
| columnar_prepare_coverage (ms) | 0.41 | 0.31 |
| columnar_prepare_open_series (ms) | 0.22 | 0.15 |
| columnar_prepare_open_samples (ms) | 0.19 | 0.16 |
| columnar_metadata_wall (ms) | 131.59 | 92.06 |
| columnar_payload_fetch_wall (ms) | 368.97 | 254.72 |
| columnar_payload_cache_reserve (ms) | 7.96 | 2.53 |
| columnar_payload_cache_read (ms) | 341.85 | 238.16 |
| columnar_payload_cache_copy (ms) | 13.03 | 12.70 |
| ipc_group_range_wall (ms) | 0.45 | 1.01 |
| columnar_decode (ms) | 332.98 | 317.28 |
| dense_payload_decompress (ms) | — | 149.92 |
| dense_timestamp_numbers (ms) | — | 8.98 |
| dense_sequence_numbers (ms) | — | 12.61 |
| dense_operations (ms) | — | 5.05 |
| dense_float_numbers (ms) | — | 80.15 |
| dense_arrow_batch (ms) | — | 6.98 |
| columnar_sample_adapt (ms) | 76.33 | 79.84 |
| sample_adapt_to_flat (ms) | — | 51.81 |
| sample_adapt_visibility (ms) | — | 21.81 |
| flat_merge (ms) | 1,242.49 | 1,037.90 |
| flat_merge_fetch (ms) | 1,080.42 | 878.50 |
| flat_merge_init (ms) | 49.56 | 49.44 |
| flat_dedup (ms) | 60.12 | 59.89 |
| prepare_unique_series (count) | 5,120.00 | 5,120.00 |
| blocks (count) | 30,720.00 | 30,720.00 |
| decoded_rows (count) | 3,184,640.00 | 3,184,640.00 |
| sample_payload_rows (count) | 3,184,640.00 | 3,184,640.00 |
| ipc_group_read (count) | 4.00 | 4.00 |
| ipc_flat_batches (count) | 9.00 | 9.00 |
| payload_reads (count) | 310.00 | 309.00 |
| dense_compressed_payloads (count) | — | 30,720.00 |
| flat_merge_buffered_run_rows (count) | 2,550,389.00 | 2,550,389.00 |
| flat_merge_fetch_by_batch_calls (count) | 5,165.00 | 5,165.00 |
| flat_merge_fetch_by_row_calls (count) | 56,230.00 | 56,230.00 |
| fetched (bytes) | 31,935,462.00 | 31,935,462.00 |
| ipc_group_read (bytes) | 288,743.00 | 288,743.00 |
| ipc_storage_fetched (bytes) | 288,743.00 | 288,743.00 |
| dense_decompressed_payload (bytes) | — | 22,650,880.00 |
