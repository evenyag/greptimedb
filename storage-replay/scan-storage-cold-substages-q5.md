merge-disjoint-indexed-storage-profile cold request latencies (ms): 586.89
merge-disjoint-indexed-storage-decoded-profile cold request latencies (ms): 625.68
| Metric per request | merge-disjoint-indexed-storage-profile | merge-disjoint-indexed-storage-decoded-profile |
|---|---:|---:|
| columnar_prepare_wall (ms) | 41.58 | 40.95 |
| columnar_prepare_discovery_wall (ms) | 21.02 | 20.63 |
| columnar_prepare_candidates (ms) | 19.13 | 19.28 |
| columnar_prepare_coverage (ms) | 0.44 | 0.27 |
| columnar_prepare_open_series (ms) | 0.20 | 0.20 |
| columnar_prepare_open_samples (ms) | 0.23 | 0.07 |
| columnar_metadata_wall (ms) | 133.19 | 154.89 |
| columnar_payload_fetch_wall (ms) | 447.56 | 377.88 |
| columnar_payload_cache_reserve (ms) | 7.22 | 9.57 |
| columnar_payload_cache_read (ms) | 419.54 | 345.56 |
| columnar_payload_cache_copy (ms) | 14.20 | 15.83 |
| ipc_group_range_wall (ms) | 1.03 | 0.70 |
| columnar_decode (ms) | 420.75 | 501.32 |
| dense_payload_decompress (ms) | 214.14 | 212.71 |
| dense_timestamp_numbers (ms) | 9.13 | 9.27 |
| dense_sequence_numbers (ms) | 48.02 | 59.12 |
| dense_operations (ms) | 5.63 | 5.94 |
| dense_float_numbers (ms) | 80.30 | 86.64 |
| dense_arrow_batch (ms) | 7.11 | 7.79 |
| columnar_sample_adapt (ms) | 87.68 | 87.65 |
| sample_adapt_to_flat (ms) | 57.54 | 58.07 |
| sample_adapt_visibility (ms) | 24.09 | 23.65 |
| flat_merge (ms) | 1,445.31 | 1,484.69 |
| flat_merge_fetch (ms) | 1,267.00 | 1,316.12 |
| flat_merge_init (ms) | 55.20 | 41.85 |
| flat_dedup (ms) | 64.48 | 69.21 |
| prepare_unique_series (count) | 5,120.00 | 5,120.00 |
| blocks (count) | 30,720.00 | 30,720.00 |
| decoded_rows (count) | 3,184,640.00 | 3,184,640.00 |
| sample_payload_rows (count) | 3,184,640.00 | 3,184,640.00 |
| ipc_group_read (count) | 4.00 | 4.00 |
| ipc_flat_batches (count) | 9.00 | 9.00 |
| payload_reads (count) | 310.00 | 310.00 |
| dense_compressed_payloads (count) | 30,720.00 | 30,720.00 |
| dense_decoded_float_cache_miss (count) | — | 30,720.00 |
| flat_merge_buffered_run_rows (count) | 2,550,389.00 | 2,550,389.00 |
| flat_merge_fetch_by_batch_calls (count) | 5,165.00 | 5,165.00 |
| flat_merge_fetch_by_row_calls (count) | 56,230.00 | 56,230.00 |
| fetched (bytes) | 31,935,462.00 | 31,935,462.00 |
| ipc_group_read (bytes) | 288,743.00 | 288,743.00 |
| ipc_storage_fetched (bytes) | 288,743.00 | 288,743.00 |
| dense_decompressed_payload (bytes) | 22,650,880.00 | 22,650,880.00 |
