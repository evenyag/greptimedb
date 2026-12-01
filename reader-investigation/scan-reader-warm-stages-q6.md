merge-disjoint-indexed-reader-control cold request latencies (ms): 16.50
merge-disjoint-indexed-reader-profile cold request latencies (ms): 15.67
| Metric per request | merge-disjoint-indexed-reader-control | merge-disjoint-indexed-reader-profile |
|---|---:|---:|
| columnar_prepare_wall (ms) | 4.76 | 4.59 |
| columnar_prepare_discovery_wall (ms) | 4.05 | 3.91 |
| columnar_prepare_candidates (ms) | 0.17 | 0.16 |
| columnar_prepare_coverage (ms) | 0.18 | 0.18 |
| columnar_prepare_open_series (ms) | 0.11 | 0.12 |
| columnar_prepare_open_samples (ms) | 0.06 | 0.06 |
| columnar_metadata_wall (ms) | 2.73 | 1.29 |
| columnar_payload_fetch_wall (ms) | 3.85 | 1.72 |
| columnar_payload_cache_reserve (ms) | 0.09 | 0.06 |
| columnar_payload_cache_read (ms) | 0.78 | 0.54 |
| columnar_payload_cache_copy (ms) | 0.13 | 0.11 |
| ipc_group_range_wall (ms) | 4.66 | 2.01 |
| columnar_decode (ms) | 3.01 | 2.45 |
| dense_payload_decompress (ms) | — | 1.13 |
| dense_timestamp_numbers (ms) | — | 0.07 |
| dense_sequence_numbers (ms) | — | 0.07 |
| dense_operations (ms) | — | 0.04 |
| dense_float_numbers (ms) | — | 0.39 |
| dense_arrow_batch (ms) | — | 0.05 |
| columnar_sample_adapt (ms) | 0.52 | 0.47 |
| sample_adapt_to_flat (ms) | — | 0.30 |
| sample_adapt_visibility (ms) | — | 0.14 |
| flat_merge (ms) | 15.25 | 13.11 |
| flat_merge_fetch (ms) | 10.50 | 6.37 |
| flat_merge_init (ms) | 4.01 | 6.11 |
| flat_dedup (ms) | 0.36 | 0.27 |
| prepare_unique_series (count) | 32.00 | 32.00 |
| blocks (count) | 192.00 | 192.00 |
| decoded_rows (count) | 19,904.00 | 19,904.00 |
| sample_payload_rows (count) | 19,904.00 | 19,904.00 |
| ipc_group_read (count) | 32.00 | 15.00 |
| ipc_flat_batches (count) | 9.00 | 9.00 |
| payload_reads (count) | 23.00 | 9.00 |
| dense_compressed_payloads (count) | — | 192.00 |
| ipc_sparse_prefetch_windows (count) | — | 3.00 |
| flat_merge_buffered_run_rows (count) | 11,477.00 | 11,477.00 |
| flat_merge_fetch_by_batch_calls (count) | 77.00 | 77.00 |
| flat_merge_fetch_by_row_calls (count) | 262.00 | 262.00 |
| fetched (bytes) | 92,144.00 | 182,355.00 |
| ipc_group_read (bytes) | 176,501.00 | 266,712.00 |
| ipc_storage_fetched (bytes) | 176,501.00 | 266,712.00 |
| dense_decompressed_payload (bytes) | — | 141,568.00 |
