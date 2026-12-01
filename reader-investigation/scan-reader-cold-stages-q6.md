merge-disjoint-indexed-reader-control cold request latencies (ms): 53.72
merge-disjoint-indexed-reader-profile cold request latencies (ms): 52.11
| Metric per request | merge-disjoint-indexed-reader-control | merge-disjoint-indexed-reader-profile |
|---|---:|---:|
| columnar_prepare_wall (ms) | 8.32 | 8.42 |
| columnar_prepare_discovery_wall (ms) | 7.32 | 7.43 |
| columnar_prepare_candidates (ms) | 0.20 | 0.18 |
| columnar_prepare_coverage (ms) | 0.40 | 0.41 |
| columnar_prepare_open_series (ms) | 0.22 | 0.22 |
| columnar_prepare_open_samples (ms) | 0.18 | 0.19 |
| columnar_metadata_wall (ms) | 57.28 | 56.00 |
| columnar_payload_fetch_wall (ms) | 55.80 | 54.15 |
| columnar_payload_cache_reserve (ms) | 0.19 | 0.15 |
| columnar_payload_cache_read (ms) | 52.91 | 53.16 |
| columnar_payload_cache_copy (ms) | 0.17 | 0.17 |
| ipc_group_range_wall (ms) | 2.91 | 1.02 |
| columnar_decode (ms) | 4.02 | 3.82 |
| dense_payload_decompress (ms) | — | 1.63 |
| dense_timestamp_numbers (ms) | — | 0.13 |
| dense_sequence_numbers (ms) | — | 0.14 |
| dense_operations (ms) | — | 0.04 |
| dense_float_numbers (ms) | — | 0.61 |
| dense_arrow_batch (ms) | — | 0.11 |
| columnar_sample_adapt (ms) | 0.82 | 0.86 |
| sample_adapt_to_flat (ms) | — | 0.56 |
| sample_adapt_visibility (ms) | — | 0.25 |
| flat_merge (ms) | 124.44 | 121.73 |
| flat_merge_fetch (ms) | 86.32 | 86.44 |
| flat_merge_init (ms) | 37.19 | 34.36 |
| flat_dedup (ms) | 0.51 | 0.46 |
| prepare_unique_series (count) | 32.00 | 32.00 |
| blocks (count) | 192.00 | 192.00 |
| decoded_rows (count) | 19,904.00 | 19,904.00 |
| sample_payload_rows (count) | 19,904.00 | 19,904.00 |
| ipc_group_read (count) | 32.00 | 15.00 |
| ipc_flat_batches (count) | 9.00 | 9.00 |
| payload_reads (count) | 230.00 | 216.00 |
| dense_compressed_payloads (count) | — | 192.00 |
| ipc_sparse_prefetch_windows (count) | — | 3.00 |
| flat_merge_buffered_run_rows (count) | 11,477.00 | 11,477.00 |
| flat_merge_fetch_by_batch_calls (count) | 77.00 | 77.00 |
| flat_merge_fetch_by_row_calls (count) | 262.00 | 262.00 |
| fetched (bytes) | 18,312,720.00 | 18,402,931.00 |
| ipc_group_read (bytes) | 176,501.00 | 266,712.00 |
| ipc_storage_fetched (bytes) | 176,501.00 | 266,712.00 |
| dense_decompressed_payload (bytes) | — | 141,568.00 |
