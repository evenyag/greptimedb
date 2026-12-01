merge-disjoint-indexed-reader-control cold request latencies (ms): 101.99
merge-disjoint-indexed-reader-profile cold request latencies (ms): 102.89
| Metric per request | merge-disjoint-indexed-reader-control | merge-disjoint-indexed-reader-profile |
|---|---:|---:|
| columnar_prepare_wall (ms) | 21.07 | 20.97 |
| columnar_prepare_discovery_wall (ms) | 16.82 | 16.71 |
| columnar_prepare_candidates (ms) | 2.96 | 3.06 |
| columnar_prepare_coverage (ms) | 0.44 | 0.39 |
| columnar_prepare_open_series (ms) | 0.29 | 0.25 |
| columnar_prepare_open_samples (ms) | 0.14 | 0.13 |
| columnar_metadata_wall (ms) | 7.77 | 4.24 |
| columnar_payload_fetch_wall (ms) | 12.65 | 8.26 |
| columnar_payload_cache_reserve (ms) | 1.23 | 0.82 |
| columnar_payload_cache_read (ms) | 7.96 | 4.77 |
| columnar_payload_cache_copy (ms) | 2.31 | 2.03 |
| ipc_group_range_wall (ms) | 32.08 | 50.52 |
| columnar_decode (ms) | 38.67 | 30.93 |
| dense_payload_decompress (ms) | — | 11.35 |
| dense_timestamp_numbers (ms) | — | 1.31 |
| dense_sequence_numbers (ms) | — | 1.80 |
| dense_operations (ms) | — | 0.69 |
| dense_float_numbers (ms) | — | 6.64 |
| dense_arrow_batch (ms) | — | 0.95 |
| columnar_sample_adapt (ms) | 10.38 | 10.52 |
| sample_adapt_to_flat (ms) | — | 6.57 |
| sample_adapt_visibility (ms) | — | 2.99 |
| flat_merge (ms) | 165.12 | 177.11 |
| flat_merge_fetch (ms) | 101.43 | 78.73 |
| flat_merge_init (ms) | 44.54 | 83.32 |
| flat_dedup (ms) | 8.81 | 8.18 |
| prepare_unique_series (count) | 768.00 | 768.00 |
| blocks (count) | 4,608.00 | 4,608.00 |
| decoded_rows (count) | 477,184.00 | 477,184.00 |
| sample_payload_rows (count) | 477,184.00 | 477,184.00 |
| ipc_group_read (count) | 12.00 | 12.00 |
| ipc_flat_batches (count) | 22.00 | 22.00 |
| payload_reads (count) | 8.00 | 8.00 |
| dense_compressed_payloads (count) | — | 4,608.00 |
| flat_merge_buffered_run_rows (count) | 372,254.00 | 372,254.00 |
| flat_merge_fetch_by_batch_calls (count) | 878.00 | 878.00 |
| flat_merge_fetch_by_row_calls (count) | 8,228.00 | 8,228.00 |
| fetched (bytes) | 527,182.00 | 527,182.00 |
| ipc_group_read (bytes) | 771,178.00 | 771,178.00 |
| ipc_storage_fetched (bytes) | 771,178.00 | 771,178.00 |
| dense_decompressed_payload (bytes) | — | 1,475,072.00 |
