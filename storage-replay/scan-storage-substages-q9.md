merge-disjoint-indexed-storage-profile cold request latencies (ms): 119.33
merge-disjoint-indexed-storage-decoded-profile cold request latencies (ms): 104.23
| Metric per request | merge-disjoint-indexed-storage-profile | merge-disjoint-indexed-storage-decoded-profile |
|---|---:|---:|
| columnar_prepare_wall (ms) | 20.48 | 21.45 |
| columnar_prepare_discovery_wall (ms) | 16.27 | 17.06 |
| columnar_prepare_candidates (ms) | 2.97 | 3.10 |
| columnar_prepare_coverage (ms) | 0.44 | 0.44 |
| columnar_prepare_open_series (ms) | 0.24 | 0.27 |
| columnar_prepare_open_samples (ms) | 0.20 | 0.15 |
| columnar_metadata_wall (ms) | 70.56 | 43.57 |
| columnar_payload_fetch_wall (ms) | 14.97 | 12.42 |
| columnar_payload_cache_reserve (ms) | 1.26 | 1.18 |
| columnar_payload_cache_read (ms) | 8.28 | 7.92 |
| columnar_payload_cache_copy (ms) | 4.21 | 2.27 |
| ipc_group_range_wall (ms) | 99.72 | 48.57 |
| columnar_decode (ms) | 45.80 | 22.42 |
| dense_payload_decompress (ms) | 16.26 | 0.00 |
| dense_timestamp_numbers (ms) | 1.29 | 1.34 |
| dense_sequence_numbers (ms) | 6.55 | 6.90 |
| dense_operations (ms) | 0.82 | 0.75 |
| dense_float_numbers (ms) | 7.12 | 0.00 |
| dense_arrow_batch (ms) | 1.17 | 0.98 |
| columnar_sample_adapt (ms) | 11.33 | 11.07 |
| sample_adapt_to_flat (ms) | 7.17 | 6.78 |
| sample_adapt_visibility (ms) | 3.23 | 3.31 |
| flat_merge (ms) | 240.81 | 167.82 |
| flat_merge_fetch (ms) | 107.27 | 84.37 |
| flat_merge_init (ms) | 113.73 | 67.08 |
| flat_dedup (ms) | 9.35 | 9.30 |
| prepare_unique_series (count) | 768.00 | 768.00 |
| blocks (count) | 4,608.00 | 4,608.00 |
| decoded_rows (count) | 477,184.00 | 477,184.00 |
| sample_payload_rows (count) | 477,184.00 | 477,184.00 |
| ipc_group_read (count) | 12.00 | 12.00 |
| ipc_flat_batches (count) | 22.00 | 22.00 |
| payload_reads (count) | 8.00 | 8.00 |
| dense_compressed_payloads (count) | 4,608.00 | 0.00 |
| dense_decoded_float_cache_hit (count) | — | 4,608.00 |
| dense_decoded_float_cache_miss (count) | — | 0.00 |
| flat_merge_buffered_run_rows (count) | 372,254.00 | 372,254.00 |
| flat_merge_fetch_by_batch_calls (count) | 878.00 | 878.00 |
| flat_merge_fetch_by_row_calls (count) | 8,228.00 | 8,228.00 |
| fetched (bytes) | 527,182.00 | 527,182.00 |
| ipc_group_read (bytes) | 771,178.00 | 771,178.00 |
| ipc_storage_fetched (bytes) | 771,178.00 | 771,178.00 |
| dense_decompressed_payload (bytes) | 1,475,072.00 | 0.00 |
