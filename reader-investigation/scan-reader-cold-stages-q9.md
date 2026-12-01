merge-disjoint-indexed-reader-control cold request latencies (ms): 232.19
merge-disjoint-indexed-reader-profile cold request latencies (ms): 222.95
| Metric per request | merge-disjoint-indexed-reader-control | merge-disjoint-indexed-reader-profile |
|---|---:|---:|
| columnar_prepare_wall (ms) | 32.47 | 31.66 |
| columnar_prepare_discovery_wall (ms) | 26.67 | 26.03 |
| columnar_prepare_candidates (ms) | 3.69 | 3.72 |
| columnar_prepare_coverage (ms) | 1.03 | 0.87 |
| columnar_prepare_open_series (ms) | 0.61 | 0.48 |
| columnar_prepare_open_samples (ms) | 0.40 | 0.38 |
| columnar_metadata_wall (ms) | 332.88 | 331.41 |
| columnar_payload_fetch_wall (ms) | 569.02 | 554.19 |
| columnar_payload_cache_reserve (ms) | 1.74 | 1.29 |
| columnar_payload_cache_read (ms) | 562.82 | 548.46 |
| columnar_payload_cache_copy (ms) | 2.78 | 3.17 |
| ipc_group_range_wall (ms) | 5.69 | 6.40 |
| columnar_decode (ms) | 43.51 | 36.74 |
| dense_payload_decompress (ms) | — | 13.68 |
| dense_timestamp_numbers (ms) | — | 1.59 |
| dense_sequence_numbers (ms) | — | 1.91 |
| dense_operations (ms) | — | 0.81 |
| dense_float_numbers (ms) | — | 6.94 |
| dense_arrow_batch (ms) | — | 1.41 |
| columnar_sample_adapt (ms) | 13.06 | 13.88 |
| sample_adapt_to_flat (ms) | — | 9.18 |
| sample_adapt_visibility (ms) | — | 3.69 |
| flat_merge (ms) | 1,031.88 | 1,001.91 |
| flat_merge_fetch (ms) | 880.54 | 844.95 |
| flat_merge_init (ms) | 132.94 | 138.52 |
| flat_dedup (ms) | 9.69 | 9.34 |
| prepare_unique_series (count) | 768.00 | 768.00 |
| blocks (count) | 4,608.00 | 4,608.00 |
| decoded_rows (count) | 477,184.00 | 477,184.00 |
| sample_payload_rows (count) | 477,184.00 | 477,184.00 |
| ipc_group_read (count) | 12.00 | 12.00 |
| ipc_flat_batches (count) | 22.00 | 22.00 |
| payload_reads (count) | 840.00 | 840.00 |
| dense_compressed_payloads (count) | — | 4,608.00 |
| flat_merge_buffered_run_rows (count) | 372,254.00 | 372,254.00 |
| flat_merge_fetch_by_batch_calls (count) | 878.00 | 878.00 |
| flat_merge_fetch_by_row_calls (count) | 8,228.00 | 8,228.00 |
| fetched (bytes) | 89,709,433.00 | 89,709,433.00 |
| ipc_group_read (bytes) | 771,178.00 | 771,178.00 |
| ipc_storage_fetched (bytes) | 771,178.00 | 771,178.00 |
| dense_decompressed_payload (bytes) | — | 1,475,072.00 |
