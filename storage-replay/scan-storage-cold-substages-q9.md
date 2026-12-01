merge-disjoint-indexed-storage-profile cold request latencies (ms): 247.93
merge-disjoint-indexed-storage-decoded-profile cold request latencies (ms): 250.98
| Metric per request | merge-disjoint-indexed-storage-profile | merge-disjoint-indexed-storage-decoded-profile |
|---|---:|---:|
| columnar_prepare_wall (ms) | 31.43 | 34.22 |
| columnar_prepare_discovery_wall (ms) | 26.01 | 28.75 |
| columnar_prepare_candidates (ms) | 3.74 | 3.73 |
| columnar_prepare_coverage (ms) | 0.67 | 0.69 |
| columnar_prepare_open_series (ms) | 0.40 | 0.35 |
| columnar_prepare_open_samples (ms) | 0.26 | 0.34 |
| columnar_metadata_wall (ms) | 352.01 | 370.67 |
| columnar_payload_fetch_wall (ms) | 611.50 | 618.43 |
| columnar_payload_cache_reserve (ms) | 3.55 | 1.79 |
| columnar_payload_cache_read (ms) | 600.61 | 611.41 |
| columnar_payload_cache_copy (ms) | 3.11 | 3.32 |
| ipc_group_range_wall (ms) | 3.86 | 4.29 |
| columnar_decode (ms) | 60.00 | 61.96 |
| dense_payload_decompress (ms) | 27.16 | 23.19 |
| dense_timestamp_numbers (ms) | 3.11 | 1.82 |
| dense_sequence_numbers (ms) | 6.63 | 7.13 |
| dense_operations (ms) | 0.84 | 0.88 |
| dense_float_numbers (ms) | 7.02 | 8.32 |
| dense_arrow_batch (ms) | 1.42 | 1.47 |
| columnar_sample_adapt (ms) | 13.51 | 14.33 |
| sample_adapt_to_flat (ms) | 8.79 | 9.31 |
| sample_adapt_visibility (ms) | 3.75 | 4.02 |
| flat_merge (ms) | 1,111.11 | 1,139.30 |
| flat_merge_fetch (ms) | 931.72 | 965.53 |
| flat_merge_init (ms) | 160.64 | 154.58 |
| flat_dedup (ms) | 11.98 | 10.44 |
| prepare_unique_series (count) | 768.00 | 768.00 |
| blocks (count) | 4,608.00 | 4,608.00 |
| decoded_rows (count) | 477,184.00 | 477,184.00 |
| sample_payload_rows (count) | 477,184.00 | 477,184.00 |
| ipc_group_read (count) | 12.00 | 12.00 |
| ipc_flat_batches (count) | 22.00 | 22.00 |
| payload_reads (count) | 840.00 | 840.00 |
| dense_compressed_payloads (count) | 4,608.00 | 4,608.00 |
| dense_decoded_float_cache_miss (count) | — | 4,608.00 |
| flat_merge_buffered_run_rows (count) | 372,254.00 | 372,254.00 |
| flat_merge_fetch_by_batch_calls (count) | 878.00 | 878.00 |
| flat_merge_fetch_by_row_calls (count) | 8,228.00 | 8,228.00 |
| fetched (bytes) | 89,709,433.00 | 89,709,433.00 |
| ipc_group_read (bytes) | 771,178.00 | 771,178.00 |
| ipc_storage_fetched (bytes) | 771,178.00 | 771,178.00 |
| dense_decompressed_payload (bytes) | 1,475,072.00 | 1,475,072.00 |
