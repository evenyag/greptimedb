merge-disjoint-indexed-storage-profile cold request latencies (ms): 577.24
merge-disjoint-indexed-storage-decoded-profile cold request latencies (ms): 614.95
| Metric per request | merge-disjoint-indexed-storage-profile | merge-disjoint-indexed-storage-decoded-profile |
|---|---:|---:|
| columnar_prepare_wall (ms) | 44.98 | 45.18 |
| columnar_prepare_discovery_wall (ms) | 24.55 | 24.71 |
| columnar_prepare_candidates (ms) | 18.99 | 18.98 |
| columnar_prepare_coverage (ms) | 0.41 | 0.43 |
| columnar_prepare_open_series (ms) | 0.24 | 0.24 |
| columnar_prepare_open_samples (ms) | 0.17 | 0.18 |
| columnar_metadata_wall (ms) | 235.50 | 232.17 |
| columnar_payload_fetch_wall (ms) | 594.83 | 652.12 |
| columnar_payload_cache_reserve (ms) | 6.03 | 6.19 |
| columnar_payload_cache_read (ms) | 571.07 | 624.47 |
| columnar_payload_cache_copy (ms) | 13.03 | 16.57 |
| ipc_group_range_wall (ms) | 1.26 | 1.79 |
| columnar_decode (ms) | 393.84 | 481.37 |
| dense_payload_decompress (ms) | 182.40 | 191.60 |
| dense_timestamp_numbers (ms) | 8.98 | 10.30 |
| dense_sequence_numbers (ms) | 50.00 | 47.71 |
| dense_operations (ms) | 5.55 | 5.45 |
| dense_float_numbers (ms) | 81.36 | 91.41 |
| dense_arrow_batch (ms) | 9.67 | 7.91 |
| columnar_sample_adapt (ms) | 84.25 | 89.88 |
| sample_adapt_to_flat (ms) | 55.61 | 59.30 |
| sample_adapt_visibility (ms) | 22.62 | 24.38 |
| flat_merge (ms) | 1,651.74 | 1,809.00 |
| flat_merge_fetch (ms) | 1,487.16 | 1,646.32 |
| flat_merge_init (ms) | 44.20 | 42.91 |
| flat_dedup (ms) | 71.15 | 70.03 |
| prepare_unique_series (count) | 5,120.00 | 5,120.00 |
| blocks (count) | 30,720.00 | 30,720.00 |
| decoded_rows (count) | 3,179,520.00 | 3,179,520.00 |
| sample_payload_rows (count) | 3,179,520.00 | 3,179,520.00 |
| ipc_group_read (count) | 4.00 | 4.00 |
| ipc_flat_batches (count) | 12.00 | 12.00 |
| payload_reads (count) | 626.00 | 626.00 |
| dense_compressed_payloads (count) | 30,720.00 | 30,720.00 |
| dense_decoded_float_cache_miss (count) | — | 30,720.00 |
| flat_merge_buffered_run_rows (count) | 2,548,892.00 | 2,548,892.00 |
| flat_merge_fetch_by_batch_calls (count) | 5,180.00 | 5,180.00 |
| flat_merge_fetch_by_row_calls (count) | 56,200.00 | 56,200.00 |
| fetched (bytes) | 60,729,304.00 | 60,729,304.00 |
| ipc_group_read (bytes) | 406,417.00 | 406,417.00 |
| ipc_storage_fetched (bytes) | 406,417.00 | 406,417.00 |
| dense_decompressed_payload (bytes) | 22,615,040.00 | 22,615,040.00 |
