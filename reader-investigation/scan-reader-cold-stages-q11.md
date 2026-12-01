merge-disjoint-indexed-reader-control cold request latencies (ms): 516.17
merge-disjoint-indexed-reader-profile cold request latencies (ms): 495.82
| Metric per request | merge-disjoint-indexed-reader-control | merge-disjoint-indexed-reader-profile |
|---|---:|---:|
| columnar_prepare_wall (ms) | 44.16 | 44.75 |
| columnar_prepare_discovery_wall (ms) | 24.31 | 24.20 |
| columnar_prepare_candidates (ms) | 18.46 | 19.12 |
| columnar_prepare_coverage (ms) | 0.32 | 0.38 |
| columnar_prepare_open_series (ms) | 0.15 | 0.20 |
| columnar_prepare_open_samples (ms) | 0.16 | 0.17 |
| columnar_metadata_wall (ms) | 203.14 | 208.67 |
| columnar_payload_fetch_wall (ms) | 516.69 | 487.40 |
| columnar_payload_cache_reserve (ms) | 5.61 | 2.95 |
| columnar_payload_cache_read (ms) | 494.10 | 470.93 |
| columnar_payload_cache_copy (ms) | 12.38 | 11.75 |
| ipc_group_range_wall (ms) | 1.09 | 0.47 |
| columnar_decode (ms) | 325.06 | 317.45 |
| dense_payload_decompress (ms) | — | 150.02 |
| dense_timestamp_numbers (ms) | — | 9.38 |
| dense_sequence_numbers (ms) | — | 12.38 |
| dense_operations (ms) | — | 4.89 |
| dense_float_numbers (ms) | — | 79.51 |
| dense_arrow_batch (ms) | — | 6.87 |
| columnar_sample_adapt (ms) | 75.70 | 81.14 |
| sample_adapt_to_flat (ms) | — | 53.55 |
| sample_adapt_visibility (ms) | — | 21.57 |
| flat_merge (ms) | 1,449.99 | 1,391.24 |
| flat_merge_fetch (ms) | 1,293.68 | 1,240.53 |
| flat_merge_init (ms) | 43.25 | 39.04 |
| flat_dedup (ms) | 60.78 | 57.71 |
| prepare_unique_series (count) | 5,120.00 | 5,120.00 |
| blocks (count) | 30,720.00 | 30,720.00 |
| decoded_rows (count) | 3,179,520.00 | 3,179,520.00 |
| sample_payload_rows (count) | 3,179,520.00 | 3,179,520.00 |
| ipc_group_read (count) | 4.00 | 4.00 |
| ipc_flat_batches (count) | 12.00 | 12.00 |
| payload_reads (count) | 626.00 | 625.00 |
| dense_compressed_payloads (count) | — | 30,720.00 |
| flat_merge_buffered_run_rows (count) | 2,548,892.00 | 2,548,892.00 |
| flat_merge_fetch_by_batch_calls (count) | 5,180.00 | 5,180.00 |
| flat_merge_fetch_by_row_calls (count) | 56,200.00 | 56,200.00 |
| fetched (bytes) | 60,729,304.00 | 60,729,304.00 |
| ipc_group_read (bytes) | 406,417.00 | 406,417.00 |
| ipc_storage_fetched (bytes) | 406,417.00 | 406,417.00 |
| dense_decompressed_payload (bytes) | — | 22,615,040.00 |
