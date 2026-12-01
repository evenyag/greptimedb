merge-disjoint-indexed-reader-control cold request latencies (ms): 419.33
merge-disjoint-indexed-reader-profile cold request latencies (ms): 413.77
| Metric per request | merge-disjoint-indexed-reader-control | merge-disjoint-indexed-reader-profile |
|---|---:|---:|
| columnar_prepare_wall (ms) | 33.43 | 34.91 |
| columnar_prepare_discovery_wall (ms) | 16.61 | 16.35 |
| columnar_prepare_candidates (ms) | 15.97 | 17.44 |
| columnar_prepare_coverage (ms) | 0.18 | 0.20 |
| columnar_prepare_open_series (ms) | 0.11 | 0.12 |
| columnar_prepare_open_samples (ms) | 0.07 | 0.08 |
| columnar_metadata_wall (ms) | 2.09 | 2.47 |
| columnar_payload_fetch_wall (ms) | 52.66 | 31.69 |
| columnar_payload_cache_reserve (ms) | 5.41 | 2.79 |
| columnar_payload_cache_read (ms) | 31.00 | 13.93 |
| columnar_payload_cache_copy (ms) | 11.96 | 13.51 |
| ipc_group_range_wall (ms) | 0.92 | 0.75 |
| columnar_decode (ms) | 315.24 | 319.25 |
| dense_payload_decompress (ms) | — | 149.84 |
| dense_timestamp_numbers (ms) | — | 8.62 |
| dense_sequence_numbers (ms) | — | 12.58 |
| dense_operations (ms) | — | 5.01 |
| dense_float_numbers (ms) | — | 80.63 |
| dense_arrow_batch (ms) | — | 6.95 |
| columnar_sample_adapt (ms) | 71.96 | 78.07 |
| sample_adapt_to_flat (ms) | — | 50.88 |
| sample_adapt_visibility (ms) | — | 21.16 |
| flat_merge (ms) | 754.69 | 727.29 |
| flat_merge_fetch (ms) | 639.25 | 611.34 |
| flat_merge_init (ms) | 7.52 | 8.18 |
| flat_dedup (ms) | 58.97 | 58.04 |
| prepare_unique_series (count) | 5,120.00 | 5,120.00 |
| blocks (count) | 30,720.00 | 30,720.00 |
| decoded_rows (count) | 3,179,520.00 | 3,179,520.00 |
| sample_payload_rows (count) | 3,179,520.00 | 3,179,520.00 |
| ipc_group_read (count) | 4.00 | 4.00 |
| ipc_flat_batches (count) | 12.00 | 12.00 |
| payload_reads (count) | 4.00 | 4.00 |
| dense_compressed_payloads (count) | — | 30,720.00 |
| flat_merge_buffered_run_rows (count) | 2,548,892.00 | 2,548,892.00 |
| flat_merge_fetch_by_batch_calls (count) | 5,180.00 | 5,180.00 |
| flat_merge_fetch_by_row_calls (count) | 56,200.00 | 56,200.00 |
| fetched (bytes) | 293,664.00 | 293,664.00 |
| ipc_group_read (bytes) | 406,417.00 | 406,417.00 |
| ipc_storage_fetched (bytes) | 406,417.00 | 406,417.00 |
| dense_decompressed_payload (bytes) | — | 22,615,040.00 |
