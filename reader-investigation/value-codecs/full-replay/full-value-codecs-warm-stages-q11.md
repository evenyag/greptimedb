merge-disjoint-indexed-value-codecs-full-control-profile cold request latencies (ms): 426.51
merge-disjoint-indexed-value-codecs-full-candidate-profile cold request latencies (ms): 357.29
| Metric per request | merge-disjoint-indexed-value-codecs-full-control-profile | merge-disjoint-indexed-value-codecs-full-candidate-profile |
|---|---:|---:|
| columnar_prepare_wall (ms) | 33.88 | 34.85 |
| columnar_prepare_discovery_wall (ms) | 16.95 | 17.08 |
| columnar_prepare_candidates (ms) | 15.98 | 16.72 |
| columnar_prepare_coverage (ms) | 0.26 | 0.21 |
| columnar_prepare_open_series (ms) | 0.15 | 0.14 |
| columnar_prepare_open_samples (ms) | 0.11 | 0.07 |
| columnar_metadata_wall (ms) | 2.38 | 2.23 |
| columnar_payload_fetch_wall (ms) | 35.80 | 27.00 |
| columnar_payload_cache_reserve (ms) | 2.72 | 2.40 |
| columnar_payload_cache_read (ms) | 20.04 | 12.13 |
| columnar_payload_cache_copy (ms) | 11.61 | 11.17 |
| ipc_group_range_wall (ms) | 0.62 | 1.01 |
| columnar_decode (ms) | 338.61 | 97.07 |
| dense_payload_decompress (ms) | 164.77 | — |
| dense_timestamp_numbers (ms) | 9.31 | 11.49 |
| dense_sequence_numbers (ms) | 12.62 | 14.39 |
| dense_operations (ms) | 6.81 | 4.86 |
| dense_float_numbers (ms) | 83.58 | 9.70 |
| dense_arrow_batch (ms) | 6.57 | 5.84 |
| columnar_sample_adapt (ms) | 69.79 | 61.37 |
| sample_adapt_to_flat (ms) | 38.46 | 35.40 |
| sample_adapt_visibility (ms) | 25.29 | 20.21 |
| flat_merge (ms) | 748.23 | 477.26 |
| flat_merge_fetch (ms) | 625.09 | 352.91 |
| flat_merge_init (ms) | 7.23 | 19.31 |
| flat_dedup (ms) | 60.40 | 55.69 |
| prepare_unique_series (count) | 5,120.00 | 5,120.00 |
| blocks (count) | 30,720.00 | 30,720.00 |
| decoded_rows (count) | 3,179,520.00 | 3,179,520.00 |
| sample_payload_rows (count) | 3,179,520.00 | 3,179,520.00 |
| ipc_group_read (count) | 4.00 | 4.00 |
| ipc_flat_batches (count) | 12.00 | 12.00 |
| payload_reads (count) | 4.00 | 4.00 |
| dense_compressed_payloads (count) | 30,720.00 | — |
| flat_merge_buffered_run_rows (count) | 2,548,892.00 | 2,548,892.00 |
| flat_merge_fetch_by_batch_calls (count) | 5,180.00 | 5,180.00 |
| flat_merge_fetch_by_row_calls (count) | 56,200.00 | 56,200.00 |
| fetched (bytes) | 293,664.00 | 293,664.00 |
| ipc_group_read (bytes) | 406,417.00 | 406,417.00 |
| ipc_storage_fetched (bytes) | 406,417.00 | 406,417.00 |
| dense_decompressed_payload (bytes) | 22,615,040.00 | — |
