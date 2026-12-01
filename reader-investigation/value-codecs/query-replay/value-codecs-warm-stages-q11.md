merge-disjoint-indexed-value-codecs-control-profile cold request latencies (ms): 425.33
merge-disjoint-indexed-value-codecs-candidate-profile cold request latencies (ms): 414.14
| Metric per request | merge-disjoint-indexed-value-codecs-control-profile | merge-disjoint-indexed-value-codecs-candidate-profile |
|---|---:|---:|
| columnar_prepare_wall (ms) | 35.55 | 34.89 |
| columnar_prepare_discovery_wall (ms) | 17.69 | 17.37 |
| columnar_prepare_candidates (ms) | 16.96 | 16.61 |
| columnar_prepare_coverage (ms) | 0.19 | 0.19 |
| columnar_prepare_open_series (ms) | 0.11 | 0.12 |
| columnar_prepare_open_samples (ms) | 0.07 | 0.06 |
| columnar_metadata_wall (ms) | 2.30 | 2.13 |
| columnar_payload_fetch_wall (ms) | 30.59 | 28.25 |
| columnar_payload_cache_reserve (ms) | 2.54 | 2.43 |
| columnar_payload_cache_read (ms) | 14.93 | 12.67 |
| columnar_payload_cache_copy (ms) | 11.69 | 11.77 |
| ipc_group_range_wall (ms) | 1.08 | 0.98 |
| columnar_decode (ms) | 331.90 | 292.71 |
| dense_payload_decompress (ms) | 156.50 | 134.21 |
| dense_timestamp_numbers (ms) | 9.02 | 8.82 |
| dense_sequence_numbers (ms) | 19.08 | 16.89 |
| dense_operations (ms) | 4.96 | 4.76 |
| dense_float_numbers (ms) | 83.49 | 67.46 |
| dense_arrow_batch (ms) | 6.45 | 6.24 |
| columnar_sample_adapt (ms) | 69.10 | 71.93 |
| sample_adapt_to_flat (ms) | 40.26 | 37.44 |
| sample_adapt_visibility (ms) | 22.01 | 28.44 |
| flat_merge (ms) | 726.70 | 688.66 |
| flat_merge_fetch (ms) | 603.80 | 563.58 |
| flat_merge_init (ms) | 7.99 | 7.52 |
| flat_dedup (ms) | 67.05 | 59.79 |
| prepare_unique_series (count) | 5,120.00 | 5,120.00 |
| blocks (count) | 30,720.00 | 30,720.00 |
| decoded_rows (count) | 3,179,520.00 | 3,179,520.00 |
| sample_payload_rows (count) | 3,179,520.00 | 3,179,520.00 |
| ipc_group_read (count) | 4.00 | 4.00 |
| ipc_flat_batches (count) | 12.00 | 12.00 |
| payload_reads (count) | 4.00 | 4.00 |
| dense_compressed_payloads (count) | 30,720.00 | 20,480.00 |
| flat_merge_buffered_run_rows (count) | 2,548,892.00 | 2,548,892.00 |
| flat_merge_fetch_by_batch_calls (count) | 5,180.00 | 5,180.00 |
| flat_merge_fetch_by_row_calls (count) | 56,200.00 | 56,200.00 |
| fetched (bytes) | 293,664.00 | 293,664.00 |
| ipc_group_read (bytes) | 406,417.00 | 406,417.00 |
| ipc_storage_fetched (bytes) | 406,417.00 | 406,417.00 |
| dense_decompressed_payload (bytes) | 22,615,040.00 | 15,559,680.00 |
