merge-disjoint-indexed-adapt-isolated-control-profile cold request latencies (ms): 428.64
merge-disjoint-indexed-adapt-isolated-adapter-profile cold request latencies (ms): 428.11
| Metric per request | merge-disjoint-indexed-adapt-isolated-control-profile | merge-disjoint-indexed-adapt-isolated-adapter-profile |
|---|---:|---:|
| columnar_prepare_wall (ms) | 33.92 | 36.67 |
| columnar_prepare_discovery_wall (ms) | 16.60 | 16.58 |
| columnar_prepare_candidates (ms) | 16.40 | 19.04 |
| columnar_prepare_coverage (ms) | 0.20 | 0.20 |
| columnar_prepare_open_series (ms) | 0.12 | 0.13 |
| columnar_prepare_open_samples (ms) | 0.07 | 0.07 |
| columnar_metadata_wall (ms) | 2.20 | 2.32 |
| columnar_payload_fetch_wall (ms) | 29.82 | 30.58 |
| columnar_payload_cache_reserve (ms) | 2.62 | 2.50 |
| columnar_payload_cache_read (ms) | 13.13 | 12.66 |
| columnar_payload_cache_copy (ms) | 12.53 | 13.91 |
| ipc_group_range_wall (ms) | 0.62 | 2.96 |
| columnar_decode (ms) | 331.89 | 325.45 |
| dense_payload_decompress (ms) | 157.54 | 153.50 |
| dense_timestamp_numbers (ms) | 9.50 | 9.69 |
| dense_sequence_numbers (ms) | 13.10 | 12.64 |
| dense_operations (ms) | 7.28 | 7.24 |
| dense_float_numbers (ms) | 84.13 | 82.78 |
| dense_arrow_batch (ms) | 6.57 | 6.42 |
| columnar_sample_adapt (ms) | 84.73 | 68.45 |
| sample_adapt_to_flat (ms) | 57.00 | 36.46 |
| sample_adapt_visibility (ms) | 21.50 | 25.79 |
| flat_merge (ms) | 763.05 | 730.44 |
| flat_merge_fetch (ms) | 646.72 | 603.54 |
| flat_merge_init (ms) | 8.05 | 9.91 |
| flat_dedup (ms) | 62.08 | 66.73 |
| prepare_unique_series (count) | 5,120.00 | 5,120.00 |
| blocks (count) | 30,720.00 | 30,720.00 |
| decoded_rows (count) | 3,179,520.00 | 3,179,520.00 |
| sample_payload_rows (count) | 3,179,520.00 | 3,179,520.00 |
| ipc_group_read (count) | 4.00 | 4.00 |
| ipc_flat_batches (count) | 12.00 | 12.00 |
| payload_reads (count) | 4.00 | 4.00 |
| dense_compressed_payloads (count) | 30,720.00 | 30,720.00 |
| flat_merge_buffered_run_rows (count) | 2,548,892.00 | 2,548,892.00 |
| flat_merge_fetch_by_batch_calls (count) | 5,180.00 | 5,180.00 |
| flat_merge_fetch_by_row_calls (count) | 56,200.00 | 56,200.00 |
| fetched (bytes) | 293,664.00 | 293,664.00 |
| ipc_group_read (bytes) | 406,417.00 | 406,417.00 |
| ipc_storage_fetched (bytes) | 406,417.00 | 406,417.00 |
| dense_decompressed_payload (bytes) | 22,615,040.00 | 22,615,040.00 |
