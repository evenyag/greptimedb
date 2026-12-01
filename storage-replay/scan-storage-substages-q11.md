merge-disjoint-indexed-storage-profile cold request latencies (ms): 482.04
merge-disjoint-indexed-storage-decoded-profile cold request latencies (ms): 416.31
| Metric per request | merge-disjoint-indexed-storage-profile | merge-disjoint-indexed-storage-decoded-profile |
|---|---:|---:|
| columnar_prepare_wall (ms) | 35.90 | 37.03 |
| columnar_prepare_discovery_wall (ms) | 18.28 | 18.76 |
| columnar_prepare_candidates (ms) | 16.72 | 17.34 |
| columnar_prepare_coverage (ms) | 0.19 | 0.21 |
| columnar_prepare_open_series (ms) | 0.12 | 0.13 |
| columnar_prepare_open_samples (ms) | 0.07 | 0.08 |
| columnar_metadata_wall (ms) | 2.24 | 2.32 |
| columnar_payload_fetch_wall (ms) | 57.54 | 52.28 |
| columnar_payload_cache_reserve (ms) | 5.62 | 5.08 |
| columnar_payload_cache_read (ms) | 35.47 | 30.96 |
| columnar_payload_cache_copy (ms) | 12.16 | 12.43 |
| ipc_group_range_wall (ms) | 0.51 | 0.69 |
| columnar_decode (ms) | 397.19 | 149.83 |
| dense_payload_decompress (ms) | 181.30 | 0.00 |
| dense_timestamp_numbers (ms) | 8.48 | 8.82 |
| dense_sequence_numbers (ms) | 45.39 | 45.87 |
| dense_operations (ms) | 5.12 | 5.64 |
| dense_float_numbers (ms) | 91.87 | 0.00 |
| dense_arrow_batch (ms) | 6.88 | 6.45 |
| columnar_sample_adapt (ms) | 78.52 | 81.66 |
| sample_adapt_to_flat (ms) | 51.25 | 53.23 |
| sample_adapt_visibility (ms) | 21.25 | 22.59 |
| flat_merge (ms) | 856.64 | 601.22 |
| flat_merge_fetch (ms) | 740.19 | 484.56 |
| flat_merge_init (ms) | 7.32 | 7.30 |
| flat_dedup (ms) | 66.86 | 64.65 |
| prepare_unique_series (count) | 5,120.00 | 5,120.00 |
| blocks (count) | 30,720.00 | 30,720.00 |
| decoded_rows (count) | 3,179,520.00 | 3,179,520.00 |
| sample_payload_rows (count) | 3,179,520.00 | 3,179,520.00 |
| ipc_group_read (count) | 4.00 | 4.00 |
| ipc_flat_batches (count) | 12.00 | 12.00 |
| payload_reads (count) | 4.00 | 4.00 |
| dense_compressed_payloads (count) | 30,720.00 | 0.00 |
| dense_decoded_float_cache_hit (count) | — | 30,720.00 |
| dense_decoded_float_cache_miss (count) | — | 0.00 |
| flat_merge_buffered_run_rows (count) | 2,548,892.00 | 2,548,892.00 |
| flat_merge_fetch_by_batch_calls (count) | 5,180.00 | 5,180.00 |
| flat_merge_fetch_by_row_calls (count) | 56,200.00 | 56,200.00 |
| fetched (bytes) | 293,664.00 | 293,664.00 |
| ipc_group_read (bytes) | 406,417.00 | 406,417.00 |
| ipc_storage_fetched (bytes) | 406,417.00 | 406,417.00 |
| dense_decompressed_payload (bytes) | 22,615,040.00 | 0.00 |
