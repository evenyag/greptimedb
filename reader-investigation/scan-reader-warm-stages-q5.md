merge-disjoint-indexed-reader-control cold request latencies (ms): 444.11
merge-disjoint-indexed-reader-profile cold request latencies (ms): 406.59
| Metric per request | merge-disjoint-indexed-reader-control | merge-disjoint-indexed-reader-profile |
|---|---:|---:|
| columnar_prepare_wall (ms) | 27.46 | 29.47 |
| columnar_prepare_discovery_wall (ms) | 11.19 | 12.26 |
| columnar_prepare_candidates (ms) | 15.40 | 16.30 |
| columnar_prepare_coverage (ms) | 0.19 | 0.20 |
| columnar_prepare_open_series (ms) | 0.12 | 0.12 |
| columnar_prepare_open_samples (ms) | 0.07 | 0.07 |
| columnar_metadata_wall (ms) | 1.41 | 1.43 |
| columnar_payload_fetch_wall (ms) | 66.66 | 23.44 |
| columnar_payload_cache_reserve (ms) | 6.61 | 2.27 |
| columnar_payload_cache_read (ms) | 42.85 | 10.34 |
| columnar_payload_cache_copy (ms) | 11.23 | 9.68 |
| ipc_group_range_wall (ms) | 0.60 | 0.50 |
| columnar_decode (ms) | 343.67 | 318.84 |
| dense_payload_decompress (ms) | — | 149.83 |
| dense_timestamp_numbers (ms) | — | 8.71 |
| dense_sequence_numbers (ms) | — | 13.44 |
| dense_operations (ms) | — | 4.95 |
| dense_float_numbers (ms) | — | 81.69 |
| dense_arrow_batch (ms) | — | 7.38 |
| columnar_sample_adapt (ms) | 76.09 | 81.16 |
| sample_adapt_to_flat (ms) | — | 53.28 |
| sample_adapt_visibility (ms) | — | 21.48 |
| flat_merge (ms) | 802.47 | 711.38 |
| flat_merge_fetch (ms) | 681.35 | 592.54 |
| flat_merge_init (ms) | 10.84 | 11.47 |
| flat_dedup (ms) | 59.51 | 58.27 |
| prepare_unique_series (count) | 5,120.00 | 5,120.00 |
| blocks (count) | 30,720.00 | 30,720.00 |
| decoded_rows (count) | 3,184,640.00 | 3,184,640.00 |
| sample_payload_rows (count) | 3,184,640.00 | 3,184,640.00 |
| ipc_group_read (count) | 4.00 | 4.00 |
| ipc_flat_batches (count) | 9.00 | 9.00 |
| payload_reads (count) | 4.00 | 4.00 |
| dense_compressed_payloads (count) | — | 30,720.00 |
| flat_merge_buffered_run_rows (count) | 2,550,389.00 | 2,550,389.00 |
| flat_merge_fetch_by_batch_calls (count) | 5,165.00 | 5,165.00 |
| flat_merge_fetch_by_row_calls (count) | 56,230.00 | 56,230.00 |
| fetched (bytes) | 204,387.00 | 204,387.00 |
| ipc_group_read (bytes) | 288,743.00 | 288,743.00 |
| ipc_storage_fetched (bytes) | 288,743.00 | 288,743.00 |
| dense_decompressed_payload (bytes) | — | 22,650,880.00 |
