merge-disjoint-indexed-storage-control cold request latencies (ms): 538.02
merge-disjoint-indexed-storage-fast cold request latencies (ms): 504.49
| Metric per request | merge-disjoint-indexed-storage-control | merge-disjoint-indexed-storage-fast |
|---|---:|---:|
| columnar_prepare_wall (ms) | 29.85 | 30.86 |
| columnar_prepare_discovery_wall (ms) | 13.35 | 13.28 |
| columnar_prepare_candidates (ms) | 15.64 | 16.73 |
| columnar_prepare_coverage (ms) | 0.19 | 0.19 |
| columnar_prepare_open_series (ms) | 0.12 | 0.12 |
| columnar_prepare_open_samples (ms) | 0.07 | 0.07 |
| columnar_metadata_wall (ms) | 1.55 | 1.53 |
| columnar_payload_fetch_wall (ms) | 74.52 | 73.18 |
| columnar_payload_cache_reserve (ms) | 6.64 | 6.87 |
| columnar_payload_cache_read (ms) | 47.73 | 44.52 |
| columnar_payload_cache_copy (ms) | 13.79 | 13.60 |
| ipc_group_range_wall (ms) | 0.88 | 0.48 |
| columnar_decode (ms) | 399.58 | 400.15 |
| columnar_sample_adapt (ms) | 80.13 | 80.47 |
| flat_merge (ms) | 975.64 | 896.53 |
| flat_merge_fetch (ms) | 767.78 | 767.25 |
| flat_merge_init (ms) | 13.00 | 10.85 |
| flat_dedup (ms) | 145.91 | 67.24 |
| prepare_unique_series (count) | 5,120.00 | 5,120.00 |
| blocks (count) | 30,720.00 | 30,720.00 |
| decoded_rows (count) | 3,184,640.00 | 3,184,640.00 |
| sample_payload_rows (count) | 3,184,640.00 | 3,184,640.00 |
| ipc_group_read (count) | 4.00 | 4.00 |
| ipc_flat_batches (count) | 9.00 | 9.00 |
| payload_reads (count) | 4.00 | 4.00 |
| flat_merge_buffered_run_rows (count) | 2,550,389.00 | 2,550,389.00 |
| flat_merge_fetch_by_batch_calls (count) | 5,165.00 | 5,165.00 |
| flat_merge_fetch_by_row_calls (count) | 56,230.00 | 56,230.00 |
| fetched (bytes) | 204,387.00 | 204,387.00 |
| ipc_group_read (bytes) | 288,743.00 | 288,743.00 |
| ipc_storage_fetched (bytes) | 288,743.00 | 288,743.00 |
