merge-disjoint-indexed-storage-control cold request latencies (ms): 114.02
merge-disjoint-indexed-storage-fast cold request latencies (ms): 115.31
| Metric per request | merge-disjoint-indexed-storage-control | merge-disjoint-indexed-storage-fast |
|---|---:|---:|
| columnar_prepare_wall (ms) | 24.11 | 28.10 |
| columnar_prepare_discovery_wall (ms) | 19.43 | 22.54 |
| columnar_prepare_candidates (ms) | 3.39 | 4.14 |
| columnar_prepare_coverage (ms) | 0.41 | 0.43 |
| columnar_prepare_open_series (ms) | 0.26 | 0.27 |
| columnar_prepare_open_samples (ms) | 0.14 | 0.15 |
| columnar_metadata_wall (ms) | 16.76 | 53.93 |
| columnar_payload_fetch_wall (ms) | 13.53 | 13.36 |
| columnar_payload_cache_reserve (ms) | 1.31 | 1.19 |
| columnar_payload_cache_read (ms) | 8.57 | 8.72 |
| columnar_payload_cache_copy (ms) | 2.55 | 2.32 |
| ipc_group_range_wall (ms) | 71.21 | 67.86 |
| columnar_decode (ms) | 39.59 | 38.62 |
| columnar_sample_adapt (ms) | 11.05 | 11.06 |
| flat_merge (ms) | 221.38 | 203.35 |
| flat_merge_fetch (ms) | 102.15 | 102.31 |
| flat_merge_init (ms) | 87.47 | 83.93 |
| flat_dedup (ms) | 20.62 | 11.58 |
| prepare_unique_series (count) | 768.00 | 768.00 |
| blocks (count) | 4,608.00 | 4,608.00 |
| decoded_rows (count) | 477,184.00 | 477,184.00 |
| sample_payload_rows (count) | 477,184.00 | 477,184.00 |
| ipc_group_read (count) | 12.00 | 12.00 |
| ipc_flat_batches (count) | 22.00 | 22.00 |
| payload_reads (count) | 8.00 | 8.00 |
| flat_merge_buffered_run_rows (count) | 372,254.00 | 372,254.00 |
| flat_merge_fetch_by_batch_calls (count) | 878.00 | 878.00 |
| flat_merge_fetch_by_row_calls (count) | 8,228.00 | 8,228.00 |
| fetched (bytes) | 527,182.00 | 527,182.00 |
| ipc_group_read (bytes) | 771,178.00 | 771,178.00 |
| ipc_storage_fetched (bytes) | 771,178.00 | 771,178.00 |
