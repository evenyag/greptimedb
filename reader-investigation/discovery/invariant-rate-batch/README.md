# Reuse rate geometry on a steady scrape grid

The candidate at 4063954 computes one extrapolation geometry for a batch
when the existing regular grid cursor confirms that both sample boundaries
move once per grid point and the field has no counter reset. Counter
zero-point correction still runs with the same arithmetic and operation
order. Clipped batches, resets and irregular grids use the current kernel.

The optimized extracted kernel produced bit-identical output at each
tested grid point. The 611-window steady inputs at three phase offsets
took 3.90–4.24 µs in the current kernel and 1.79–1.81 µs in the candidate.
The edge and reset modes exercised the fallback.

| Retained table | Series | Series with resets | Evaluation windows | Eligible windows |
|---|---:|---:|---:|---:|
| 1036 | 5,120 | 0 | 3,128,320 | 3,128,320 |
| 1126 | 10,240 | 0 | 6,256,640 | 6,256,640 |

The coverage probe used actual decoded values from the retained mixed-layout
fixture and the benchmark interval, 30-second step and 5-minute window.
Eligibility is computed by the probe and has yet to be measured in the server.
The throughput probe measures the rate kernel only, excluding cursor
construction, storage, aggregation and output.

## Bit parity and timing with retained values

The extracted production kernel also matched bit-for-bit across all
11,731,200 evaluation windows from three retained tables. The probe times
only the kernels and alternates their order by series. The samples come
from the retained table and are not restricted by the PromQL query's label
filters. The table names are from the benchmark information-schema capture.

| Table | Metric | Windows | Current kernel | Candidate kernel |
|---|---|---:|---:|---:|
| 1036 | container_network_receive_bytes_total | 3,128,320 | 20.915 ms | 9.861 ms |
| 1085 | kubelet_pleg_relist_duration_seconds_bucket | 2,346,240 | 17.215 ms | 7.446 ms |
| 1126 | rest_client_requests_total | 6,256,640 | 42.313 ms | 19.925 ms |

All the projected series in these tables were reset-free and qualified for
steady extrapolation over the benchmark interval. The focused regression
test at ec84aae also passed against the extracted kernel. It checks exact
scalar output on a shifted grid, including counter-zero correction, then
checks fallback with clipped windows and reset metadata. Server results
and the full crate test suite remain pending.

## Nightly query replay

The verified nightly at ec84aae ran on the same mixed-layout fixture as
the control at 9327024. The exact result digests matched for all 12 queries.
Both arms ran in both orders. Each query has 20 warm and two first-request
measurements. First requests start a fresh server with the filesystem cache
left in place. Narthex result and decoded float caches were disabled.
VictoriaMetrics ran with its result cache disabled, and Parquet ran with
its range cache enabled.

The all-query warm geometric mean is 0.994× control, 0.605× Parquet and
2.272× VictoriaMetrics. Q05, Q10 and Q11 improved 5.5%, 5.0% and 4.1% in
the main replay. The estimated Q11 rate kernel fell from 51.53 to 17.47 CPU
ms per request and total sampled workload CPU fell from 506.01 to 474.83 ms.
See the separate repeat table for Q03, Q05, Q06, Q10 and Q11. The latest
run has yet to reach VictoriaMetrics on any query's warm mean.
