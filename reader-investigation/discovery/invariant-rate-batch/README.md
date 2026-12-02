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
