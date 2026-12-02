# Q03 follow-up

Q03 uses an instant selector over container memory followed by max and sum.
It does not exercise the rate kernel. The earlier full replay showed
107.75 → 112.22 ms warm and the repeat showed 108.17 → 111.05 ms.
The separately measured 20-request cgroup trials went the other way.

| Measurement per warm request | Control | Steady rate |
|---|---:|---:|
| Wall ms | 111.84 | 109.13 |
| Cgroup CPU ms | 246.50 | 245.85 |
| Other sample reader CPU ms | 57.32 | 59.99 |
| Framing and repartition CPU ms | 53.60 | 48.57 |
| Dense sample codec CPU ms | 27.90 | 30.19 |
| Rate batch flamegraph samples | 0 | 0 |

The last two CPU categories and the other sample reader use exclusive
flamegraph shares scaled to cgroup CPU per request. This follow-up found no
CPU increase or activation of the new kernel, so the wall difference remains
unattributed. It does not invalidate the reported slower timings from the
two-order trials.
