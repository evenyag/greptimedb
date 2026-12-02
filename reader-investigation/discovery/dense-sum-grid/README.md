# Compensated sum on contiguous float grids

After the steady-rate change, the generic FloatState::update accounted for
6.72% of sampled Q10 CPU and 5.80% of Q11 CPU. The dense sum candidate
at 5d60b47 selects a fixed-width state loop for null-free, single-field
grid spans. It uses the original Neumaier update and preserves sample
order, block admission, and sparse or histogram fallback.

| Samples | Grid block offset | Generic | Dense sum |
|---:|---:|---:|---:|
| 256 | 0 | 3.601 ns/sample | 1.573 ns/sample |
| 222 | 17 | 3.631 ns/sample | 1.586 ns/sample |
| 99 | 0 | 3.683 ns/sample | 1.592 ns/sample |

Medians of 11 alternating optimized trials with synthetic values.
The generic control receives its operator at runtime, as in the execution
path. The measured code excludes grouping, reservation, and scan work.
The optimized extracted regression passed for first samples, compensation,
signed zero, overflow, and NaN propagation. Server activation and latency
still need validation.
