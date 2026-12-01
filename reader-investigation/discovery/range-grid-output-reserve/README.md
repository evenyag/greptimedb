# Reserve present rows when assembling range output

Q11 on the optimized server spent roughly 20 CPU ms in
`GridSeriesBuilder::push_single_float_rows`. A standalone optimized
probe collected 611 grid positions in batches of up to 512 and checked
identical retained indices and values. It includes buffer growth and
pushes and omits grid validation, range evaluation, and Arrow output.

| Nonempty input | Incremental growth | Reserve input width | Count present then reserve |
|---:|---:|---:|---:|
| 100% | 2377 ns | 1507 ns | 1644 ns |
| 95% | 2315 ns | 1537 ns | 1549 ns |
| 25% | 1143 ns | 746 ns | 828 ns |

Reserving input width doubled output capacity in the sparse case.
Counting present rows avoids reserving for omitted points. Commit
`ab2a25b` counts only when the input batch could exhaust either output
buffer. The standalone probe always counts in that arm, so the recorded
timings are not exact production timings. The range release tests are
running, and the end-to-end effect remains unmeasured.
