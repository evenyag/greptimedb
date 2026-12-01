# Separate series framing from scheduler attribution

| Query | Framing and repartition | Remaining scheduler and blocking I/O |
|---|---:|---:|
| Q03 | 23.91% | 1.55% |
| Q11 | 18.72% | 0.47% |

Using the separately measured CPU totals, the refined framing/repartition bucket is about 69 CPU ms on Q03 and 110 CPU ms on Q11. The scheduler bucket is now approximately 4.5 and 2.8 CPU ms. These are inferred from sampled stacks, including allocations beneath series framing and repartition; they do not isolate encode and decode self time. The results supersede interpreting all of the older scheduler-labeled share as runtime overhead.
