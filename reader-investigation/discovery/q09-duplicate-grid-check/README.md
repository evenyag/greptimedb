# Q09 duplicate grid point detection

Candidate: d5b42f8. This optimized microbenchmark times only detection on the sorted 611-point axis, with no duplicate points. Each run times 50,000 series. The executable first checks matching return values on 12,800 generated sorted axes and group assignments.

```text
current 14858.14 ns per series
adjacent 255.83 ns per series
current 14870.99 ns per series
adjacent 203.24 ns per series
current 14886.45 ns per series
adjacent 207.57 ns per series
```
