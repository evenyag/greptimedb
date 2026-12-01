# Counter reset cursor in batched PromQL rate

Source commit ac1198d. The optimized probe compares the baseline and candidate kernels over 611 consecutive mock windows. Output is checked bit-for-bit against the baseline. The separate unit test compares the candidate to the scalar kernel on irregular windows and checks exact reset boundaries. The benchmark does not include storage, query planning, or network time.

| Reset count | Baseline µs/batch | Cursor µs/batch | Speedup |
|---|---:|---:|---:|
| 0 | 5.85 | 4.02 | 1.45× |
| 12 | 12.07 | 5.29 | 2.28× |
| 71 | 21.75 | 5.99 | 3.63× |
| 320 | 27.87 | 9.26 | 3.01× |
