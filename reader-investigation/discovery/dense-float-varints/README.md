# Seven-byte dense float XOR decoder

In 30,720 retained Q05 frames, seven-byte deltas accounted for 90.7% of the XOR varints. The portable fast path reads the prefix as one word, checks its continuation bits, then packs the seven payload groups. Other widths use the scalar reader.

The production decoder matched the scalar decoder on 660 generated frames and rejected truncated frames and trailing bytes. Retained-frame verification matched every value bit.

| Retained frames | Scalar median | Refined guard median |
|---|---:|---:|
| Q05, 3.18M rows | 14.39 ms | 12.58 ms |
| Table 1037, predominantly eight-byte deltas | 2.04 ms | 1.95 ms |
| Table 1040 | 4.15 ms | 3.47 ms |

Codec timings exclude decompression. The first guard admitted more eight-byte-heavy blocks and was slower on table 1037 in repeated codec runs. The refined guard sends those blocks directly to the scalar loop.

The first guard was also tested with the optimized Mito scan-and-merge harness. It reduced median latency from 207.30 to 205.36 ms on table 1036 and from 414.59 to 410.65 ms on table 1126. Counts and exact digests matched. The refined guard has codec-level evidence.

[Initial fast path](https://github.com/evenyag/greptimedb/commit/c2719ba) · [Refined guard](https://github.com/evenyag/greptimedb/commit/7a3bf37)

Adding the refined guard to the adjacent-range coalescing build preserved exact outputs. The paired scan-and-merge medians were 196.56 to 196.28 ms on table 1036 and 383.71 to 389.43 ms on table 1126. The next server comparison uses coalescing alone.
