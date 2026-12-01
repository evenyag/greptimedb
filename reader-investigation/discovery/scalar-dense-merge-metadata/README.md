# Scalar sequence and operation in dense merge

An optimized standalone Rust probe compares two decoded blocks represented as
Arrow record batches with materialized sequence arrays and shared constant
operation buffers, as in the current storage reader, against
typed buffers with scalar sequence and operation. The same two-way merge
processes winners in ascending timestamp and descending sequence order. Every
timed iteration checks the exact timestamp and value digest and emitted row
count. Each pair is timed twice per arm in opposite orders, with 60,000
iterations per timing. The payload is synthetic. Block lengths are based on
the previous dense Arrow wrapper probe.

| Overlap | Rows per block | Arrow ns per pair | Scalar ns per pair |
|---|---:|---:|---:|
| None | 27 | 753.8 | 147.6 |
| None | 103 | 1147.7 | 519.1 |
| None | 169 | 1450.5 | 771.2 |
| One boundary tie | 27 | 875.1 | 249.4 |
| One boundary tie | 103 | 1213.1 | 513.9 |
| One boundary tie | 169 | 1573.6 | 829.5 |
| Full overlap, winning deletes | 27 | 937.9 | 508.6 |
| Full overlap, winning deletes | 103 | 1773.7 | 1860.5 |
| Full overlap, winning deletes | 169 | 2598.1 | 2634.8 |

The probe isolates representation and a row-wise merge. It excludes I/O,
codec work, Arrow output construction, memory reservation, and the production
merge's contiguous-run copy. It supports a production prototype for
nonoverlapping and lightly overlapping constant put blocks. The heavily
overlapping case needs a fallback or a measured implementation.

## Eligibility on retained SSTs

The descriptor audit checked dense blocks from the six retained rewritten L1
SSTs in the original constant-sequence fixture, before the shuffled float
rewrite. It decoded metadata pages and inspected the stored operation byte.
Both tables qualified under a conservative gate requiring a constant sequence,
uniform Put, a null-free float, and linear strictly increasing timestamps
(or one point).

| Metric table | Eligible blocks / examined | Eligible rows |
|---|---:|---:|
| 1036 | 30,720 / 30,720 | 3,184,640 |
| 1126 | 61,440 / 61,440 | 6,359,040 |

This is a descriptor count. It says how often a reader could take the path on
these tables, independent of cross-SST overlaps, reader correctness, and
end-to-end timings.

## Retained SST scan and merge

The optimized Mito harness on `76a71d5` reads the same files and input rows
in both arms, in alternating order. The recorded digest covers exact keys,
timestamps, float bits and series completion. Requested read bytes matched.
All eligible blocks took the scalar path in the constant-sequence fixture.

| Table | Rows | Arrow warm median | Scalar warm median | Change |
|---|---:|---:|---:|---:|
| 1036 | 3,184,640 | 192.16 ms | 175.93 ms | −8.45% |
| 1126 | 6,359,040 | 386.95 ms | 344.54 ms | −10.96% |

The original row-sequence fixture had no eligible blocks and exact outputs
matched. Its observed differences were −0.30% and −1.61%. These cases test
the fallback, not scalar merge acceleration.

[Constant sequence stages and timings](retained-summary.md) ·
[Preserved sequence stages and timings](original-summary.md).
The harness runs storage scan and merge on one worker. It has no PromQL or HTTP.
