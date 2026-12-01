# Scalar sequence and operation in dense merge

An optimized standalone Rust probe compares two decoded blocks represented as
Arrow record batches with materialized sequence and operation arrays against
typed buffers with scalar sequence and operation. The same two-way merge
processes winners in ascending timestamp and descending sequence order. Every
timed iteration checks the exact timestamp and value digest and emitted row
count. Each pair is timed twice per arm in opposite orders, with 60,000
iterations per timing. The payload is synthetic. Block lengths are based on
the previous dense Arrow wrapper probe.

| Overlap | Rows per block | Arrow ns per pair | Scalar ns per pair |
|---|---:|---:|---:|
| None | 27 | 723.4 | 159.9 |
| None | 103 | 1122.6 | 501.5 |
| None | 169 | 1548.4 | 867.3 |
| One boundary tie | 27 | 744.5 | 181.6 |
| One boundary tie | 103 | 1135.6 | 519.1 |
| One boundary tie | 169 | 1555.2 | 809.7 |
| Full overlap, winning deletes | 27 | 898.8 | 508.4 |
| Full overlap, winning deletes | 103 | 1823.2 | 1922.2 |
| Full overlap, winning deletes | 169 | 2857.0 | 2905.2 |

The probe isolates representation and a row-wise merge. It excludes I/O,
codec work, Arrow output construction, memory reservation, and the production
merge's contiguous-run copy. It supports a production prototype for
nonoverlapping and lightly overlapping constant put blocks. The heavily
overlapping case needs a fallback or a measured implementation.
