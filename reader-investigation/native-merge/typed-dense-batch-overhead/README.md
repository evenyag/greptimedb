# Arrow RecordBatch staging for dense raw merge

The optimized synthetic probe starts with existing 104-row buffers and
compares wrapping four arrays in a RecordBatch and downcasting them to
carrying their typed Arrow arrays directly. It verifies equal values for
all rows. Each arm has ten samples over 400,000 blocks each.

The median was 223.41 ns per block through RecordBatch and 111.80 ns
through typed arrays. At 30,720 dense blocks, the difference corresponds
to roughly 3.4 ms of single-core CPU time. This is an isolated allocation
and dispatch measurement. It excludes sample decoding, I/O and merging.
