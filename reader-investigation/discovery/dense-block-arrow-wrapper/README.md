# Arrow wrapping after dense block decode

The optimized probe reuses four already decoded primitive buffers. The Arrow arm makes four arrays and a record batch, computes its memory size, and downcasts to access the last row. The typed arm shares the same buffers and accesses that row directly. Results match exactly. Block sizes are 27, 103 and 169 rows.

The Arrow path took about 240–253 ns per block, and the typed path 23–24 ns. At the observed 30,720 blocks per Q11 request this is roughly 7 CPU ms of modeled work. The measured Q11 dense Arrow batch timer was 4.83 cumulative ms per warm request and the sample-adaptation timer 4.50 ms. The isolated benchmark does not represent decoding, merging, or end-to-end request time.
