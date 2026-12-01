# Lossless packed sequence deltas

A systematic sample took every 613th block from each dense part in the fully recoded fixture. It covered 3,984 blocks and 412,499 rows across six dense SSTs. All sampled blocks had at least nine distinct deltas. A constant-stride representation would have saved zero bytes on this sample.

A frame storing the first sequence, the smallest signed delta, one bit width, and packed unsigned residuals took an estimated 999,077 bytes versus 1,256,739 stored sequence bytes, a 20.5% reduction. Per-block widths were 17 bits for 129 blocks, 18 for 3,204, and 19 for 651. This estimate accounts for old on-disk compression and assumes the new frames use no compression. Extrapolating to the entire fixture suggests about 150 MiB saved out of 734 MiB of sequence data.

The optimized Rust probe compares the current three-byte delta fast path plus a variable-byte fallback with the frame decoder on the extracted payloads. All output sequences matched exactly. The median was 177 ns per block for the varint probe and 122 ns per block for the frame probe. Both reuse an output buffer. These decode timings exclude Zstd and allocations and do not measure the production SST reader.

Run the sampler with the dense data directory and a temporary output path for the extracted payloads. Compile the Rust probe with `rustc --edition 2024 -C opt-level=3` and pass it the extracted payload file.
