# Q03 legacy XOR cursor regression

The verified `a251532` binary's `Cursor::varint` contains zero direct
calls to `Cursor::u8`. The verified `99c87e8` binary contains ten direct
call sites in its unrolled decoder. The legacy files and their byte
representation are the same between these two arms. In Q03 the sampled
candidate stacks spent about 53 CPU ms in the out-of-line byte reader.
The rewritten float encoding bypasses this decoder for qualifying blocks.

Commit `9897893` uses a directly checked byte read and forces it to inline.
An optimized, isolated check ran the same extracted float decoder over
captured frames. It matched every value bit and several malformed frame
results. The control explicitly uses an out-of-line byte reader to reproduce
the call structure in the affected binary. The harness simplifies the error
type. Its timings exclude decompression and do not predict query latency.

| Captured frames | Out-of-line median | Inline median |
|---|---:|---:|
| Q05, 30,720 | 172.55 ms | 26.97 ms |
| Table 1037, 2,245 | 24.26 ms | 3.63 ms |
| Table 1040, 5,120 | 46.34 ms | 6.75 ms |

A pinned server replay on original SSTs is needed to measure the fix.
