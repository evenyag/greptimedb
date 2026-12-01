# Packed-delta production SST replay

Both arms rewrote the same 10-million-row L1 input with the optimized Mito writer. They used the same adaptive value codecs and retained row sequence semantics. The only writer flag difference was packed sequences. The table scan read 122,880 rows per request. A decoded Arrow digest matched exactly across both arms and process orders.

| Metric | Delta varint | Packed delta |
|---|---:|---:|
| SST bytes | 286,786,801 | 283,310,273 |
| Rewrite elapsed, one trial (s) | 5.84 | 7.41 |
| Warm scan median (ms) | 15.70 | 15.62 |

The packed codec reduced full SST size by 1.2%. The single paired rewrite was 27% slower and the measured warm scan was essentially flat. The narrower decode probe measured the codec in isolation. This test exercises open, selection, reads and Arrow decode on one retained SST. It does not exercise query planning, multi-file merge or compaction.
