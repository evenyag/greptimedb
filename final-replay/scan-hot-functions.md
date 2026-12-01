# Broad-scan hot functions

Inclusive shares from the verified buffered-run build's warm HTTP flamegraphs.
The rows are individual named functions and can overlap. The scan-stage wall
timers are separate and accumulate across scan tasks.

| Function | Q05 | Q11 |
|---|---:|---:|
| Zstd decompression stream | 9.09% | 8.52% |
| Null-free float decode | 4.54% | 4.25% |
| Number decode | 2.75% | 2.70% |
| Flat merge BatchBuilder::build_record_batch | 4.92% | 5.24% |
| Sample-to-flat adaptation | 2.41% | 2.76% |
| Visibility filtering | 1.65% | 2.04% |

Use retained dense SSTs to reproduce decode and adaptation costs before
changing layout. To evaluate merge changes, measure Arrow batch assembly and
dedup separately, and verify output fragment counts and HTTP latency. The
whole-batch experiment showed that saving merge work can shift CPU into the
downstream scan conversion path.
