# Read series index files two at a time

The optimized probe uses production readers for the three existing index
files and the same order and exact-key construction as the
[discovery dedup probe](../whole-batch-dedup). The candidate uses two
Tokio tasks concurrently and consumes results in input order. Both arms
use the same four-worker runtime. The median is over 20 warm filesystem
runs per arm, timed from opening the index files through reading their
batches. Candidate construction is outside the timer and produced
identical exact key digests.

| Metric table | Exact keys | Sequential (ms) | Two in flight (ms) | Change |
|---|---:|---:|---:|---:|
| 1036 | 5,120 | 20.58 | 15.06 | −26.8% |
| 1126 | 10,240 | 38.67 | 29.06 | −24.8% |

The standalone reader probe opens each file without the server's persistent
metadata cache and materializes its selected batches. An integrated version
would need bounded batch buffering and query cancellation before a server
comparison.

## One decoded batch ahead

A follow-up opens all three readers before timing and overlaps only the
first batch from the next input. After consuming the current reader, it
receives that batch and resumes reading sequentially. Exact output digests
matched. Each median is from 20 runs per arm on the same four-worker runtime.

| Metric table | Sequential (ms) | One-batch lookahead (ms) | Change |
|---|---:|---:|---:|
| 1036 | 18.56 | 15.12 | −18.5% |
| 1126 | 35.54 | 29.89 | −15.9% |

The server experiment at `ddbb64a` uses the same first-batch strategy and
preserves ordered fallback when an index fails. This probe does not measure
the server scheduler or whole-query latency.
