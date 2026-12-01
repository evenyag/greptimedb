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
