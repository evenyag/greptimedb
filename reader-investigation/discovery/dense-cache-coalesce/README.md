# Coalescing adjacent sample column ranges before cache lookup

Retained SST metadata showed that read-ahead windows could pack 122,880 logical column ranges into 336 on table 1036 and 245,760 into 660 on table 1126. Exact adjacency required no extra payload bytes in either projection.

The optimized Mito paired replay used the same fixture and exact-key selection as the ordered-offset probe, with reverse arm order and 12 timed scans per table and arm. The candidate improved scan-and-merge from 206.65 to 196.65 ms on table 1036 and from 417.15 to 383.12 ms on table 1126. Every verification pass matched the control's exact key, timestamp, float, and series-completion digest.

The [separate stage capture](dense-cache-coalesce-stages-summary.md) measured identical requested and fetched bytes and page hits and misses. Payload fetch fell from 29.07 to 19.09 ms and from 58.89 to 39.33 ms. These trials recreate the reader and its caches per scan while retaining the host filesystem cache. They omit PromQL and HTTP.

[Candidate source](https://github.com/evenyag/greptimedb/commit/ea6daf4).

Two additional retained tables also matched the control digest. Median scan-and-merge latency fell from 170.44 to 166.13 ms on table 1037 and from 208.82 to 195.76 ms on table 1040. The same two optimized binaries ran both arm orders.
