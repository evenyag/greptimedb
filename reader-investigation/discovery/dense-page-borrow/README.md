# Borrowing cached dense sample pages

Both arms use the same verified nightly at `9c171c1`, SSTs, index cache, and prefetch. The candidate enables `MITO_BENCH_DENSE_BORROW_PAGES`. All 12 preflight outputs matched the existing exact labels, timestamps, and values. Q03, Q05, Q10, and Q11 were then timed in both arm orders, with 20 warm samples per query and arm.

Warm geometric-mean latency improved 0.8%. Q10 slowed by 0.9 ms. Warm anonymous memory rose by 5.9–7.5 MiB on three queries in separate CPU runs and fell by 3.1 MiB on Q10. Based on those results this optional flag stays disabled in the next paired server replay.

[Latency, CPU, and memory table](page-borrow-recheck-summary.md).
