# PromQL follow-up on the retained K8s replay

The [nightly build at `56dd1eb`](https://github.com/evenyag/greptimedb/commit/56dd1eb)
uses the earlier buffered Narthex scan path and adds bulk segmented rate
ingestion, batched range output, aligned instant selection, and regular-rate
window geometry reuse. All 12 queries matched the preceding Narthex output
digests. External engines matched labels and evaluation timestamps.

- [Latency change and remaining VM gap](latency-vs-buffered.md)
- [VictoriaMetrics, cache-on Parquet, and both Narthex builds](all-engines.md)
- [CPU per request](cpu-per-query.md) and [warm flamegraph shares](cpu-shares.md)
- Warm flamegraphs [Q05](profiles/q05.svg), [Q09](profiles/q09.svg), [Q11](profiles/q11.svg)

The published HTTP timing replay used an idle local benchmark host. An
earlier timing run overlapped a local Rust build and was set aside. The
CPU trials began after the local build completed, using 20 timed requests
after three warmups. Each cgroup reports the server's CPU. First-request
latency retains the filesystem cache and uses a fresh server process.
