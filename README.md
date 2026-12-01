# Narthex query benchmark evidence

This branch records the K8s query replay from o11ybench #357. The code under test is on `poc/narthex-scan-performance`. The tables cover the fully indexed mixed-layout database with buffered ordered merge runs through code commit `e347a2e`.
- [Final nightly query replay and profiles](final-replay/README.md)
- [Segmented float rate evaluator experiment](segmented-range-findings.md)
- [Batched rate results and aligned instant selector](native-float-query-probes.md)

- [All 12 query latencies](query-latencies.md)
- [Merge and dedup costs before run buffering](merge-baseline-stages.md)
- [Merge costs with and without run buffering](buffered-merge-stages.md)
- [CPU profile shares after run buffering](buffered-cpu-shares.md)
- [VictoriaMetrics CPU profiles and GreptimeDB operator timings](vm-cpu-comparison.md)
- [Arrow merge and dedup microbenchmarks](arrow-merge-microbench.md)
- [Whole-batch passthrough HTTP comparison](merge-disjoint-findings.md)
- [Warm dense decoder CPU breakdown](remaining-dense-decode-cpu.md)
- [Dense SST timestamp overlap inventory](dense-cross-sst-intervals.md)
- [Dense metadata leaf selection microbenchmark](leaf-selection-microbench.md)
- [Sample rows read by each engine](scan-volume.md)
- [IPC byte cache trials](ipc-byte-cache-trials.md)
- [IPC range cache on small indexed queries](ipc-indexed-small-findings.md)

## Method

The three engines use the same 252.6-million-row K8s prefix. The Narthex database contains 800,000 additional replayed rows to cover sparse IPC alongside dense per-series blocks. All 12 Narthex output digests match the dense-only control. The buffered-run replay matches the fully indexed Narthex control exactly. Labels and evaluation timestamps match across engines.

The optimized GreptimeDB executable was built with `--bin greptime --profile nightly --features servers/dashboard,mito2/test`. Each benchmark process had a 6 GiB memory limit and zero swap. Cold means the first query after restarting the process with the OS filesystem cache retained. Warm mean and percentiles use ten requests after two warmups. The empirical p95 is the highest of the ten measurements.

VictoriaMetrics ran with `-search.disableCache`. GreptimeDB selector-result caching was disabled, and only the Parquet cache-on arm used a 512 MB range-result cache. Narthex retained its normal immutable storage caches. Its optional IPC byte cache and dense-page borrowing were off for the all-query replay.

The merge-stage timings accumulate across scan tasks. The Arrow operator microbenchmarks use synthetic inputs shaped like the retained SSTs and compare ordered row digests.

[Benchmark discussion and scan-stage details](https://github.com/GreptimeTeam/o11ybench/issues/357#issuecomment-7300229292)
