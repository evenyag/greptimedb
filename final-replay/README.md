# Final nightly mixed-layout query replay

The buffered-run configuration lowered warm mean latency by **3.7–14.6%** on all 12 queries versus the previous measured build. The geometric mean reduction was **9.1%**. Warm p95 increased on Q05, Q08, and Q12. VictoriaMetrics remained **3.25–7.48× faster** on warm mean, a **4.94×** geometric mean gap.

- [VictoriaMetrics, Parquet, and Narthex latency](latency.md)
- [Previous versus final Narthex build](previous-build.md)
- [Same-binary passthrough flag comparison](merge-flag.md)
- [Targeted IPC byte cache replay](ipc-cache.md)
- [Targeted query parallelism replay](parallelism.md)
- [Cold and warm scan stages](scan-stages.md)
- [Earlier scan stages for all 12 queries and index coverage](earlier-stage-breakdown.md)
- [Warm PromQL operator timings](warm-operator-timings.md)
- [Warm CPU shares](cpu-shares.md)
- Flamegraphs for [Q05](profiles/q05.svg), [Q09](profiles/q09.svg), and [Q11](profiles/q11.svg)
- [Per-query output digests](coverage-digests.json), [build verification](build-verification.txt), and [focused PromQL regression](promql-regression.txt)

The final source is code commit [7a6675d](https://github.com/evenyag/greptimedb/commit/7a6675d). The ECS applied the same changes with `git am`, giving the binary its own commit ID `dbb487daf96f7ae999e770459528bfdf0056f0fa`. Its Git tree matched the pushed source tree `6df968c6097e1c7af3d96675ba0c4c0518a3e0e8`. The build used `--bin greptime --profile nightly --features servers/dashboard,mito2/test`. The binary was copied over the private link and verified by SHA-256 and `--version`. The focused regression linked the final build's libraries.

Both configurations used the same six dense and four sparse IPC SSTs with full series-index coverage. The configurations shared the same binary hash and differed only in whether whole-batch passthrough was enabled. Each GreptimeDB process bound the benchmark port independently and ran with a 6 GiB memory limit and zero swap. VictoriaMetrics used `-search.disableCache`. Both Narthex result-cache settings were zero, and Parquet used a 512 MB range-result cache. The first request is after restart with the filesystem cache retained. Warm mean and percentiles use ten requests after two warmups. The empirical p95 is the highest warm observation.

Both final configurations matched the indexed Narthex control on all labels, evaluation timestamps, and value digests. The comparison with other engines checks labels and evaluation timestamps. The raw timing records and launch settings are in the subdirectories named for their benchmark arms. The preferred configuration is `merge-disjoint-indexed-runs`.
