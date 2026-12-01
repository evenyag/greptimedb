# Server replay with the typed scan and scalar put merge

The control is `99c87e8`. The candidate is `ca70bf7` from
`poc/narthex-scan-fast-path-replay`. All five Narthex arms matched the exact
output digests for the twelve benchmark queries. Each latency arm ran in
two orders, with two first requests and 20 warm samples per query.
Parquet range caching was enabled. VictoriaMetrics result caching and
the Narthex selector, range and decoded float caches were disabled.
The two reference engines were refreshed on the same host after the
Narthex replay.

| Comparison | Warm geometric-mean change |
|---|---:|
| Varint candidate over baseline | −2.20% |
| Typed scan over varint candidate | −3.64% |
| Scalar merge over typed scan | −3.16% |
| Combined original-file candidate over baseline | −8.74% |
| Rewritten files over combined original-file candidate | +3.09% |

The combined original-file arm used 0.712× Parquet's warm latency on
geometric mean and was faster on seven queries. Q09 is a large Parquet
outlier. The same candidate used 2.628× VictoriaMetrics' warm latency
and was slower on all twelve queries. The rewritten dense files use
5.77% fewer bytes across six SSTs. Keep that storage result separate
from the later read comparison after the legacy varint fix.

The following links contain the complete latency and stage tables and
the pinned reproducible inputs.

- [Current latency, CPU and storage stages](summary.md)
- [Earlier reference timings](earlier-references.md)
- [Binary and source pins](scan-fast-path-server-build.pin)
- [Varint assembly check](scan-fast-path-legacy-varint.log)

Detailed scan subtimers were used for the first and warm stage tables.
The flamegraphs and cgroup CPU batches used subtimers disabled.

| Warm request | Baseline anonymous memory | Combined original-file anonymous memory | Baseline cgroup peak | Combined original-file cgroup peak |
|---|---:|---:|---:|---:|
| Q03 | 174.2 MiB | 174.3 MiB | 207.9 MiB | 201.6 MiB |
| Q11 | 236.0 MiB | 222.4 MiB | 253.5 MiB | 257.2 MiB |

Memory figures are snapshots from the separate warm CPU batches and
include the running server. Reproduce the report from the archived
inputs with `python3 summarize-scan-fast-path-server.py --fresh-refs`.
