# Prepared raw merge query replay

Nightly GreptimeDB `0267fde` ran the 12 retained o11ybench Kubernetes queries
against the same mixed-layout Narthex fixture with constant sequences in all
dense SSTs. The three arms used one binary and the same cache configuration.
Narthex selector and range result caches were off. The engine references use
Parquet with its range cache and VictoriaMetrics with its result cache off.

The combined arm uses direct raw output, passes dense inputs without the
intermediate Arrow dictionary, and reuses exact-key bytes from the request.
The output-only arm isolates the first change in Q05 and Q11. All three
arms matched retained query output digests for all 12 queries. The routing
preflight confirmed 3,174,400 raw output rows for each representative query
in both raw arms, and direct dense input for the combined arm only.

- [Latency and percentiles](direct-raw-routed-query-summary.md)
- [Q05 and Q11 stage metrics](direct-raw-routed-stages.md)

First request means fresh server process with the host filesystem cache
retained. Latency means average over ten warm requests in each of two
opposite run orders for the paired control and combined arms. Stage metrics
come from separate warm requests with substages enabled and accumulate across
workers. They can overlap.

[CPU per request](direct-raw-routed-cpu.md) · [Q05 profile shares](direct-raw-routed-cpu-shares-q05.md) · [Q11 profile shares](direct-raw-routed-cpu-shares-q11.md)

The arm directories contain the SVG flamegraphs and raw CPU measurements.
The large Parquet time for Q09 has a strong effect on the suite geometric
mean. Excluding Q09, the combined arm is 1.07× the retained Parquet warm
latency. Six queries are faster than Parquet.
