# Frame-related CPU after the regular-grid changes

CPU milliseconds per warm request, estimated by scaling exclusive flamegraph
samples in the framing/repartition and native-frame categories. The split
uses named leaf symbols. Inlined work and generic callees can appear in
other columns, so this does not measure total encode/decode boundary cost.

| Query | Frame codec | Routing and handoff | Labels and allocation | Vector match | Other |
|---|---:|---:|---:|---:|---:|
| Q03 | 5.00 | 8.75 | 26.44 | 0.00 | 44.12 |
| Q07 | 0.13 | 0.05 | 0.88 | 0.02 | 2.95 |
| Q09 | 2.07 | 1.56 | 11.36 | 4.93 | 20.64 |
| Q10 | 7.67 | 8.06 | 21.26 | 0.00 | 31.26 |
| Q11 | 8.35 | 13.62 | 34.18 | 0.00 | 40.86 |

PromQL's local series handoff already covers RawSeriesSourceExec,
SeriesRepartitionExec, and eligible FusedSeriesExec outputs. MergeScanExec
is an ExecutionPlan whose region handler returns a record-batch stream.
Downstream repartition decodes that input when no typed child is available.
A typed transport for local MergeScan would therefore change the
region-handler and coordinator boundary. It would still need the framed
remote fallback and the existing ownership, order, and error semantics.
Use this table to size the work before changing interfaces. The two original
profile buckets include relational work such as Q09 vector matching and
cannot be used as the expected saving from dropping frame encoding.
