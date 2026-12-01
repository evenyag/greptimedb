# Direct keyed dense input to flat merge

Optimized, single-threaded production Mito SST probe at `dc33542`, plus the
enclosed probe hooks. Both arms use the same raw output path, winner tree,
file inventory, original per-row sequence fixture and prefetch settings. The
candidate sends the dense reader's key and columns directly into merge,
skipping construction of the intermediate Arrow dictionary. IPC pages keep
the same representation. The timer starts before building the reader and
ends after draining all output. Each median uses ten timed runs with the
order control, candidate, candidate, control in blocks of five.

| Metric table | Output rows | Output series | Control median (ms) | Direct input median (ms) | Change |
|---|---:|---:|---:|---:|---:|
| 1036 | 3,184,640 | 5,120 | 275.59 | 256.21 | −7.0% |
| 1126 | 6,359,040 | 10,240 | 543.84 | 489.80 | −9.9% |

Output digests matched for primary keys, timestamps, exact value bits, nulls
and series closure. A mixed dictionary and dense input check also passed,
including suppression of an older value by a newer tombstone and correct
series completion at the batch boundary. The scans cover complete metric
tables from the fixture. Selector planning, PromQL and HTTP are outside the
probe.
