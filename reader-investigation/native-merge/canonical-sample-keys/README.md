# Reuse exact keys from the sample selection

Apply the enclosed patch to `dc33542`; use the file inventory from the
[direct dense input probe](../flat-raw-input). Both arms use direct dense
input and raw merge output with the original per-row sequence setting. The
candidate lets matching dense blocks reuse the exact-key bytes held by the
shared request selection. The stored full key is still read and checked, so
coarse TSID matches cannot pick a different key. The comparator can then skip
byte comparison when key pointers and lengths match.

The probe gathers each metric table's keys ahead of the timer, reuses one
selection across files, and scans the entire metric table. Timing includes
opening the sample readers, reading the selected data, merging and draining
raw output. Each median uses ten optimized, single-worker repetitions across
two processes per arm. The order is control, candidate, candidate, control.

| Metric table | Selected keys | Rows | Control median (ms) | Reused keys median (ms) | Change |
|---|---:|---:|---:|---:|---:|
| 1036 | 5,120 | 3,184,640 | 255.97 | 245.60 | −4.0% |
| 1126 | 10,240 | 6,359,040 | 506.93 | 489.64 | −3.4% |

All four output digests for each metric matched, including exact values,
timestamps, keys, nulls and series finality. This measures sample scan and
merge after selection. The server replay separately measures request planning,
selection, execution and HTTP.
