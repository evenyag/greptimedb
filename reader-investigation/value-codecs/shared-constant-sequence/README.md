# Share constant sequence arrays within one sample reader

The candidate reuses the most recent constant sequence Arrow buffer in each
reader. The buffer is charged separately to the scan pool and can only be
reused after verifying the encoded constant. Both arms use raw dense input,
bulk output, a shared 512 MiB scan and merge pool, and identical SSTs. Each
median has ten timed single-worker runs. Exact key, timestamp, value, null,
and finality digests match within each fixture.

## Dense SSTs rewritten to file-constant sequences

| Metric table | Rows | Control median (ms) | Candidate median (ms) | Change |
|---|---:|---:|---:|---:|
| 1036 | 3,184,640 | 221.55 | 217.71 | -1.7% |
| 1126 | 6,359,040 | 440.91 | 438.55 | -0.5% |

## Original row sequences

| Metric table | Rows | Control median (ms) | Candidate median (ms) | Change |
|---|---:|---:|---:|---:|
| 1036 | 3,184,640 | 245.46 | 246.77 | +0.5% |
| 1126 | 6,359,040 | 482.04 | 485.28 | +0.7% |

The specialized buffer allocation changed scan time by 0.5–1.7% on the
rewritten files and by under 1% on the original files. These results do
not justify adding the state to the next server run.
