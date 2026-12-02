| Query | Arm | Total CPU ms | Tag materialization closure CPU ms | Borrowed sizing CPU ms |
|---|---|---:|---:|---:|
| Q07 | range-dual | 20.28 | 0.04 | 0.00 |
| Q09 | range-dual | 119.61 | 1.50 | 0.00 |
| Q10 | range-dual | 369.05 | 3.98 | 0.00 |
| Q11 | range-dual | 500.33 | 7.71 | 0.00 |

The table uses the previous nightly's profiles. It attributes the named
closure and descendants once per sample. Inlined work can land elsewhere.
Several paths still need owned labels for output or label edits, so the
closure can remain visible after the accounting change.
