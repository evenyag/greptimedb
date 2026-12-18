# Narthex bulk SST writes

[Results report](NARTHEX_BULK_WRITE_REPORT.md) · [Porting handoff](NARTHEX_BULK_WRITE_PORTING.md)

**Result** On 960,000 shuffled rows, writing the series and samples together took **77.3% less time**. The full frontend replay took **59.8% less time** and used 7.6% less peak RSS. It still takes 1.90× Parquet overall and 3.48× in the writer.

**Scope** All fixtures are synthetic, including metric names, label names and values. Treat the three similar windows as repeatability checks. Validate on a representative production sample before changing buffering defaults.

- [x] Replay shuffled input, compare Parquet, profile CPU and check memory, disk, skew and round trips.
- [x] Measure each portable writer change against its parent. No explicit SIMD or extra writer threads.
- [x] Link the upstream drafts and code commits. See the [porting guide](NARTHEX_BULK_WRITE_PORTING.md#upstream-drafts) for merge order.
- [x] Measure [ID-only samples in #11373](#id-only-samples-in-pr-11373) against the exact base.
- [x] Recheck [repeated IDs](#repeated-id-fix-in-pr-11373) with Binary and dictionary input after sharing runs and adding collision handling.
- [x] [Check the merged dictionary writer and benchmark collision handling](#collision-guard-and-upstream-recheck) with clean and conflicting rows.

## Upstream port

| Original step | Upstream PR | Source | Historical pair wall ms |
|---|---|---|---:|
| 1 · Block submission | [#11388](https://github.com/GreptimeTeam/greptimedb/pull/11388) | [689a44ea0](https://github.com/evenyag/greptimedb/commit/689a44ea05f51980a49a8f8b2acd23c02171511c) | 16,006 → 4,740 |
| 2 · Active tag budget | [#11387](https://github.com/GreptimeTeam/greptimedb/pull/11387) | [9afa457c1](https://github.com/evenyag/greptimedb/commit/9afa457c12adfffff7e77255564b3aed3ae103a0) | 4,740 → 3,103 |
| 3 · Active builders | [#11387](https://github.com/GreptimeTeam/greptimedb/pull/11387) | [7bfd46320](https://github.com/evenyag/greptimedb/commit/7bfd46320646493f2bb20655b1466c1564807fc1) | 3,103 → 2,659 |
| 4 · Dictionary ranges | [#11389](https://github.com/GreptimeTeam/greptimedb/pull/11389) | [012daca23](https://github.com/evenyag/greptimedb/commit/012daca23305a4d6d4ba8e0b017325247d26d874) | 2,659 → 2,305 |
| 5 · Label ordinals | [#11192](https://github.com/GreptimeTeam/greptimedb/pull/11192) | [bddf70ff1](https://github.com/evenyag/greptimedb/commit/bddf70ff10af4a3406991742676f40ce77111017) | 2,305 → 2,032 |
| 6 · Compressor reuse | [#11354](https://github.com/GreptimeTeam/greptimedb/pull/11354) | [433958051](https://github.com/GreptimeTeam/greptimedb/commit/433958051eda928c71ff670c4fd841ddccda77c4) through [d8a58f415](https://github.com/GreptimeTeam/greptimedb/commit/d8a58f41558c0687ed5eaaf2214089b939647850) | 2,032 → 1,810 for the original local variant |
| Queue capacity trim | [#11388](https://github.com/GreptimeTeam/greptimedb/pull/11388) | [4b8f0281c](https://github.com/evenyag/greptimedb/commit/4b8f0281c4d47b15a35a39051b74e24c3769a9cb) | Memory safeguard measured with the combined port |

The times above are cumulative measurements of the original patches. No standalone PR speedups are inferred.

**Combined port replay** On synthetic window A, the four writer drafts with [#11354](https://github.com/GreptimeTeam/greptimedb/pull/11354) took **1,760 ms wall and 1,758 ms CPU** versus 470 ms wall for Parquet (3.74×). Extra heap was **105.3 MiB**, down 69.7 MiB from the earlier compressor adaptation. Median pair RSS was 398.8 MiB. The sample and series outputs were 58,867,757 and 26,639,493 bytes. The standalone runner used the ported writer files with the original benchmark dependencies, two warmups and nine timed writes. Heap profiling ran separately. The pair took 1,775 ms and 1,733 ms on windows B and C. All three windows passed exact read-back checks. These similar windows measure repeatability. Frontend figures come from the original experiment.

**Port validation** Formatting and Clippy passed for the combined mito2 changes, including tests. An isolated runner passed 53 identity, columnar and merge checks with the matching partition reader and merge path and a 32 MiB test thread stack. The full workspace suite was skipped.

## Collision guard and upstream recheck

The [#11389 merge](https://github.com/GreptimeTeam/greptimedb/commit/3ff94c1ceba0be7b039fb848c43999a076dbb52b) changed dictionary encoding. Compare its full-key writer with the local clean merge of [#11373 at bb2031b31](https://github.com/evenyag/greptimedb/commit/bb2031b315c0b12335b153e383a2fa53732dc315) and that upstream commit. The later [PromQL memory fix](https://github.com/evenyag/greptimedb/commit/46ca38fafe73320e58377724103e311e70141d60) does not enter the timed writer.

Both builds used the same release settings, one pinned core and the paired writer. Two warmups and five timed writes per pass, both orders, median of ten. CPU and elapsed times in ms. Heap was measured separately. Sample bytes still fell 43.0–43.3% on A/B/C and series files stayed the same size. Each synthetic window has 960,000 rows. The repeated cases hold 60,000 series and eight tags fixed.

| Input | Wall, full → ID | CPU, full → ID | Wall change | Peak extra heap MiB, full → ID |
| --- | ---: | ---: | ---: | ---: |
| 8 Binary | 116.62 → 95.04 | 116.62 → 95.03 | -18.5% | 17.4 → 17.28 |
| 8 dictionary | 101.15 → 68.33 | 101.15 → 68.33 | -32.4% | 9.26 → 9.09 |
| 16 Binary | 246.25 → 228.25 | 246.26 → 228.16 | -7.3% | 20.45 → 14.0 |
| 16 dictionary | 242.76 → 179.8 | 242.75 → 179.7 | -25.9% | 12.5 → 10.82 |
| 32 Binary | 485.08 → 435.06 | 485.0 → 434.84 | -10.3% | 13.5 → 13.99 |
| 32 dictionary | 462.93 → 351.28 | 462.88 → 351.14 | -24.1% | 11.09 → 9.53 |
| A | 1902.89 → 1535.09 | 1902.35 → 1534.98 | -19.3% | 105.18 → 80.88 |
| B | 1900.75 → 1500.86 | 1900.7 → 1500.32 | -21.0% | 105.15 → 80.84 |
| C | 1889.44 → 1490.64 | 1889.11 → 1490.3 | -21.1% | 105.15 → 80.84 |

### Checking order within ID runs

The guard in the PR checks IDs only when time decreases or the sequence increases at equal time. The alternative uses the writer’s existing ID boundaries. It checks within each run and across a page or batch split, then filters and retries the unwritten remainder on the first violation. This can save prefix reads at series boundaries but adds work when a run is already ordered or needs a retry.

For each affected series, append one extra row with different labels, the same table and TSID, and the series’ first timestamp. The extra row must be dropped. Compare the first write with a separately generated clean reference, including sample values, timestamps, IDs, labels and row counts. The two prototypes matched the expected rows and the current writer’s file sizes. The rates below are synthetic stress fixtures. Production collision frequency is unknown. Negative changes indicate lower elapsed time. Each prototype has its own interleaved control, so compare within each row.

| Input | Affected IDs | Current → run check, ms | Wall change | Extra heap MiB, both |
| --- | --- | ---: | ---: | ---: |
| 2 Binary | none | 61.22 → 55.74 | -8.95% | 9.28 |
| 4 Binary | none | 73.25 → 66.07 | -9.8% | 9.28 |
| 6 Binary | none | 80.94 → 71.67 | -11.45% | 17.28 |
| 8 Binary | none | 90.75 → 81.32 | -10.39% | 17.28 |
| 8 dictionary | none | 66.81 → 61.8 | -7.5% | 9.09 |
| 16 Binary | none | 212.28 → 213.65 | 0.65% | 14.0 |
| 16 dictionary | none | 170.5 → 171.6 | 0.65% | 10.82 |
| 32 Binary | none | 414.94 → 419.64 | 1.13% | 13.99 |
| 32 dictionary | none | 337.64 → 344.03 | 1.89% | 9.53 |
| A | none | 1554.72 → 1493.64 | -3.93% | 80.88 |
| 6 Binary | 1% | 91.44 → 88.0 | -3.76% | 32.91 |
| 6 dictionary | 1% | 65.16 → 63.2 | -3.01% | 11.95 |
| 16 Binary | 1% | 235.08 → 240.2 | 2.18% | 37.72 |
| 16 dictionary | 1% | 171.73 → 180.33 | 5.01% | 13.65 |
| 6 Binary | all | 96.6 → 96.19 | -0.42% | 37.58 |
| 6 dictionary | all | 69.5 → 68.7 | -1.15% | 11.55 |
| 16 Binary | all | 250.97 → 263.43 | 4.96% | 36.34 |
| 16 dictionary | all | 182.15 → 190.23 | 4.44% | 13.39 |

Reversing the starting writer reproduced the eight-point IPC gain (Binary 89.9 → 79.0 ms, dictionary 67.2 → 61.2 ms). At 16 and 32 points, series blocks slowed down. Only six- and eight-point Binary IPC crossed 10% in the main comparison. The prototype stays out of the PR because gains are narrower than the original regression and the retry path slows longer runs.

### Reusing Binary key bytes on the collision path

Instead of copying retained Binary values, one prototype builds a UInt32 dictionary referencing the original key array and filters the remaining columns as usual. Dictionary inputs already reuse their backing buffers. This trades a temporary change of key representation for lower peak memory on affected batches.

| Binary input | Affected IDs | Current → reuse, ms | Wall change | Extra heap MiB, current → reuse |
| --- | --- | ---: | ---: | ---: |
| 6 Binary | 1 of 60,000 | 84.49 → 82.13 | -2.79% | 32.85 → 17.28 |
| 6 Binary | 1% | 88.31 → 85.13 | -3.6% | 32.91 → 18.76 |
| 6 Binary | all | 96.26 → 92.0 | -4.43% | 37.58 → 19.83 |
| 8 Binary | none | 88.82 → 88.83 | 0.01% | 17.28 → 17.28 |
| 16 Binary | 1 of 60,000 | 214.25 → 220.52 | 2.93% | 34.56 → 14.0 |
| 16 Binary | 1% | 233.39 → 229.93 | -1.48% | 37.72 → 16.94 |
| 16 Binary | all | 240.98 → 238.95 | -0.84% | 36.34 → 16.8 |
| 16 Binary | none | 209.07 → 217.91 | 4.23% | 14.0 → 14.0 |
| A | none | 1527.91 → 1538.53 | 0.7% | 80.88 → 80.88 |

The allocation savings are real on batches with rejected Binary rows. The elapsed-time gain fell short of the 10% speed threshold. Keep this as a memory option if rejected rows show up in production. Neither prototype adds threads or explicit SIMD.

## Repeated ID fix in PR 11373

[#11373](https://github.com/GreptimeTeam/greptimedb/pull/11373) removes the repeated-key regression. The table shows **wall / CPU ms** for writing both files to an in-memory object store. Negative percentages mean less wall time. Compare columns within this table. The older results below use different writer code and a different series count at 8 and 32 points.

- Full key and ID before use matched writer sources with [#11387](https://github.com/GreptimeTeam/greptimedb/commit/46545f891f5816f06e0465ffea87ac3bcd6f21f3) and without #11389. The ID baseline includes the conflict resolution in [ee5a7e3b0](https://github.com/evenyag/greptimedb/commit/ee5a7e3b0037993dd3b38702d3a71bd43aea3822). The release harness overlays writer sources on fixed dependencies. The read-side merge [53811438c](https://github.com/evenyag/greptimedb/commit/53811438cedad5b7906440934b8ee031ca6bf156) does not change the writer.
- [de83dbcbd](https://github.com/evenyag/greptimedb/commit/de83dbcbd9c2c22cd14caec70e1f4ad465625acc) shares ID runs for series statistics, sample encoding and series counts. Only new series decode labels. Binary still reads prefixes to identify boundaries. Dictionary runs skip repeated dictionary indices. At 16 points, Binary fell from 338.0 to 231.7 ms and dictionary from 257.8 to 187.5 ms.
- [d3c7356ff](https://github.com/evenyag/greptimedb/commit/d3c7356ff3b0af6756efa4aa937e7b0000a4322d) adds the collision guard. The first label set wins. Skip rows with decreasing time or increasing sequence at equal time in the same ID. Ordered values can mix across label sets. No full key comparison distinguishes a collision from unsorted input. Only batches that lose rows allocate a filter. No collisions were injected into the timing fixtures.
- Coverage [bad41b6ce](https://github.com/evenyag/greptimedb/commit/bad41b6ceba9e2f62ed084aa6d4c5cd887d79816), query tests [ba3a8f64c](https://github.com/evenyag/greptimedb/commit/ba3a8f64c65ffd2c044254b248a97c3279507f44) and compaction [884703f13](https://github.com/evenyag/greptimedb/commit/884703f13c87276cf497c9c29ed0b76de1a6c306) with [c79631904](https://github.com/evenyag/greptimedb/commit/c7963190479705eb1e15c355c79e2852e30258d2) are correctness changes outside the timed path. [e94751e81](https://github.com/evenyag/greptimedb/commit/e94751e8103dc4cd32222da6e00db89e4d12f71c) gates the standalone test entrypoints. [bb2031b31](https://github.com/evenyag/greptimedb/commit/bb2031b315c0b12335b153e383a2fa53732dc315) retains the parent index when an empty partition rebuild would leave local samples uncovered.

| Points and input | Full key | ID before | Shared runs | With guard | vs full key | vs ID before | Extra heap MiB, full → guarded |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 Binary | 134.2 / 134.2 | 161.6 / 161.4 | 89.5 / 89.5 | 95.9 / 95.8 | -28.5% | -40.6% | 17.44 → 17.28 |
| 8 dictionary | 111.4 / 111.4 | 108.2 / 108.2 | 72.3 / 72.3 | 76.3 / 76.3 | -31.5% | -29.5% | 9.31 → 9.13 |
| 16 Binary | 251.6 / 251.6 | 338.0 / 338.0 | 231.7 / 231.7 | 232.0 / 232.0 | -7.8% | -31.4% | 20.50 → 14.05 |
| 16 dictionary | 241.3 / 241.3 | 257.8 / 257.8 | 187.5 / 187.5 | 191.7 / 191.6 | -20.6% | -25.7% | 12.54 → 10.87 |
| 32 Binary | 491.4 / 491.1 | 692.5 / 692.3 | 432.8 / 432.6 | 455.3 / 455.3 | -7.4% | -34.3% | 13.54 → 14.04 |
| 32 dictionary | 459.2 / 459.1 | 531.7 / 531.5 | 362.1 / 361.8 | 360.6 / 360.6 | -21.5% | -32.2% | 11.14 → 9.58 |
| A | 2,393.8 / 2,393.5 | 2,011.1 / 2,010.7 | 2,077.2 / 2,076.0 | 1,989.8 / 1,989.4 | -16.9% | -1.1% | 105.19 → 80.88 |
| B | 2,326.9 / 2,326.8 | 1,920.8 / 1,920.6 | 1,904.8 / 1,904.7 | 2,005.5 / 2,004.8 | -13.8% | +4.4% | 105.16 → 80.85 |
| C | 2,309.6 / 2,309.4 | 1,928.3 / 1,927.3 | 1,993.2 / 1,992.7 | 1,999.8 / 1,999.1 | -13.4% | +3.7% | 105.15 → 80.85 |

| Window | Sample bytes, full → guarded | Change | Series bytes, both | Combined change |
| --- | ---: | ---: | ---: | ---: |
| A | 58,867,757 → 33,580,368 | -43.0% | 26,639,493 | -29.6% |
| B | 59,211,086 → 33,580,295 | -43.3% | 26,605,486 | -29.9% |
| C | 59,219,010 → 33,580,319 | -43.3% | 26,604,319 | -29.9% |

**Single-point tradeoff** A second run interleaved the previous ID-only and final writers in both orders. Wall ms rose from 1,973 to 2,056 on A, 1,897 to 1,977 on B and 1,880 to 1,964 on C (+4.2–4.5%). The first table pools separately timed builds, so treat small changes cautiously. The guard and run sharing together favor repeated points. Compared with full keys the final writer still saved 13.4–16.9% across the three windows, with 364–368 MiB peak process RSS versus 380–386 MiB.

**Method** One pinned core, no added parallelism or architecture-specific code. For each variant and input, discard two warmups per pass and pool ten timed writes across two passes. Compare CPU with wall time and profile peak extra heap separately. Process RSS includes the fixture and readback. Check round trips outside timing. Inputs are sorted before timing. These numbers exclude sorting, network transfer and ingest publication.

The repeated cases use 60,000 series with eight tags at 8, 16 or 32 points, giving 480,000 to 1,920,000 rows. At eight points the writer selects IPC pages. Longer runs use series blocks. The three similar L0 windows use 960,000 rows each with synthetic names and values, sparse labels and a stable subset per metric. They provide limited evidence about production label cardinality, skew and batch size.

**Alternatives** On 16-point Binary input, grouping runs separately in both writers took 282.3 ms. Comparing raw fixed prefixes took 305 ms and was dropped. Counting directly in the sample writer got to 253.5 ms. Sharing the runs with index construction further reduced time on long Binary runs, though the dictionary case was faster with separate passes at 16 points (174.8 versus 187.5 ms). The final implementation uses one path for both key types.

## ID-only samples in PR 11373

Compare [base bd85fc8cb](https://github.com/GreptimeTeam/greptimedb/commit/bd85fc8cb557e60f7cdbf84e22e7fdd5b1fea3ae) with [#11373](https://github.com/GreptimeTeam/greptimedb/pull/11373) at [15eb3cc6f](https://github.com/GreptimeTeam/greptimedb/commit/15eb3cc6f1dff767f44954e4fbdfe92eef5f9f9f). Both include #11386 and exclude #11387 and #11389. These are separate measurements from the original port.

**Smaller files, workload-dependent CPU cost.** Sample files shrank 43.0–43.3% across the three similar L0 windows. Series byte counts stayed identical. The pair took 6.4–8.5% less wall time with comparable CPU savings. At 16 points per series with eight labels, wall time rose 21.6% and CPU time rose 21.5%. The regression reproduced in both orders. The [repeat measurement](#repeated-id-fix-in-pr-11373) covers the fix.

### Pair writer

Each cell runs from base to PR. Sizes are bytes reported by the pair writer. Positive time changes mean slower writes. Extra heap measures the maximum additional live allocation in a separate run. Peak RSS includes the fixture and read-back.

| Synthetic input | Wall ms | CPU ms | Sample bytes | Series bytes, both | Pair bytes | Peak RSS MiB | Extra heap MiB |
|---|---:|---:|---:|---:|---:|---:|---:|
| A | 4335.9 → 3966.9 (-8.5%) | 4335.4 → 3966.4 | 58,867,757 → 33,580,368 (-43.0%) | 33,638,415 | 92,506,172 → 67,218,783 (-27.3%) | 408.7 → 387.4 | 121.69 → 97.38 |
| B | 4228.3 → 3955.7 (-6.4%) | 4227.9 → 3954.9 | 59,211,086 → 33,580,295 (-43.3%) | 33,516,090 | 92,727,176 → 67,096,385 (-27.6%) | 407.9 → 398.7 | 121.60 → 97.29 |
| C | 4232.6 → 3914.5 (-7.5%) | 4232.2 → 3914.0 | 59,219,010 → 33,580,319 (-43.3%) | 33,508,328 | 92,727,338 → 67,088,647 (-27.6%) | 411.7 → 398.6 | 121.60 → 97.28 |
| 32 labels × 1 point | 610.4 → 555.4 (-9.0%) | 610.4 → 555.2 | 4,192,754 → 1,693,399 (-59.6%) | 5,457,973 | 9,650,727 → 7,151,372 (-25.9%) | 123.5 → 115.5 | 20.42 → 19.94 |
| 8 labels × 8 points | 213.2 → 226.9 (+6.4%) | 213.2 → 226.9 | 13,346,982 → 12,588,965 (-5.7%) | 1,431,660 | 14,778,642 → 14,020,625 (-5.1%) | 176.0 → 178.0 | 19.82 → 19.80 |
| 8 labels × 16 points | 340.2 → 413.5 (+21.6%) | 340.2 → 413.4 | 8,437,936 → 7,564,984 (-10.3%) | 1,431,660 | 9,869,596 → 8,996,644 (-8.8%) | 357.8 → 300.4 | 22.87 → 16.01 |

The release harness runs `write_narthex_pair` over sorted Arrow batches with Binary keys on one pinned vCPU using the in-memory store. It excludes input preparation, frontend batching, ingestion and read time. Each revision used its own source and dependencies, with the benchmark module and timing tools added locally. Two passes ran in opposite orders. Medians pool five timed writes per pass after two warmups. Each process verified its first pair against the input, joining sample IDs to series keys where necessary. A/B/C have 960,000 one-point series each. The other rows use 60,000 series with a fixed tag subset. The first five rows use IPC, the last uses series blocks. Names and values are synthetic.

### Repeated-point check

The additional sweep holds total rows near 960,000 while varying series count. Each row uses a fixed label subset, with four measured writes per order after two warmups for added cases. The eight-point row uses 120,000 series here and 60,000 above. The 16-point row with eight labels retains the main comparison above. The layout changes above eight points per series. This sweep also changes cardinality, so it cannot identify a production crossover by itself.

| Labels | Points | Series | Wall ms | CPU ms | Pair size change |
|---:|---:|---:|---:|---:|---:|
| 8 | 2 | 480,000 | 1360.0 → 1234.6 (-9.2%) | 1359.8 → 1234.4 | -14.0% |
| 8 | 4 | 240,000 | 723.9 → 696.5 (-3.8%) | 723.8 → 696.3 | -8.9% |
| 8 | 6 | 160,000 | 521.7 → 524.2 (+0.5%) | 521.6 → 524.1 | -6.8% |
| 8 | 8 | 120,000 | 410.9 → 436.8 (+6.3%) | 410.8 → 436.6 | -5.1% |
| 8 | 9 | 106,666 | 489.8 → 549.9 (+12.3%) | 489.7 → 549.8 | -11.1% |
| 8 | 16 | 60,000 | 340.2 → 413.5 (+21.6%) | 340.2 → 413.4 | -8.8% |
| 8 | 32 | 30,000 | 281.9 → 363.0 (+28.8%) | 281.9 → 363.0 | -11.0% |
| 2 | 16 | 60,000 | 210.9 → 241.5 (+14.5%) | 210.9 → 241.5 | -3.5% |
| 12 | 16 | 60,000 | 421.8 → 503.0 (+19.3%) | 421.7 → 502.9 | -11.1% |

### Where time changed

- Window A samples alone fell from 513.2 to 134.4 ms. The series writer took 3,826.7 → 3,791.4 ms. It dominates the pair.
- With 16 points and eight labels, samples took 145.4 → 170.0 ms and series took 182.8 → 212.4 ms. In reverse order these were 145.9 → 171.3 ms and 182.4 → 214.3 ms. These separate nine-write medians exclude pair-level series counting.
- A separate 199 Hz pprof-rs run on that input found `SampleIds::id` on 123 of 525 PR samples. `count_series` appeared on 52 of 525 versus 1 of 363 at base. Sparse key view frames appeared on 127 of 525 versus 8 of 363. Stacks overlap. Investigate repeated prefix decoding in counting, sample writing and `ColumnarWriter::append_key`. Recheck with dictionary input before choosing a fix.

## Dictionary offset comparison

On [merged #11386](https://github.com/GreptimeTeam/greptimedb/commit/bd85fc8cb557e60f7cdbf84e22e7fdd5b1fea3ae), combine [#11387 at 3dc3970af](https://github.com/evenyag/greptimedb/commit/3dc3970af95d2b9b81c5cb87917b235f027d0b97) and [#11389 at 0ea06d44d](https://github.com/evenyag/greptimedb/commit/0ea06d44db154032e92b65546b00272d06f8cf53). The two follow-ups saturate the running byte count and charge the hash table's allocated bytes. These are accounting fixes. No isolated speedup is attributed to them. Keep truncating idle builders pending a memory and time comparison with alternating narrow and wide metrics.

The benchmark-only variant converts both byte offsets with checked `u32::try_from` on insertion and aborts if an offset overflows. That shrinks the entry from 24 to 12 bytes on x86-64. Each cell shows **usize → u32**, even for the second pass where u32 ran first. Each pass uses one pinned CPU, two warmups and nine timed sorted pair writes per binary with the original release dependencies. The first pass overlapped build work on other cores. Each process checked exact read-back on its first write. Peak RSS covers the whole process including input and read-back. Extra live heap was measured separately during writing.

| Synthetic input | Wall ms | CPU ms | Reverse wall ms | Reverse CPU ms | Peak RSS MiB, pass 1 / 2 | Extra heap MiB |
|---|---:|---:|---:|---:|---:|---:|
| Window A, 960k rows | 1830 → 1745 | 1830 → 1745 | 1751 → 1784 | 1751 → 1784 | 381 → 382 / 381 → 380 | 105.18 → 105.17 |
| 60k series, 32 labels, 1 point | 324 → 302 | 324 → 302 | 305 → 301 | 305 → 301 | 113 → 111 / 119 → 112 | 14.73 → 14.23 |
| 60k series, 8 labels, 16 points | 245 → 236 | 245 → 236 | 234 → 237 | 234 → 237 | 285 → 404 / 360 → 341 | 20.45 → 20.42 |
| 120k series, alternating disjoint sets of 12 labels | 211 → 207 | 211 → 207 | 219 → 206 | 219 → 206 | 107 → 108 / 104 → 114 | 10.68 → 10.56 |

Keep `usize`. Across the four inputs no run pair met the 10% threshold. Window A went from 4.6% faster to 1.9% slower in reverse order. The largest heap saving was 0.50 MiB. The repeated-sample RSS difference changed direction. File sizes matched in all cases.

## Review revisions after block submission

Benchmarked against [5a2ae120b](https://github.com/GreptimeTeam/greptimedb/commit/5a2ae120b0fbdcbba46d129a0ca2f53584c0fdb7), including merged #11354 and #11388. Each standalone row changes just one writer path. The combined row uses the active-column loop and propagates dictionary bounds errors. The inputs, release harness and measurement protocol match window A above. All outputs passed read-back.

| Writer | Wall ms | CPU ms | Peak RSS MiB | Extra heap MiB |
|---|---:|---:|---:|---:|
| Main at `5a2ae120b` | 4,768 | 4,768 | 405.1 | 121.8 |
| Active tags only | 2,513 | 2,513 | 381.5 | 105.3 |
| Dictionary index only | 3,481 | 3,481 | 407.4 | 121.8 |
| Active tags + dictionary index | 2,099 | 2,099 | 381.2 | 105.3 |
| Ordinal reuse only | 4,311 | 4,310 | 407.2 | 121.8 |

- [#11387](https://github.com/GreptimeTeam/greptimedb/pull/11387) at [94c929ec7](https://github.com/evenyag/greptimedb/commit/94c929ec78879dca746ad60ee1ba4c6cfd5f16e5) saved 47.3% and reduced series bytes from 33,638,415 to 26,639,493. Tests check the late-column budget transition and builder reset.
- [#11389](https://github.com/GreptimeTeam/greptimedb/pull/11389) at [a49560d26](https://github.com/evenyag/greptimedb/commit/a49560d262612b5a9d83368cea9775850e06f31f) saved 27.0% alone and 16.5% after active tags. Tests cover invalid UTF-8 and a duplicate value at full capacity.
- [#11192](https://github.com/GreptimeTeam/greptimedb/pull/11192) at [4c94c9a38](https://github.com/evenyag/greptimedb/commit/4c94c9a3877981c0a5e72e4b167d9202f26292ec) saved 9.6% alone. Closed after #11386 merged. See the [combined comparison](#combined-lookup-comparison). The test now checks exact cached ordinals, including the retained suffix for shorter matching prefixes.

The cache stress test uses 120,000 one-point series with 12 labels each. A fixed ID sequence took 524.5 → 477.0 ms. Alternating between disjoint ID sets took 610.4 → 619.2 ms. In reverse order the alternating case took 591.1 → 594.4 ms. The alternating case deliberately breaks the usual per-metric layout to exercise the cost of cache misses. It is a synthetic stress test.

## Block submission and frame capacity

[PR #11388](https://github.com/GreptimeTeam/greptimedb/pull/11388) now includes the chunk-boundary test and column count assertion from [#11385](https://github.com/GreptimeTeam/greptimedb/pull/11385). Use the [revised block submission](https://github.com/evenyag/greptimedb/commit/7544cfec0cd0e14f63967b311fd51d6595f70803) and [shared Zstd trim](https://github.com/evenyag/greptimedb/commit/49d49f332d389250f5db88d555195670ef04ec82). The trim moved from queued column chunks to `codec::compress` so it also covers pages and catalog frames.

Standalone synthetic window A with the writer sources from [0388839de](https://github.com/GreptimeTeam/greptimedb/commit/0388839debcaa702920585291aa4d46de7fea5ca), then with [#11354](https://github.com/GreptimeTeam/greptimedb/pull/11354) at `d8a58f415`. Each group isolates block submission and then adds the shared trim. Other writer optimizations were excluded.

| Compressor | Writer | Wall ms | CPU ms | Peak RSS MiB | Extra heap MiB |
|---|---|---:|---:|---:|---:|
| 0388839de | Per column | 15,921 | 15,920 | 409.2 | 124.3 |
| 0388839de | Per block | 4,985 | 4,985 | 404.1 | 122.2 |
| 0388839de | Per block + shared trim | 4,784 | 4,784 | 408.0 | 122.2 |
| #11354 | Per column | 13,900 | 13,899 | 495.0 | 208.3 |
| #11354 | Per block | 4,766 | 4,765 | 493.1 | 206.4 |
| #11354 | Per block + shared trim | 4,498 | 4,497 | 405.9 | 121.8 |

Batching alone cut pair wall and CPU time by 68.7% on the streaming compressor and 65.7% with #11354. With #11354, the shared trim reduced extra heap from 206.4 to 121.8 MiB (41.0%) and peak RSS from 493.1 to 405.9 MiB. The additional wall saving was 5.6%. The reason to keep the trim is the reduction in retained memory.

Medians of nine pair writes after two warmups on a single pinned vCPU with the original release harness and in-memory store. RSS includes input. Extra heap was measured separately. Exact read-back passed for each variant. Samples stayed at 58,867,757 bytes and series at 33,638,415 bytes. The focused runner passed 51 checks including the boundary regression, cleanup and cancellation. The combined port results above predate these revisions.

## Direct tag lookup regression

[PR #11386 results and method](https://github.com/GreptimeTeam/greptimedb/pull/11386#issuecomment-7835902607) compare [525fb683](https://github.com/GreptimeTeam/greptimedb/commit/525fb68316c39a18c8460ea78a8cd789f7feea50) with [b7cb5916](https://github.com/GreptimeTeam/greptimedb/commit/b7cb5916faab5a4848504eba35a47c66360692b7). On window A, wall time fell 15,789 → 13,615 ms (13.8%), process CPU 15,788 → 13,614 ms, peak RSS 407.4 → 415.0 MiB and extra heap 124.3 → 124.2 MiB. Queue scans dominated the standalone profiles, so use the step 4 comparison to assess lookup costs.

| Step 4 writer, pair wall ms | Hash map | #11386 direct lookup | #11192 ordinal reuse |
|---|---:|---:|---:|
| Compact IDs | 2,293 | 1,981 | 2,000 |
| Compact IDs, same-core repeat | 2,297 | 1,954 | 1,997 |
| Same rows, extra unused tag at ID 1,000,000 | 2,335 | 2,225 | 2,000 |
| 32 tags, one point per series | 381 | 346 | 333 |
| 8 tags, 16 points per series | 252 | 261 | 254 |

Direct lookup saved 13.6–15.0% on compact IDs. The extra tag triggered the hash-map fallback and reduced savings to 4.7%. The repeated-point delta reversed on retest (251 → 244 ms). The first comparison measured each lookup strategy separately. All inputs were synthetic and passed read-back checks.

### Combined lookup comparison

[Follow-up on #11386](https://github.com/GreptimeTeam/greptimedb/pull/11386#issuecomment-7836229088) tests [direct lookup](https://github.com/GreptimeTeam/greptimedb/commit/8fa01ace25c7a861bc6342e88021153e3e1e5ac4) and [ordinal reuse](https://github.com/evenyag/greptimedb/commit/bddf70ff10af4a3406991742676f40ce77111017) against step 4. The local combination checks the previous layout first and calls `TagOrdinals::get` on mismatches. Median pair wall ms from nine writes after two warmups follow. Read-back passed and output sizes matched within each row.

| Synthetic input | Hash map | [#11192](https://github.com/GreptimeTeam/greptimedb/pull/11192) | [#11386](https://github.com/GreptimeTeam/greptimedb/pull/11386) | Both |
|---|---:|---:|---:|---:|
| Window A | 2,286 | 2,030 | 1,973 | 1,946 |
| Window B | 2,411 | 2,142 | 1,967 | 1,943 |
| Window C | 2,247 | 2,010 | 1,968 | 1,954 |
| A with forced fallback | 2,258 | 2,022 | 2,255 | 1,937 |
| Skewed metrics | 418 | 391 | 382 | 380 |
| 32 labels, one point | 367 | 346 | 328 | 326 |
| 8 labels, 16 points | 259 | 256 | 251 | 252 |

Prefer #11386 alone for compact IDs. It saved 12.4–18.4% across A/B/C. Adding #11192 saved another 0.7–1.3%, or 0.6% when repeating A in reverse order on another core. On A, process CPU was 1,973 vs 1,946 ms, peak RSS 383.3 vs 380.8 MiB and extra heap 105.1 MiB for both options.

One extra unused tag at ID 1,000,000 forced the hash-map fallback without changing the rows. Adding #11192 then saved 14.1% over #11386 alone and 10.7% on the reverse run. Extra heap was 105.3 MiB for all variants in this case. Check how often production schemas exceed two slots per user tag before revisiting ordinal reuse. Sparse rows alone do not imply widely spaced IDs. The skew case covers 120,000 series across 960 metrics with a fixed subset of 1–32 labels per metric and two points per series. All fixtures are synthetic.

## Frontend replay

Replay shuffled input (seed 1729) in groups of 4,096 rows through the existing request append, finish and SST write functions. Time starts with prepared raw requests and ends with one window written to an in-memory object store. Exclude fixture preparation, transport, DDL and datanode notification. The frontend uses its release build and jemalloc. Peak RSS includes the fixture and request buffers. The glibc heap probe applies only to standalone trials.

| Path | Total ms | CPU ms | Append ms | Write ms | Write CPU ms | Peak RSS MiB | Bytes |
|---|---:|---:|---:|---:|---:|---:|---:|
| Original | 9,857 | 9,854 | 1,842 | 7,489 | 7,489 | 1,679 | 92,506,172 |
| Optimized | 3,960 | 3,959 | 1,761 | 1,703 | 1,703 | 1,551 | 85,507,250 |
| Parquet (original build) | 2,155 | 2,129 | 1,084 | 509 | 508 | 1,795 | 31,468,389 |
| Parquet (optimized build) | 2,084 | 2,084 | 1,081 | 489 | 489 | 1,664 | 31,468,389 |

<details>
<summary>Batch sizes, skew and small-window memory checks</summary>

Medians in milliseconds over nine timed trials after two warmups. Rows below vary the total rows buffered before one write. The final two rows change the request size or workload.

| Rows | Original write | Optimized write | Parquet write | Original total | Optimized total | Parquet total |
|---|---:|---:|---:|---:|---:|---:|
| 4,096 | 889.4 | 75.6 | 4.2 | 895.6 | 81.4 | 7.4 |
| 16,384 | 2,209.6 | 144.5 | 11.0 | 2,236.8 | 171.8 | 25.5 |
| 65,536 | 2,451.9 | 274.1 | 37.6 | 2,599.6 | 406.7 | 126.3 |
| 262,144 | 2,490.9 | 640.9 | 142.9 | 3,108.5 | 1,226.2 | 541.3 |
| 960,000 | 7,489.4 | 1,703.2 | 489.4 | 9,856.7 | 3,959.7 | 2,084.1 |
| 960,000 in 65,536-row requests | 7,489.1 | 1,704.6 | 497.2 | 9,644.8 | 3,680.1 | 1,770.1 |
| 240,000 skewed | 1,343.7 | 369.4 | 148.4 | 1,961.9 | 957.3 | 568.7 |

Parquet rows in the size comparison use the optimized build.

The separate synthetic skew check has 960 metrics with 1–8,192 series each, 1–32 labels chosen per metric, a unique label per series, mixed cardinalities and two points per series. The standalone writer took 1,458 → 341 ms (76.6% less time), vs 124 ms for Parquet. Extra heap fell from 40.8 to 27.4 MiB. Adding the #11192 adaptation yielded 332 ms (2.5% faster).

**Batching** Combining sixteen 4,096-row requests into one 65,536-row window costs 274 ms to write vs an estimated 1,209 ms for sixteen separate writes at the measured median. This excludes waiting to fill the buffer. Median RSS was 553 MiB at 4,096 rows and 611 MiB at 65,536 including the replay fixture. Existing requests already share one physical window, with a separate series block per metric. Keep byte and latency bounds. Larger individual requests barely change SST time at fixed window size.

**Memory** Short runs retained more fixture memory under jemalloc. Separate five-trial runs with immediate page purging are recorded below. Do not use those runs for timings.

- 4,096 rows, median peak RSS 231.7 → 235.2 MiB.

- 16,384 rows, median peak RSS 346.6 → 349.2 MiB.

</details>

## Writer results

Each local row builds on its predecessor. Links on local rows go to measurement commits. The upstream baseline links to source.

The matched standalone release harness uses the same optimized dependencies and Rust flags for all rows (opt-level 3, 16 codegen units, LTO off). Measure sorted SST input after batch preparation. Alternate formats, discard two warmups and take the median of nine writes. CPU includes all threads. Compare against Parquet in the same run. Require at least 10% less combined write time per change and no CPU increase beyond 3% noise. All timings exclude verification and profiling.

| Revision | Change | Wall ms | CPU ms | Wall saved vs parent | CPU saved vs parent | Wall saved vs original | Wall / Parquet | Peak RSS MiB | Extra heap MiB |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| [79f3ff7a](https://github.com/GreptimeTeam/greptimedb/commit/79f3ff7adfd62f47769527676e1e73e150e878f8) | Original pair | 16,006 | 16,004 | — | — | — | 32.63× | 409 | 124.3 |
| [Local 1](https://github.com/evenyag/greptimedb/commit/fa3ded8a5855c7a5c4a2bb83704172d655882909) | One write per series block | 4,740 | 4,740 | 70.4% | 70.4% | 70.4% | 10.05× | 407 | 122.2 |
| [Local 2](https://github.com/evenyag/greptimedb/commit/fa3ded8a5855c7a5c4a2bb83704172d655882909) | Size blocks by active tags | 3,103 | 3,103 | 34.5% | 34.5% | 80.6% | 6.64× | 386 | 107.1 |
| [Local 3](https://github.com/evenyag/greptimedb/commit/fa3ded8a5855c7a5c4a2bb83704172d655882909) | Visit only active columns | 2,659 | 2,659 | 14.3% | 14.3% | 83.4% | 5.59× | 381 | 105.3 |
| [Local 4](https://github.com/evenyag/greptimedb/commit/5d2755d56b6a6b73248371440694ed5260d91e20) | Index dictionary bytes in place | 2,305 | 2,305 | 13.3% | 13.3% | 85.6% | 4.79× | 381 | 105.3 |
| [Local 5](https://github.com/evenyag/greptimedb/commit/5d2755d56b6a6b73248371440694ed5260d91e20) | Reuse matching label ordinals | 2,032 | 2,032 | 11.9% | 11.9% | 87.3% | 4.33× | 381 | 105.3 |
| [Local 6](https://github.com/evenyag/greptimedb/commit/db1ea33e5427c4605b3a107c7b8d61409dfcdfda) | Reuse bounded Zstd contexts | 1,810 | 1,810 | 10.9% | 10.9% | 88.7% | 3.88× | 391 | 105.3 |
| Reference | Original Parquet | 491 | 490 | — | — | — | 1.00× | 382 | 57.7 |

The [initial Cargo test builds](https://github.com/evenyag/greptimedb/commit/8ed4c51a272fc0d81754effaefb3e44e90c6899b) showed 8,047 → 3,957 ms for change 1. Queue scanning cost is sensitive to the build. Keep the standalone comparison separate from frontend results.

<details>
<summary>Workload, memory and profiles</summary>

## Workload and memory

The supplied windows are synthetic, including metric names, label names and values. They test repeatability and do not estimate production compression or dictionary hit rates. All three windows have 960,000 series with one point each, 4,459 metrics, and 928 label sets. Each metric has a fixed subset of 12 labels across its series. The frontend replay shuffles rows before batching and uses table IDs as stand-in metric names. The writer checks use the sorted output expected at the SST boundary. Verify exact keys, timestamps, values and counts by reading back the first pair in each case.

Peak RSS includes prepared input. Extra heap measures peak live glibc allocation bytes above prepared input in separate runs. Reject sustained growth above 5% in peak RSS or 10% in additional heap. No explicit SIMD or additional writer threads.

| Pair wall ms | Original | Local 1 | Local 2 | Local 3 | Local 4 | Local 5 | Local 6 |
|---|---:|---:|---:|---:|---:|---:|---:|
| Held-out window B | 16,041 | 4,825 | 3,111 | 2,654 | 2,288 | 2,034 | 1,777 |
| Held-out window C | 16,144 | 4,850 | 3,220 | 2,635 | 2,319 | 2,017 | 1,815 |
| Window A on disk | 15,953 | 5,113 | 3,173 | 2,724 | 2,373 | 2,117 | 1,870 |
| 16 points per series, 8 tags | 432 | 368 | 268 | 264 | 259 | 247 | 249 |
| 3 points per series, 36 tags | 2,274 | 1,115 | 821 | 815 | 665 | 589 | 550 |

## Profile findings

- OpenDAL scanning queued buffer lengths dropped from 57.8% to 0.7% of CPU samples after one scatter/gather write per block. Both output sizes were unchanged.
- Accounting for sparse columns reduced series output from 33,638,415 to 26,639,493 bytes. Samples remained 58,867,757 bytes.
- Visiting and resetting only populated columns avoids scanning the full schema for each metric. Retained dictionary storage is bounded by the block budget.
- Using encoded dictionary bytes for comparisons avoids duplicating strings. Allocation calls fell from 4.77 million to 0.77 million.
- Matching label IDs in adjacent series can reuse column ordinals with a schema lookup on mismatch. The cache is bounded by the schema.
- Reuse a Zstd context up to 1 MiB and shrink compressed buffers before queuing. A second run across A/B/C measured 2,038/2,029/1,993 → 1,781/1,829/1,821 ms. The improvement averaged 10.3% across those windows. The last-value cache trial missed the threshold and was discarded.

</details>

## Earlier PR revisions

These comparisons predate the draft updates. The port above supersedes the recommendations below.

- [#27](https://github.com/evenyag/greptimedb/pull/27) at [37ebdf93](https://github.com/evenyag/greptimedb/commit/37ebdf93076b16fa2c893b2bc322cef8c22af1c7) covers the core of changes 2–3. The pinned writer also needs time bounds and merge accounting. Retain the sparse strategy. These results measure the local adaptation, not that entire PR.
- [#11192](https://github.com/GreptimeTeam/greptimedb/pull/11192) at [fbfcde2a](https://github.com/GreptimeTeam/greptimedb/commit/fbfcde2aefeaaa23d6e39369d75d0aced9721647) overlaps change 5 and adds encoded value caching and duplicate checks. Adapting that path on top of change 6 gave 1,645/1,647/1,653 ms on A/B/C (9.1%, 7.3%, 8.9% faster). Extra heap was 105.5 MiB. Repeated and wide cases took 256/562 ms. Leave the extra caching out for this workload.
- [#11354](https://github.com/GreptimeTeam/greptimedb/pull/11354) at [d8a58f41](https://github.com/GreptimeTeam/greptimedb/commit/d8a58f41558c0687ed5eaaf2214089b939647850) covers default-level small-column compressor reuse. Porting the compressor to change 5 took 1,768 ms on A, with 175.0 MiB extra heap vs 105.3 MiB for change 6. Bulk output retains its worst-case reservation while queued. Keep output capacity bounded.

Each window has 210–218 series per metric (median 216). Applying the new block budget yields one block per metric. Among 53,508 tag dictionaries per window, 26,754 are constant and 17,836 have no repeated values. Overall 65.3% of label occurrences reuse entries.

<details>
<summary>Other trials and validation</summary>

## Other trials

- Leaving columns up to 64 bytes uncompressed cut standalone pair time from 92 to 46 ms at 4,096 rows and from 180 to 125 ms at 16,384. Series output grew 3.4% at 65,536 rows and speed was flat at 960,000. Keep this out of the default path.
- Zstd level −1 for series saved 9.8%, 11.0% and 5.8% on A/B/C but grew series files by 18%. Retain level 1.
- The optimized frontend CPU profile still spends 14.6% in label validation. Preserve pre-staging UTF-8 validation. Review it alongside the remaining series and sample costs.

Four frontend tests passed in the release test binary. A focused runner executed 47 columnar checks in isolated threads. Writer trials also read back and compared the first pair in each workload. The full workspace suite was not run.

</details>
