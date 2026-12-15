# Narthex sparse writer benchmark tracker

**Ablation complete** · [Trimmed follow-up](https://github.com/evenyag/greptimedb/compare/fbfcde2ae...37ebdf930) · [Feature comparisons, interactions and raw trials](NARTHEX_SPARSE_ABLATION.md) · [PR 2](https://github.com/GreptimeTeam/greptimedb/pull/11192) remains separate.

Keep block sizing based on active labels, builder reuse and iteration over active columns. Each cleared 10% on at least one relevant workload. Keep shared null arrays in a separate reader commit. [Remove the second key scan](https://github.com/evenyag/greptimedb/commit/37ebdf930). Its best disk bulk advantage was 1.6%. The simpler estimate can split early, increasing series bytes by 0.34% on replay and 50% in the 128-byte repeating-label stress case.

| Wall time or memory | PR 2 | Simplified | Change |
|---|---:|---:|---:|
| Sparse series only | 14,690.7 ms | 455.4 ms | −96.9% |
| Sparse streaming, disk | 15,622.9 ms | 812.1 ms | −94.8% |
| Sparse flush after encoding, disk | 15,125.3 ms | 542.4 ms | −96.4% |
| Sparse bulk including encoding, disk | 16,084.7 ms | 1,509.5 ms | −90.6% |
| Original replay bulk, disk | 809.5 ms | 824.0 ms | +1.8% |
| Dense series only | 36.8 ms | 38.8 ms | +5.5% |
| Sparse retained builder capacity | 8,191.9 KiB | 44.8 KiB | −99.5% |
| Sparse series-only peak RSS | 561.9 MiB | 456.6 MiB | −18.7% |
| Sparse bulk process peak RSS, median | 1,122.8 MiB | 1,120.6 MiB | −0.2% |

Medians use seven trials after two warmups. Series-only peak RSS comes from one fresh process per variant. Sparse uses ten active tags per table out of 10,000. The PR 2 baseline comes from the earlier sweep. The simplified result uses the `upper` setting in the ablation binary. The memory savings are concentrated in the series writer. Full bulk peak RSS barely moved. These are local writer tests, excluding live ingestion and network latency.

## Before ablation · 96348cb11

The remaining sections describe the original candidate with exact counting. The `final` rows in the SPARSE files refer to this earlier revision.

[Implementation diff](https://github.com/evenyag/greptimedb/compare/fbfcde2ae...96348cb11) · [Reproduction and revisions](NARTHEX_SPARSE_REPLAY.md) · [Series results](SPARSE_RESULTS.csv) · [Raw counters](SPARSE_TRIALS.csv) · [Complete flush trials](SPARSE_FLUSH.csv)

## What changed

1. [Reuse builders across active ordinals](https://github.com/evenyag/greptimedb/commit/0b662e826). Sort touched ordinals for the existing descriptor order. Clear every used builder and reset the ordinal mapping at block boundaries. Release unused builders after a narrower block.
2. [Size blocks by present labels](https://github.com/evenyag/greptimedb/commit/ec925f6c8) and [append directly when the upper bound fits](https://github.com/evenyag/greptimedb/commit/071c281dc). Charge each active column for a null dictionary entry and a code for every row, including preceding rows for late tags. Near 8 MiB, count the actual projected tags before mutating dictionaries. The 8,192-row limit remains.
3. [Share all-null arrays](https://github.com/evenyag/greptimedb/commit/96348cb11) in a separate reader commit. Each projected batch shares one immutable array across absent tags. Logical batch sizing is unchanged.

No new configuration, worker or file version. Block boundaries and compressed sizes change. Keep the existing cache. Defer further tuning for mostly unique labels and rapidly rotating sets, where bigger blocks have a memory cost.

## Complete writer results

Median wall ms with min–max in parentheses, two warmups and seven trials. Negative changes are faster. Sparse uses 1,000 logical tables with disjoint tags and 1,000 distinct series each. Replay uses the previous one-million-row metrics fixture with 406,610 series. Flush starts after encoding. Bulk total includes encoding and both files. This harness covers writer wall time, excluding ingestion, WAL and scheduling.

| Input | Sink | Path | PR 2 ms | Candidate ms | Change |
|---|---|---|---:|---:|---:|
| Sparse | Disk | Streaming | 15,622.9 (15,572.9–16,047.7) | 798.3 (797.7–805.4) | -94.9% |
| Sparse | Disk | Encode | 959.4 (938.1–986.6) | 941.6 (930.8–963.9) | -1.8% |
| Sparse | Disk | Flush | 15,125.3 (15,090.8–15,444.6) | 536.5 (528.1–541.0) | -96.5% |
| Sparse | Disk | Bulk total | 16,084.7 (16,046.1–16,382.6) | 1,474.7 (1,464.2–1,500.4) | -90.8% |
| Sparse | Memory | Streaming | 15,199.3 (15,163.1–15,253.3) | 771.7 (768.0–780.0) | -94.9% |
| Sparse | Memory | Encode | 950.1 (927.8–954.4) | 957.6 (932.2–959.4) | +0.8% |
| Sparse | Memory | Flush | 14,752.8 (14,655.4–14,778.4) | 502.9 (494.1–504.0) | -96.6% |
| Sparse | Memory | Bulk total | 15,707.2 (15,605.4–15,728.5) | 1,461.3 (1,426.3–1,462.8) | -90.7% |
| Replay | Disk | Streaming | 466.0 (464.0–480.0) | 479.8 (476.2–482.4) | +2.9% |
| Replay | Disk | Encode | 553.5 (531.7–555.9) | 570.8 (552.4–572.7) | +3.1% |
| Replay | Disk | Flush | 256.1 (252.4–258.7) | 272.4 (259.9–273.6) | +6.4% |
| Replay | Disk | Bulk total | 809.5 (787.8–812.2) | 843.0 (824.6–845.3) | +4.1% |
| Replay | Memory | Streaming | 457.7 (452.3–462.2) | 474.8 (473.9–482.1) | +3.7% |
| Replay | Memory | Encode | 568.0 (566.7–570.8) | 566.2 (563.9–567.8) | -0.3% |
| Replay | Memory | Flush | 229.9 (227.7–232.1) | 238.7 (237.9–240.2) | +3.8% |
| Replay | Memory | Bulk total | 798.0 (795.5–801.5) | 804.9 (802.4–807.9) | +0.9% |

## Memory and file size

The disjoint case fell from 30,000 to 1,000 series blocks. Each logical table now fits in one block. Sparse sample file sizes stayed identical in each path. Reported process peaks below use the first trial of a fresh process, including generated input and object-store buffers.

| Disjoint workload | PR 2 | Candidate |
|---|---:|---:|
| Builders retained after cleanup, maximum | 6,453 | 10 |
| Tracked retained capacity, KiB | 8,191.9 | 44.8 |
| Peak cache slots | 6,463 | 640 |
| Cache hits | 0% | 92.3% |
| Series file, MiB | 42.28 | 1.43 |
| Series-only peak RSS, MiB | 561.9 | 457.5 |
| Disk streaming peak RSS, MiB | 723.5 | 726.8 |
| Disk bulk peak RSS, MiB | 1,065.3 | 1,068.5 |

**Memory limits.** Retained dictionary buffers fell 99.5% and series-only process peak fell 18.6%. Full flush process peaks stayed roughly flat. Larger blocks increase some per-block allocations. With 100k series and unique labels, tracked capacity rose from 24 KiB to 6,113 KiB while wall time fell 68.2%. With rotating tags, capacity rose from 1,955 to 2,638 KiB for a 4.4% wall reduction. The 8 MiB decoded estimate and post-encode retention limit do not cap total process memory.

## Series-only checks

| Input | PR 2 ms | Candidate ms | Wall change |
|---|---:|---:|---:|
| 100 physical, 10 active | 31.9 | 31.7 | −0.6% |
| 1,000 physical, 10 active | 63.2 | 31.8 | −49.7% |
| 10,000 physical, 10 active | 805.0 | 33.1 | −95.9% |
| 50,000 physical, 10 active | 8,569.9 | 41.0 | −99.5% |
| Tables with identical tags | 11,423.9 | 452.7 | −96.0% |
| Tables sharing half their tags | 13,341.7 | 463.4 | −96.5% |
| Tables with disjoint tags | 14,690.7 | 460.4 | −96.9% |
| Warm 100, then five new tags per table | 13.2 | 8.5 | −35.6% |
| Late tags | 845.2 | 34.2 | −96.0% |
| Dense, 100 of 100 active | 36.8 | 39.2 | +6.6% |

All four widths completed with 13 blocks on the candidate. No schema limit surfaced through 50,000 tags in this writer harness. The dense control produced seven blocks instead of six. The candidate charges decoded dictionary codes explicitly.

## Read and correctness checks

4,096 rows per read. Narrow projects one tag, full projects every tag. Peaks are process MiB after resetting the high-water mark before each projection, including the resident fixture.

| Physical tags | Projection | PR 2 ms | Candidate ms | Peak MiB before → after |
|---:|---|---:|---:|---:|
| 1,000 | Narrow | 0.40 | 0.17 | 56.2 → 58.9 |
| 1,000 | Full | 60.7 | 10.3 | 59.0 → 59.5 |
| 10,000 | Narrow | 2.24 | 0.20 | 76.5 → 79.2 |
| 10,000 | Full | 3,349.6 | 329.3 | 92.9 → 80.6 |

- The candidate passed 3,270 mito2 library tests in the release harness. Three ignored benchmarks were excluded from the ordinary suite. Formatting and Clippy passed on the implementation branch.
- [Writer tests](https://github.com/evenyag/greptimedb/commit/f349c4053) cover duplicate counts, exact keys, nulls, empty strings, late lower ordinals, oversized rows, previous-row code costs and cross-table builder reuse. The reader test checks array sharing and different lengths across tables.
- Both complete paths verified all 1M sparse series and 10M labels, plus sample round trips. The reader at `9877c5e9c` verified all 406,610 keys and counts on the original fixture exported by both paths. The old reader was not run on the synthetic case. No mixed-version cluster, live ingestion or remote storage run was performed for these changes.

## Controlled experiments

[Reproduction, revisions and measurement limits](NARTHEX_SPARSE_REPLAY.md) · [Case summaries](SPARSE_RESULTS.csv) · [Raw trials](SPARSE_TRIALS.csv) · [Complete flush trials](SPARSE_FLUSH.csv)

Series writer only. Each run spans 1,000 logical tables with disjoint tags, one million rows in total.

| Variant | Median ms | Blocks | Peak builders | Max retained KiB | Cache hits |
|---|---:|---:|---:|---:|---:|
| PR 2 | 14,691 | 30,000 | 6,463 | 8,192 | 0% |
| Active ordinals | 11,330 | 30,000 | 6,463 | 8,192 | 0% |
| Active ordinals + pool | 10,973 | 30,000 | 10 | 13 | 0% |
| Sparse sizing alone | 751 | 1,000 | 1,839 | 8,191 | 86.3% |
| First combination | 512 | 1,000 | 10 | 45 | 92.3% |

The byte estimate drives most of the time reduction. At fixed boundaries, active-only cleanup saves 23%. Pooling removes almost all retained buffers from earlier tables. Sparse sizing alone enables cache promotion but retains up to 4,247 KiB of cache across old ordinals. The combination limits reuse to the current working set. The first combination stages borrowed labels per row and slowed the dense control from 36.8 to 45.7 ms.

### Cache and reader controls

Median wall ms on the first combined writer. The single-slot policy limits cached payload and slot storage per dictionary to 288 bytes for these fixed-length labels. These are separate controls, with all other settings held fixed.

| Input | 64 slots after promotion | Single slot | Cache disabled |
|---|---:|---:|---:|
| Ten repeating tags of 10k, 100k series | 38.7 | 83.6 | 71.9 |
| Ten unique tags of 10k, 100k series | 279.8 | 264.4 | 248.0 |
| 100 alternating tags, 100 tables × 256 series | 145.2 | 266.5 | 237.3 |

Keep the existing promotion policy for now. The unique case saves 11.4% with no cache, but disabling the cache costs 85.6% on repeating values. For 4,096 rows projected across 10k tags, sharing the immutable all-null array within each batch cut read time from 1,063 to 333 ms with identical writer settings.

<details>
<summary>Original investigation scope, work log and baseline details</summary>


- [Block sizing and builder lifecycle](https://github.com/GreptimeTeam/greptimedb/blob/fbfcde2aefeaaa23d6e39369d75d0aced9721647/src/mito2/src/series_index/columnar/writer.rs#L145-L178).
  Each series pays for every physical tag in the 8 MiB decoded size estimate.
  With 10,000 tags on a 64-bit target, that leaves at most 34 series per block,
  even before counting key bytes. Encoding and cleanup each scan the schema.
- [Dictionary cache](https://github.com/GreptimeTeam/greptimedb/blob/fbfcde2aefeaaa23d6e39369d75d0aced9721647/src/mito2/src/series_index/columnar/codec.rs#L351-L460).
  A fresh builder needs at least 64 non-null occurrences to promote. Clearing
  invalidates codes but retains slot and byte capacities. The writer limits
  retained builder capacity after encoding. Measure peak allocations separately.
  Larger sparse blocks could enable more promotions and increase peak memory.
- [Read path](https://github.com/GreptimeTeam/greptimedb/blob/fbfcde2aefeaaa23d6e39369d75d0aced9721647/src/mito2/src/series_index/columnar/reader.rs#L1021-L1055).
  Missing tags have a compact decoded representation. Projecting them still
  materializes Arrow arrays. Check narrow and full projections separately.

### Workload matrix

Generate sorted sparse keys with distinct series and fixed-length labels.
Keep one writer alive across table boundaries. Hold key sizes, series counts
and label distributions constant within each comparison. Record the seed.

| Case | Physical tags | Logical tables | Active tags per table | Purpose |
|---|---:|---:|---:|---|
| Width sweep | 100 / 1,000 / 10,000 / 50,000 | 1 | 10 | Same keys, vary only schema width |
| Table turnover | 10,000 | 1,000 | 10 | Compare identical, half-shared and disjoint tag sets |
| Promotion | 1,000 | 100 | 5 / 10 / 50 / 100 | Compare 63, 64, 65 and 256 series per table with alternating labels |
| Retention | 1,000 | 100 | 100 then 5 | Warm wide builders, then reuse or abandon those ordinals |
| Changing labels | 10,000 | 1 | 10 per series | Rotate tags within a table and introduce new tags late |

The width sweep uses 100,000 series. Turnover uses 1,000 series per table. The raw tables also include constant, repeating, unique and dense controls.

## Work log

- [x] Publish generator, exact revisions, commands, hardware and raw results.
- [x] Measure baseline series writer throughput, block counts, rows per block,
      flush reasons, series file bytes and time spent encoding and clearing.
- [x] Sample active and retained builder counts, cache slot and buffer capacities,
      hits, misses, promotions and hits after promotion. Capture peaks before
      cleanup and retained bytes after cleanup. Report process peak RSS separately.
- [x] Compare active ordinal tracking, a reusable builder pool, sparse block
      accounting and a cache byte budget independently, then combine promising
      changes. Include a cache-disabled control. Keep block boundaries fixed
      when isolating builder reuse. Evaluate sharing null arrays separately.
- [x] For sparse accounting, charge newly active columns for preceding rows.
      Check decoded dictionary codes, late tags, oversized keys and peak read
      memory. Verify exact keys, nulls, empty strings and counts across block
      and table boundaries, including reuse of a builder for a different tag.
- [x] Confirm finalists end to end on streaming and bulk paths. Separate bulk
      encoding from flush. Use release builds, two warmups and seven measured
      trials. Report medians and spread. Use fresh processes for RSS comparisons.
- [x] Summarize which changes to adopt or defer, including dense regressions,
      memory trade-offs and any missing evidence. Link benchmark commits here.

## Baseline width sweep

One writer, one logical table, 100,000 series, ten 12-byte tags cycling through 16 values. Memory store, AMD EPYC 7T83, 8 vCPUs, Rust 1.98.1. The generated keys stay identical. RSS includes the input, schema and output. The baseline charges one nullable string per physical tag per row.

| Physical tags | Median ms | Blocks | Rows/block | Hits | Peak RSS MiB | File MiB |
|---:|---:|---:|---:|---:|---:|---:|
| 100 | 31.9 | 32 | 3,125 | 93.2% | 84.4 | 0.05 |
| 1,000 | 63.2 | 290 | 345 | 89.3% | 87.7 | 0.41 |
| 10,000 | 805.0 | 2,942 | 34 | 0% | 115.6 | 4.13 |
| 50,000 | 8,569.9 | 16,667 | 6 | 0% | 212.5 | 13.02 |

The 8 MiB estimate causes every split in this sweep. At 10,000 physical tags, the blocks never reach the 64-value cache promotion threshold. In the separate warm-then-narrow case the writer retains 595 builders for a final working set of five.

[Case summaries](SPARSE_RESULTS.csv) · [Raw timing and allocation trials](SPARSE_TRIALS.csv)

## Baseline table turnover

One million series across 1,000 logical tables. Each has 10 of 10,000 tags. All three cases produced 30,000 blocks and zero cache hits. Builder counts at cleanup include previously visited tags. Capacity excludes allocator overhead, boxes and hash table control bytes.

| Overlap | Median ms | Encoding ms | Cleanup ms | Builders after cleanup | Retained KiB |
|---|---:|---:|---:|---:|---:|
| Identical | 11,424 | 2,762 | 213 | 10 | 13 |
| Half shared | 13,342 | 3,040 | 1,868 | 5,005 | 6,354 |
| Disjoint | 14,691 | 3,184 | 2,876 | 6,453 | 8,192 |

On local disk, the disjoint case took 15,623 ms streaming and 16,085 ms bulk including 959 ms encoding. Of the 15,125 ms spent flushing the encoded bulk part, 15,102 ms went to the series file. The reader verified all one million exact keys and ten million labels. [Complete writer trials](SPARSE_FLUSH.csv).

</details>
