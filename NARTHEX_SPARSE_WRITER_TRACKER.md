# Narthex sparse writer benchmark tracker

**In progress** · Controlled comparisons complete. Checking the direct-append candidate and original fixture. The [benchmark](https://github.com/evenyag/greptimedb/commit/31b84033d) uses PR 2 code at `fbfcde2ae`. Two warmups precede seven timed release runs. Detailed counters come from a separate process.

When each logical table uses 10 tags out of 10,000, how much flush time and
memory depend on the physical schema width? Find out whether retaining dictionary
builders for previously visited tags pays for itself as the writer switches tables.

Use [PR #11192 at fbfcde2ae](https://github.com/GreptimeTeam/greptimedb/commit/fbfcde2aefeaaa23d6e39369d75d0aced9721647)
as the code baseline. This branch holds the investigation notes. See the
[earlier flush measurements](NARTHEX_FLUSH_REVIEW.md) for the harness, external
fixture and timing boundaries. The sparse cases should run from a deterministic
generator without the external fixture.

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

## What to isolate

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

## First experiments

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

Start with 100,000 series for the width sweep and 1,000 series per table for
turnover. Repeat representative cases with constant, repeating and unique
values. Include a dense synthetic control and replay the original fixture
when available. Record any schema limits encountered.

## Work log

- [ ] Publish generator, exact revisions, commands, hardware and raw results.
- [ ] Measure baseline series writer throughput, block counts, rows per block,
      flush reasons, series file bytes and time spent encoding and clearing.
- [ ] Sample active and retained builder counts, cache slot and buffer capacities,
      hits, misses, promotions and hits after promotion. Capture peaks before
      cleanup and retained bytes after cleanup. Report process peak RSS separately.
- [ ] Compare active ordinal tracking, a reusable builder pool, sparse block
      accounting and a cache byte budget independently, then combine promising
      changes. Include a cache-disabled control. Keep block boundaries fixed
      when isolating builder reuse. Evaluate sharing null arrays separately.
- [ ] For sparse accounting, charge newly active columns for preceding rows.
      Check decoded dictionary codes, late tags, oversized keys and peak read
      memory. Verify exact keys, nulls, empty strings and counts across block
      and table boundaries, including reuse of a builder for a different tag.
- [ ] Confirm finalists end to end on streaming and bulk paths. Separate bulk
      encoding from flush. Use release builds, two warmups and seven measured
      trials. Report medians and spread. Use fresh processes for RSS comparisons.
- [ ] Summarize which changes to adopt or defer, including dense regressions,
      memory trade-offs and any missing evidence. Link benchmark commits here.

## Baseline width sweep

One writer, one logical table, 100,000 series, ten 12-byte tags cycling through 16 values. Memory store, AMD EPYC 7T83, 8 vCPUs, Rust 1.98.1. The generated keys stay identical. RSS includes the input, schema and output. The builder columns below report tracked buffer capacities.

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
