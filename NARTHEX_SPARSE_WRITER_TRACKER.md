# Narthex sparse writer benchmark tracker

**In progress** · The [generator and counters](https://github.com/evenyag/greptimedb/commit/31b84033d) are on the benchmark branch. Building the release baseline. Timing and allocation scans run separately. The PR 2 branch stays unchanged.

When each logical table uses 10 tags out of 10,000, how much flush time and
memory depend on the physical schema width? Find out whether retaining dictionary
builders for previously visited tags pays for itself as the writer switches tables.

Use [PR #11192 at fbfcde2ae](https://github.com/GreptimeTeam/greptimedb/commit/fbfcde2aefeaaa23d6e39369d75d0aced9721647)
as the code baseline. This branch holds the investigation notes. See the
[earlier flush measurements](NARTHEX_FLUSH_REVIEW.md) for the harness, external
fixture and timing boundaries. The sparse cases should run from a deterministic
generator without the external fixture.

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

## Results

Add one row per case and variant. Link raw trials and detailed allocation
counters so another agent can reproduce the recommendation.

| Case | Revision | Series/s | Rows/block | Peak RSS MiB | Peak / retained cache KiB | Hit rate | Series file MiB | Read ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Baseline width sweep | fbfcde2ae | pending | | | | | | |
