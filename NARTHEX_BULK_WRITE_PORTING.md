# Porting the Narthex bulk writer changes

[Results report](NARTHEX_BULK_WRITE_REPORT.md) · [Live tracker on evenyag/greptimedb](https://github.com/evenyag/greptimedb/blob/docs/narthex-bulk-write-tracker/NARTHEX_BULK_WRITE_TRACKER.md) · [Original measurements](https://github.com/evenyag/greptimedb/blob/eda6564125b4b560f685f7e0cdebbbadbdaa9a30/NARTHEX_BULK_WRITE_TRACKER.md)

## Upstream drafts

The original four writer PRs targeted `GreptimeTeam/greptimedb:main` from [525fb6831](https://github.com/GreptimeTeam/greptimedb/commit/525fb68316c39a18c8460ea78a8cd789f7feea50). The table maps the original cumulative measurements to the port. The measurements below predate direct tag lookup.

| Original step | Upstream PR | Source | Historical pair wall ms |
|---|---|---|---:|
| 1 · Block submission | [#11388](https://github.com/GreptimeTeam/greptimedb/pull/11388) | [689a44ea0](https://github.com/evenyag/greptimedb/commit/689a44ea05f51980a49a8f8b2acd23c02171511c) | 16,006 → 4,740 |
| 2 · Active tag budget | [#11387](https://github.com/GreptimeTeam/greptimedb/pull/11387) | [9afa457c1](https://github.com/evenyag/greptimedb/commit/9afa457c12adfffff7e77255564b3aed3ae103a0) | 4,740 → 3,103 |
| 3 · Active builders | [#11387](https://github.com/GreptimeTeam/greptimedb/pull/11387) | [7bfd46320](https://github.com/evenyag/greptimedb/commit/7bfd46320646493f2bb20655b1466c1564807fc1) | 3,103 → 2,659 |
| 4 · Dictionary ranges | [#11389](https://github.com/GreptimeTeam/greptimedb/pull/11389) | [012daca23](https://github.com/evenyag/greptimedb/commit/012daca23305a4d6d4ba8e0b017325247d26d874) | 2,659 → 2,305 |
| 5 · Label ordinals | [#11192](https://github.com/GreptimeTeam/greptimedb/pull/11192) | [bddf70ff1](https://github.com/evenyag/greptimedb/commit/bddf70ff10af4a3406991742676f40ce77111017) | 2,305 → 2,032 |
| 6 · Compressor reuse | [#11354](https://github.com/GreptimeTeam/greptimedb/pull/11354) | [433958051](https://github.com/GreptimeTeam/greptimedb/commit/433958051eda928c71ff670c4fd841ddccda77c4) through [d8a58f415](https://github.com/GreptimeTeam/greptimedb/commit/d8a58f41558c0687ed5eaaf2214089b939647850) | 2,032 → 1,810 for the original local variant |
| Queue capacity trim | [#11388](https://github.com/GreptimeTeam/greptimedb/pull/11388) | [4b8f0281c](https://github.com/evenyag/greptimedb/commit/4b8f0281c4d47b15a35a39051b74e24c3769a9cb) | Memory safeguard measured with the combined port |

[PR #11388](https://github.com/GreptimeTeam/greptimedb/pull/11388) now includes the chunk-boundary test and column count assertion from [#11385](https://github.com/GreptimeTeam/greptimedb/pull/11385). Use the [revised block submission](https://github.com/evenyag/greptimedb/commit/7544cfec0cd0e14f63967b311fd51d6595f70803) and [shared Zstd trim](https://github.com/evenyag/greptimedb/commit/49d49f332d389250f5db88d555195670ef04ec82). The trim moved from queued column chunks to `codec::compress` so it also covers pages and catalog frames. For a fresh port, fetch the current PR head and apply its complete diff. The two review commits build on the original commits in the table. See the [isolated benchmark](NARTHEX_BULK_WRITE_TRACKER.md#block-submission-and-frame-capacity).

**Review revisions** #11354 and #11388 have merged. The [review benchmarks](NARTHEX_BULK_WRITE_TRACKER.md#review-revisions-after-block-submission) cover [#11387](https://github.com/GreptimeTeam/greptimedb/pull/11387) at [94c929ec7](https://github.com/evenyag/greptimedb/commit/94c929ec78879dca746ad60ee1ba4c6cfd5f16e5), [#11389](https://github.com/GreptimeTeam/greptimedb/pull/11389) at [a49560d26](https://github.com/evenyag/greptimedb/commit/a49560d262612b5a9d83368cea9775850e06f31f) and [#11192](https://github.com/GreptimeTeam/greptimedb/pull/11192) at [4c94c9a38](https://github.com/evenyag/greptimedb/commit/4c94c9a3877981c0a5e72e4b167d9202f26292ec). The table above records historical commits.

**Merge order** [#11387 merged](https://github.com/GreptimeTeam/greptimedb/commit/46545f891f5816f06e0465ffea87ac3bcd6f21f3). [#11389 merged](https://github.com/GreptimeTeam/greptimedb/commit/3ff94c1ceba0be7b039fb848c43999a076dbb52b) after incorporating it at [206c13c36](https://github.com/evenyag/greptimedb/commit/206c13c367c7259a28597752e691d4f8c52ed2ec). [#11386](https://github.com/GreptimeTeam/greptimedb/pull/11386) merged as [bd85fc8cb](https://github.com/GreptimeTeam/greptimedb/commit/bd85fc8cb557e60f7cdbf84e22e7fdd5b1fea3ae). #11192 closed after the [combined lookup comparison](NARTHEX_BULK_WRITE_TRACKER.md#combined-lookup-comparison). Revisit ordinal reuse only with evidence of frequent fallback on production schemas.

**Follow-up fixes** Include [saturating byte accounting](https://github.com/evenyag/greptimedb/commit/3dc3970af95d2b9b81c5cb87917b235f027d0b97) in #11387 and [allocated hash table bytes](https://github.com/evenyag/greptimedb/commit/0ea06d44db154032e92b65546b00272d06f8cf53) in #11389. See the [dictionary offset comparison](NARTHEX_BULK_WRITE_TRACKER.md#dictionary-offset-comparison) for the combined result.

**Earlier drafts** [#11387](https://github.com/GreptimeTeam/greptimedb/pull/11387) supersedes the write side of [fork #27](https://github.com/evenyag/greptimedb/pull/27), now closed. Its reader-side null array reuse remains on the original branch. [#11192](https://github.com/GreptimeTeam/greptimedb/pull/11192) was updated in place and drops the value cache. Skip the original patch 06 when using [#11354](https://github.com/GreptimeTeam/greptimedb/pull/11354) and the shared compression trim.

**Combined port replay** On synthetic window A, the four writer drafts with [#11354](https://github.com/GreptimeTeam/greptimedb/pull/11354) took **1,760 ms wall and 1,758 ms CPU** versus 470 ms wall for Parquet (3.74×). Extra heap was **105.3 MiB**, down 69.7 MiB from the earlier compressor adaptation. Median pair RSS was 398.8 MiB. The sample and series outputs were 58,867,757 and 26,639,493 bytes. The standalone runner used the ported writer files with the original benchmark dependencies, two warmups and nine timed writes. Heap profiling ran separately. The pair took 1,775 ms and 1,733 ms on windows B and C. All three windows passed exact read-back checks. These similar windows measure repeatability. Frontend figures come from the original experiment.

**Port validation** Formatting and Clippy passed for the combined mito2 changes, including tests. An isolated runner passed 53 identity, columnar and merge checks with the matching partition reader and merge path and a 32 MiB test thread stack. The full workspace suite was skipped.

## Reproduce the original experiment

The benchmark base was [79f3ff7ad](https://github.com/GreptimeTeam/greptimedb/commit/79f3ff7adfd62f47769527676e1e73e150e878f8). The original versions of the six changes remain in the benchmark worktree at `~/bulk-write` on the benchmark host. The local patch bundle is in `~/bench-runs/bulk/review-patches`. Logs and profiles are in its parent directory. If working elsewhere, obtain the bundle from the benchmark host. The documentation branch contains measurements and instructions only. Its local-row links identify measurement commits, so do not cherry-pick those commits for code.

Use a clean, independent upstream checkout. The enterprise checkout has a separate benchmark-only patch. Leave its submodule pointers unchanged. The writer still stores full primary keys in samples and uses the existing wire version.

## Apply and measure in order

From the root of the clean upstream checkout, set the bundle location and verify the files. The checksum list uses paths relative to the bundle's parent.

```bash
PATCH_DIR="$HOME/bench-runs/bulk/review-patches"
(cd "$PATCH_DIR/.." && sha256sum -c review-patches/SHA256SUMS)
git status --short
git rev-parse HEAD
```

For benchmark runs, apply `00-benchmark.patch` first and measure the original writer. For the current production port, use the linked PRs above. The original patches were checked against the pinned benchmark base. Apply one patch at a time, substituting the next filename after recording the current result.

```bash
patch="$PATCH_DIR/01-coalesced.patch"
git apply --check "$patch" && git apply "$patch"
git diff --check
cargo fmt -p mito2 --check
```

| Patch | Files under `src/mito2/src/series_index` | What to preserve |
|---|---|---|
| `01-coalesced.patch` | `artifact_writer.rs`, `columnar/writer.rs` | Assign offsets and validate lengths in column order before submitting one scatter/gather buffer. Preserve part rollover, abort and cleanup. |
| `02-sized.patch` | `columnar/codec.rs`, `columnar/writer.rs`, `columnar/writer/merge.rs` | Share packing decisions between flush and merge. Charge late columns for prior rows, include time bounds and allow one oversized series to stand alone. |
| `03-active.patch` | `columnar/writer.rs`, `columnar/codec.rs` | Map schema ordinals to active builders. Emit descriptors in schema order, reset slots and bound retained dictionary buffers by the 8 MiB budget. |
| `04-dict.patch` | `columnar/codec.rs`, plus crate manifest and workspace lockfile | Use `hashbrown` 0.16 to index byte ranges. Resolve hash collisions by comparing exact bytes. Preserve first-occurrence order, null code zero, empty strings and bounds. Regenerate the lockfile with Cargo if dependency versions differ. |
| `05-layout.patch` | `identity.rs`, `columnar/writer.rs` | Check each column ID before reusing its ordinal. Resolve mismatches from the schema and handle missing, unknown and reordered tags. Keep duplicate detection and UTF-8 checks. |
| `06-combined.patch` | `columnar/codec.rs` | Use independent Zstd frames at the requested level. Drop contexts above 1 MiB and shrink output before queuing to avoid retaining worst-case capacity. |

These patches reproduce the historical experiment. Applying them on top of the drafts would duplicate work.

## Reproduce on Linux

Use a paired scalar L0 fixture. Set `BULK_ROOT` to the directory containing `region-metadata.json` and `BULK_MANIFEST` to the matching manifest. The example uses window 173. Repeat with 174 and 175. Keep fixtures and exported rows local.

```bash
export BULK_ROOT="$HOME/narthex-l0/query-20261216/nx_infra_1b_1217-l0-173-175"
export BULK_MANIFEST="$(find "$BULK_ROOT" -name '*173.json' -print -quit)"
test -f "$BULK_ROOT/region-metadata.json" && test -f "$BULK_MANIFEST"
export BULK_CASES=pair,parquet BULK_RUNS=11
export BULK_INPUT="$(mktemp -d)/173.arrow"
BULK_EXPORT="$BULK_INPUT" cargo test --release -p mito2 --lib bench_bulk_write -- --ignored --nocapture --test-threads=1
```

The writer expects sorted batches. The first pair is read back to compare keys, values, timestamps and counts. The command above uses the Cargo test harness. Its absolute timings can differ from the matched standalone build in the tracker. Keep compiler flags, dependency versions, allocator, CPU affinity and storage backend fixed within each comparison.

For the frontend replay, use the separate enterprise benchmark checkout with the intended upstream revision integrated. Apply `enterprise-benchmark.patch` only if the benchmark is absent. Keep the exported environment from the writer run.

```bash
BULK_SEED=1729 BULK_REQUEST_ROWS=4096 cargo test --release -p enterprise --lib bench_frontend_bulk -- --ignored --nocapture --test-threads=1
```

- Set `BULK_DISK=1` for disk. Use `BULK_PROFILE` with an existing output directory for a separate pprof run on supported hosts.
- For the skewed writer input, set `BULK_MIXED=1 BULK_POINTS=2 BULK_SERIES=120000 BULK_TAGS=32` and export a fresh Arrow file. Point the frontend at that file.
- In the frontend, vary `BULK_LIMIT` after shuffling to change window size. Vary `BULK_REQUEST_ROWS` at fixed window size to isolate request overhead.
- Discard two warmups and report nine-trial medians. Record pair and Parquet wall time, process CPU, peak RSS, sample and series bytes, and additional live heap separately. The standalone glibc probe cannot measure the jemalloc frontend.

## Acceptance and handoff

Keep a change when it reduces combined writer time by at least 10% against its parent on the primary workload. Recheck held-out windows, disk, repeated series, wide labels and skew. Investigate CPU increases above 3% and reject sustained increases above 5% in peak RSS or 10% in extra heap. Preserve portability and thread count. If a change misses the threshold, remove it and remeasure dependent changes.

Run `cargo test --release -p mito2 --lib series_index::columnar` and the relevant frontend batch tests. Check exact-key collisions, nulls, schema changes, merge boundaries, malformed labels and failed uploads. The original run passed 47 focused checks in an isolated runner and four frontend tests. The full workspace suite and production workload validation remain outstanding.

Record future parent comparisons in the [tracker](NARTHEX_BULK_WRITE_TRACKER.md). The [#11373 comparison](NARTHEX_BULK_WRITE_TRACKER.md#id-only-samples-in-pr-11373) is separate from this stack. Samples shrink on every input tested. The [follow-up comparison](NARTHEX_BULK_WRITE_TRACKER.md#repeated-id-fix-in-pr-11373) covers the CPU fix at 8–32 points with both key types.

### Repeated IDs in [#11373](https://github.com/GreptimeTeam/greptimedb/pull/11373)

The [new measurements](NARTHEX_BULK_WRITE_TRACKER.md#repeated-id-fix-in-pr-11373) include #11387. Sharing ID runs in [de83dbcbd](https://github.com/evenyag/greptimedb/commit/de83dbcbd9c2c22cd14caec70e1f4ad465625acc) and guarding collisions in [d3c7356ff](https://github.com/evenyag/greptimedb/commit/d3c7356ff3b0af6756efa4aa937e7b0000a4322d) cut 16-point Binary pair time from 338 to 232 ms, below the 252 ms full-key base. All six repeated cases beat the matched full-key writer. On the three synthetic one-point windows, the final writer was 4.2–4.5% slower than the earlier ID-only code in an interleaved check and 13.4–16.9% faster than full keys in the main run. Keep the collision guard before both sample and series statistics. Full-key fallback is possible only for legacy samples. Old readers cannot consume the new sample layouts or typed frames.

The [post-merge recheck and collision experiments](NARTHEX_BULK_WRITE_TRACKER.md#collision-guard-and-upstream-recheck) use both #11387 and #11389. ID-only writes saved 19.3–21.1% versus full keys across A/B/C and kept the 43.0–43.3% sample size reduction. Two further collision handling experiments stayed out of the PR. Checking order within runs helped mostly short Binary series. Reusing key bytes reduced peak heap during filtering but saved less than 5% in time.
