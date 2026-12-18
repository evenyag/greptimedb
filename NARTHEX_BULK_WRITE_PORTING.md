# Porting the Narthex bulk writer changes

[Results report](NARTHEX_BULK_WRITE_REPORT.md) · [Live tracker on evenyag/greptimedb](https://github.com/evenyag/greptimedb/blob/docs/narthex-bulk-write-tracker/NARTHEX_BULK_WRITE_TRACKER.md) · [Original measurements](https://github.com/evenyag/greptimedb/blob/eda6564125b4b560f685f7e0cdebbbadbdaa9a30/NARTHEX_BULK_WRITE_TRACKER.md)

## Starting point

The upstream base is [79f3ff7ad](https://github.com/GreptimeTeam/greptimedb/commit/79f3ff7adfd62f47769527676e1e73e150e878f8). The six production changes live in the uncommitted upstream worktree at `~/bulk-write` on the benchmark host. The local patch bundle is in `~/bench-runs/bulk/review-patches`. Logs and profiles are in its parent directory. If working elsewhere, obtain the bundle from the benchmark host. The documentation branch contains measurements and instructions only. Its local-row links identify measurement commits, so do not cherry-pick those commits for code.

Use a clean, independent upstream checkout. The enterprise checkout has a separate benchmark-only patch. Leave its submodule pointers unchanged. The writer still stores full primary keys in samples and uses the existing wire version.

## Apply and measure in order

From the root of the clean upstream checkout, set the bundle location and verify the files. The checksum list uses paths relative to the bundle's parent.

```bash
PATCH_DIR="$HOME/bench-runs/bulk/review-patches"
(cd "$PATCH_DIR/.." && sha256sum -c review-patches/SHA256SUMS)
git status --short
git rev-parse HEAD
```

For benchmark runs, apply `00-benchmark.patch` first and measure the original writer. For a production-only port, begin at 01. Both sequences were checked against the pinned base. Apply one patch at a time, substituting the next filename after recording the current result.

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

Check for equivalent work before applying patches to a newer branch. [#27](https://github.com/evenyag/greptimedb/pull/27) overlaps 02–03 and was stacked on [#11192](https://github.com/GreptimeTeam/greptimedb/pull/11192), which overlaps 05. [#11354](https://github.com/GreptimeTeam/greptimedb/pull/11354) overlaps 06. Port only missing behavior and remeasure against the actual parent.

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

When implementation commits are published, add each source link and parent comparison to the [tracker](NARTHEX_BULK_WRITE_TRACKER.md). Keep any future ID-only sample experiment separate so its effect can be attributed independently.
