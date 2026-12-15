# Sparse writer reproduction

[Results](NARTHEX_SPARSE_WRITER_TRACKER.md) · [Per-case medians](SPARSE_RESULTS.csv) · [Writer trials and capacity samples](SPARSE_TRIALS.csv) · [Complete flush trials](SPARSE_FLUSH.csv)

Use the benchmark branch in [evenyag/greptimedb](https://github.com/evenyag/greptimedb/tree/bench/narthex-sparse-writer). The sparse cases generate all inputs locally. The optional original fixture is the 1M-row subset from the earlier handoff.

| Benchmark revision | CSV variant | Change from PR 2 |
|---|---|---|
| [31b84033d](https://github.com/evenyag/greptimedb/commit/31b84033d) | base | PR 2 at fbfcde2ae plus harness and instrumentation |
| [3e62407f0](https://github.com/evenyag/greptimedb/commit/3e62407f0) | modes | First combined experiment with a temporary list of borrowed labels |
| Same | active | Track touched ordinals with per-tag retention and original sizing |
| Same | pool | Track touched ordinals and reuse builders with original sizing |
| Same | sizing | Sparse sizing with per-ordinal retention and whole-schema encoding and cleanup loops |
| Same | cache0 / cache288 | Combined experiment with cache disabled or limited to one slot per column |
| Same | shared | Combined experiment with shared all-null string arrays |
| [06f6d36b9](https://github.com/evenyag/greptimedb/commit/06f6d36b9) | final | Direct append with exact preflight near the limit, pooled active columns and shared nulls |

## Method

- Host was an 8-vCPU AMD EPYC 7T83, about 15 GiB RAM, 64-bit Linux, Rust 1.98.1. Runs were serial without SIMD-specific flags, extra workers or CPU profiling. The complete harness uses the same streaming and bulk paths as the original writer review. Local disk includes object-store writes with the host page cache. No remote network or WAL timing.
- The generator orders keys by table and TSID. Each logical table starts at TSID zero, with one sample per series and 12-byte hexadecimal values generated from `(v * 65537 + j) XOR 42` for label position `j`. The default cycles through 16 values. The alternatives use constant, alternating and globally unique values. Zero-padded names preserve key order on reconstruction. The same keys drive every width. One writer spans all table boundaries.
- The width sweep uses 100k series per case. The turnover cases use 1,000 tables of 1,000 series. Promotion uses 100 tables with 5, 10, 50 or 100 tags each. Retention uses 100 tags in the first table, then five either reused or replaced per table. Rotation advances ten ordinals every row for 4,000 rows. Late labels replace the ten ordinals every 1,024th row. Dense uses all 100 tags in 10k series. Read comparisons use 4,096 series with one or all tags projected.
- Timed series runs include writer construction, appends, encoding, metadata and finish on a memory store. Setup generates keys first. Two warmups precede seven measured trials, with a new store and writer each time. Block clocks and split counters remain on. Separate single-run processes set `SP_STATS=1` to collect hit counts and sample capacities before and after every cleanup. Their elapsed times include extra scans and are excluded from timing medians.
- Capacity counters are maxima over blocks, including the maximum after cleanup. They cover dictionary entries, code buffers, lookup capacity and cache slots plus their byte buffers. Cache KiB uses 32 bytes per slot plus buffer capacities. These are estimates, excluding allocator overhead, boxed string data in the lookup, outer vectors and hash control bytes. Samples at the block boundary do not capture transient reallocation spikes. The process HWM includes inputs and metadata. Do not add it to these counters.
- The read harness verifies reconstructed keys and counts, then streams narrow and full projections without retaining batches. It resets Linux RSS high-water marks before each phase. Earlier allocations can remain resident. Process RSS comparisons use fresh processes for each case and variant.
- Full flush compares one million rows, 8,192-row input batches and default compression. Each path and sink starts in a separate process. Iteration zero checks sample values, keys, counts, timestamps, sequences and operations. Iterations 2–8 supply the medians. In the CSV, FLUSH rows contain wall ms, CPU ms, sample bytes, series bytes and peak RSS KiB. PHASE rows contain encoding, staging, upload, series write, aggregate flush and flush CPU, all in ms. Independent medians need not sum.

## Commands

Fetch the benchmark branch. Run the following in a clean checkout of each benchmark revision. The last command applies only to the middle revision. The sweep and complete writer commands apply to all three.

```bash
set -euo pipefail
export CARGO_PROFILE_RELEASE_INCREMENTAL=true CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_PROFILE_RELEASE_BUILD_OVERRIDE_DEBUG=0
cargo --config 'profile.release.package.mito2.debug=1' --config 'profile.release.package.mito-codec.debug=1' test --release -p mito2 -p mito-codec --lib --no-run -j 6 2>&1 | tee /tmp/sparse-build.log
bin=$(sed -n 's/.*Executable unittests .* (\(.*\/mito2-[a-f0-9]*\)).*/\1/p' /tmp/sparse-build.log | head -1)
out=$(git rev-parse --short HEAD)
# Optionally export FLUSH_FIXTURE pointing to the handoff containing current/.
bash sweep.sh "$bin" "$out"
bash flush.sh "$bin" "$out"
# Only on 3e62407f0
bash variants.sh "$bin"
```

Download [sweep.sh](sweep.sh), [flush.sh](flush.sh) and [variants.sh](variants.sh) from this tracker branch. Each writes a separate file per case. In the SP lines the first two fields after the prefix are the comma-separated input specification and iteration. Remaining fields follow [the raw CSV header](SPARSE_TRIALS.csv) starting at `ms`. The input tuple gives width, table count, rows per table, active tag count, layout and value distribution.
