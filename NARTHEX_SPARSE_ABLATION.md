# Which sparse writer changes earn their cost?

[Tracker](NARTHEX_SPARSE_WRITER_TRACKER.md) · [Case summaries](ABLATION_RESULTS.csv) · [Timing and allocation trials](ABLATION_TRIALS.csv) · [Complete writer trials](ABLATION_FLUSH.csv)

**Decision** · Remove the extra key scan near the block limit. Keep sparse block sizing, active-ordinal iteration and builder reuse. Keep null-array sharing in its own reader commit. PR 2 stays unchanged.

## Removing one change at a time

These comparisons use one [release binary](https://github.com/evenyag/greptimedb/commit/cab5d7f1c). Wall time is the median of seven trials after two warmups. Savings compare the enabled feature with its disabled control on the same workload. The 10% cutoff applies to a material workload for that change. The effects overlap and cannot be added.

| Feature | Workload | Without ms | With ms | Saved | Action |
|---|---|---:|---:|---:|---|
| Budget active labels and code vectors | 1M disjoint series | 10,917.0 | 464.1 | 95.7% | Keep |
| Reuse cleared dictionaries | 1M disjoint series | 519.0 | 464.1 | 10.6% | Keep |
| Reuse cleared dictionaries | 64 rows per table | 208.1 | 174.1 | 16.4% | Keep |
| Iterate active ordinals | 1M disjoint series | 467.4 | 464.1 | 0.7% | Small here |
| Iterate active ordinals | 50k physical tags, 10 rows per table | 196.8 | 149.1 | 24.2% | Keep for short tables |
| Count exact tags near the byte limit | 1M disjoint series | 455.4 | 464.1 | −1.9% | Remove |
| Count exact tags near the byte limit | 128-byte values | 19.2 | 20.5 | −6.7% | Remove |
| Share absent-tag arrays | Read all 10k tags, 4,096 rows | 1,088.6 | 311.1 | 71.4% | Keep separately |

**What the simplified writer gives up.** The upper bound assumes every possible label could introduce a new column. The writer can close blocks early. With 25,000 series and repeating 128-byte values this grew the series file from 16,182 to 24,272 bytes (6 → 11 blocks). Peak tracked builder capacity fell from 151 to 111 KiB. On the original fixture the file grew 0.34% (3,850,474 → 3,863,444 bytes). On the disjoint fixture it stayed at 1,501,540 bytes.

## Interactions

Series-only wall ms. The three turnover cases each have 1,000 logical tables and ten active tags per table. The first two use 10,000 physical tags and the last uses 50,000. Dense uses 100 of 100 tags over 10,000 series. The scan control still records the touched IDs but traverses the entire schema on encode and reset. Dropping builders clears the pool each block, including cached label bytes.

| Variant | 1,000 rows/table | 64 rows/table | 10 rows/table | Dense |
|---|---:|---:|---:|---:|
| full, original candidate | 464.1 | 174.1 | 149.1 | 38.7 |
| upper, no exact scan | 455.4 | 172.6 | 146.6 | 38.8 |
| lean, upper + discard builders | 516.3 | 208.8 | 156.6 | 43.2 |
| compact, upper + scan schema | 463.2 | 185.2 | 197.7 | 39.7 |
| simple, upper + discard + scan | 524.8 | 216.9 | 205.5 | 43.4 |
| count, always count labels before append | 538.3 | 176.3 | 154.4 | 46.2 |

After removing exact counting, reuse still saves 11.8% on a million disjoint series. Iterating active ordinals still saves 25.8% on the shortest tables. Keeping both costs about 45 KiB of retained dictionary buffers in the million-series case. Discarding builders reduces that to zero at each boundary.

## Complete local-disk writer

Same binary, each path in a fresh process. Two warmups and seven timed runs. Both cases contain one million rows. Bulk total includes sample encoding, upload and series publication. The series-only savings above do not include the time spent encoding samples.

| Input | Path | Full ms | Upper only ms | Change |
|---|---|---:|---:|---:|
| Disjoint | Streaming | 826.9 | 812.1 | −1.8% |
| Disjoint | Encoded flush | 536.1 | 542.4 | +1.2% |
| Disjoint | Bulk total | 1,485.9 | 1,509.5 | +1.6% |
| Original | Streaming | 474.3 | 472.0 | −0.5% |
| Original | Encoded flush | 260.6 | 260.2 | −0.2% |
| Original | Bulk total | 814.5 | 824.0 | +1.2% |

## Reproduction

Use the [same host settings and build commands](NARTHEX_SPARSE_REPLAY.md) at `cab5d7f1c`, then run [ablate.sh](ablate.sh) and [ablate-flush.sh](ablate-flush.sh) with the test binary as the first argument. Export `FLUSH_FIXTURE` for the complete writer script. The extra cases use 128-byte repeating values, 25k unique series, and shorter logical tables. The CSV input field records the generator parameters. The physical variant restores the PR 2 byte formula with the pool and active ordinals still enabled. The unshared variant allocates missing arrays individually. All runs used one host without added parallelism. Results are local writer benchmarks and do not establish live ingestion or remote store latency.

## Validation

The release ablation binary with `SP_UPPER=1` passed 3,270 mito2 library tests with three ignored. The old reader at `9877c5e9c` verified all 406,610 series and 7,290,537 labels in both streaming and bulk exports from this setting. The file version is unchanged. This checks the original replay fixture only.

The [production change](https://github.com/evenyag/greptimedb/commit/37ebdf930) uses the same upper-bound calculation. Clippy passed on the production mito2 library and tests with warnings denied. Two interrupted builds prevented an independent release rerun, so all simplified timings above come from the paired ablation. The 128-byte case requires the ablation generator.
