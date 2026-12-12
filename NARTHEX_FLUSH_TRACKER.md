# Bring Narthex flush cost close to flat Parquet

Baseline for code review is [upstream main at 9877c5e9](https://github.com/GreptimeTeam/greptimedb/tree/9877c5e9ccfec087329105d8db6c725638acf4b9), including [#11061](https://github.com/GreptimeTeam/greptimedb/pull/11061). Start implementation on a separate branch. Record the exact base before measuring.

**Goal** — reduce both CPU and elapsed time to produce the complete samples and series files from the same sorted metric rows that feed flat Parquet. Report both ratios to Parquet. Keep synchronous publication, existing bytes on disk readable, and keys in samples. No query benchmark or full ingestion required.

## Measurement checklist

- [x] Trace both write paths. The earlier comparison measured deferred vs inline Narthex indexing. The Parquet gap remains unmeasured.
- [ ] Materialize one L0 into immutable flat batches once, preserving sparse key bytes, ordering, sequence policy, op type, timestamps, values and batch boundaries. Check row and exact series counts. Keep decoding, source setup and output cleanup outside timing.
- [ ] Add a crate-local benchmark for the streaming path. Follow [flush.rs](src/mito2/src/flush.rs#L970) and call [write_samples](src/mito2/src/sst/narthex.rs#L124) with build_series=true. Assert both outputs exist. Generic [write_sst_inner](src/mito2/src/access_layer.rs#L455) passes false for Narthex and would undercount. Compare against flat Parquet through write_sst_with_context with matching settings. Document auxiliary index policy and include its cost where enabled.
- [ ] Use fresh writers and destinations, include finalization and all writes, and consume outputs. Start with an in-memory object store. Repeat on local disk. Warm up and interleave at least five measurements per arm. Report median, spread, process CPU, bytes per output, peak memory and ratios. Keep profiler runs separate.
- [ ] Time identity decoding, block formation, dictionary work, compression, samples and sink completion. Distinguish nested timers. Measure samples alone for attribution only. For [pre-encoded parts](src/mito2/src/flush.rs#L1044) include upstream encoding as well as upload and write_bulk_series in a separate comparison.
- [ ] Validate with a small fresh database per format and manual flush. Confirm which path ran and account for any automatic flushes. Keep the writer and SQL results separate.

| Revision / sink | Wall ms | CPU ms | Samples or Parquet bytes | Series bytes | Wall / flat | CPU / flat |
|---|---:|---:|---:|---:|---:|---:|
| Flat Parquet | pending | | | — | 1 | 1 |
| Narthex baseline, both files | pending | | | | | |
| Narthex optimized, both files | pending | | | | | |

## Experiments in priority order

1. [Identity decoding](src/mito2/src/series_index/identity.rs#L212) validates labels and then probes every configured tag. Try a checked traversal of present labels with a writer-local column ID to ordinal map. Avoid per-label owned strings where lifetimes allow.
2. [Block encoding](src/mito2/src/series_index/columnar/writer.rs#L441) traverses rows by column. Try appending directly into reusable block-local column builders with sparse null runs and dictionary IDs. Measure allocation count and memory alongside CPU.
3. Share series boundary detection across consumers where profitable. Keep exact identity and label handling separate from how the samples encoder stores a key. A future keyless samples format needs its own design and compatibility review.

- [ ] Compare each change independently. Preserve collision handling, missing vs empty values, malformed-key rejection, schema evolution, cross-batch series, ordering and sequence semantics. Round-trip both outputs and exercise cancellation, retry and ambiguous commits. Follow repository validation guidance. Record the residual gap and the next measured bottleneck.
