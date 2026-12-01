"""Extract the production's batch comparison and discovery encoding into a real-index probe."""
from pathlib import Path

source = Path.home() / "bench-runs/o11ybench/narthex-e6784fbfb-setup/source"
prepared = (source / "src/mito2/src/read/series_scan/prepared.rs").read_text()
comparison = prepared[prepared.index("fn same_series_rows("):prepared.index("struct Candidate {")]
cache = prepared[prepared.index("                if reuse_discovery_batches {"):prepared.index("                let mut duplicate_rows = 0_u64;")]
columns = prepared[prepared.index("                let table = batch"):prepared.index("                let label_batch =")]
columns = columns.replace("candidates.contains_key(", "candidates.contains(")
p = Path("direct-raw-input-probe-source/src/mito2/src/test_util.rs")
marker = "\n// Real-index discovery benchmark hooks.\n"
p.write_text(p.read_text().split(marker, 1)[0].split("\nfn same_series_rows(", 1)[0] + marker)
with p.open("a") as f:
    f.write(comparison)
    f.write("""
pub async fn load_discovery_probe(
    root: &std::path::Path,
    files: Vec<crate::sst::file::FileMeta>,
    table: u32,
) -> crate::error::Result<Vec<Vec<datatypes::arrow::record_batch::RecordBatch>>> {
    use crate::error::OpenDalSnafu;
    use crate::series_index::columnar::reader::ColumnarReader;
    use crate::series_index::format::{FormatReader, SeriesReadRequest};
    use crate::sst::file::FileHandle;
    use crate::sst::file_purger::NoopFilePurger;
    use futures::TryStreamExt;
    use snafu::ResultExt;

    let store = ObjectStore::new(Fs::default().root(root.to_str().unwrap())).context(OpenDalSnafu)?;
    let mut groups = Vec::new();
    for file in files {
        let reader = ColumnarReader::open(
            store.clone(), FileHandle::new(file, Arc::new(NoopFilePurger)), "",
        ).await?;
        let projection = reader.schema().fields().iter().map(|f| f.name().clone()).collect();
        let rows = reader.read(SeriesReadRequest {
            projection, table_id: Some(table), ..Default::default()
        })?.try_collect().await?;
        groups.push(rows);
    }
    Ok(groups)
}

pub fn bench_discovery_probe(
    groups: &[Vec<datatypes::arrow::record_batch::RecordBatch>],
    reuse_discovery_batches: bool,
    verify: bool,
) -> crate::error::Result<(f64, usize, u64, u64, u64)> {
    use std::collections::BTreeSet;
    use std::hash::{Hash, Hasher};
    use std::time::Instant;
    use datatypes::arrow::array::{Array, StringArray, UInt32Array, UInt64Array};
    use datatypes::arrow::record_batch::RecordBatch;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer};
    use datatypes::value::ValueRef;
    use mito_codec::row_converter::SparsePrimaryKeyCodec;
    use store_api::metric_engine_consts::{DATA_SCHEMA_TABLE_ID_COLUMN_NAME, DATA_SCHEMA_TSID_COLUMN_NAME};
    use crate::series_index::format;
    use crate::series_index::identity::ExactSeriesKey;

    let invalid = |reason: &str| crate::error::InvalidRecordBatchSnafu {
        reason: reason.to_string(),
    }.build();
    let mut candidates = BTreeSet::new();
    let discovery_memory = MemoryConsumer::new("ColumnarDiscoveryProbe")
        .register(&Arc::new(GreedyMemoryPool::new(64 * 1024 * 1024)) as &Arc<dyn datafusion::execution::memory_pool::MemoryPool>);
    let mut discovery_batches: Vec<(RecordBatch, usize)> = Vec::new();
    let mut preparation_metrics = crate::metrics::ColumnarReadMetrics::default();
    let mut encoded = 0;
    let started = Instant::now();
    for group in groups {
        let Some(first) = group.first() else { continue; };
        let mut tags = first.schema().fields().iter().skip(3)
            .map(|field| Ok((format::field_id(field)?, field.name().clone())))
            .collect::<crate::error::Result<Vec<_>>>()?;
        tags.sort_unstable_by(|a,b| a.1.cmp(&b.1));
        for (pos, batch) in group.iter().enumerate() {
            let started = Instant::now();
            let mut discovery_position = pos;
""")
    f.write(cache.replace("same_series_rows(previous, &batch)", "same_series_rows(previous, batch)"))
    f.write("                let mut duplicate_rows = 0_u64;\n")
    f.write(columns.replace("invalid(e.to_string())", "invalid(&e.to_string())"))
    f.write("""
            encoded += encoded_key_bytes;
            std::hint::black_box(duplicate_rows);
            candidates.extend(fresh.into_iter().map(|(key, _)| key));
        }
    }
    let elapsed = started.elapsed().as_secs_f64() * 1000.;
    let mut digest = std::hash::DefaultHasher::new();
    if verify {
        for key in &candidates { key.bytes().hash(&mut digest); }
    }
    Ok((elapsed, candidates.len(), digest.finish(), encoded,
        *preparation_metrics.counts.get("prepare_duplicate_batches").unwrap_or(&0)))
}
""")
p.write_text(p.read_text().replace('fn same_series_rows(left: &RecordBatch, right: &RecordBatch)', 'fn same_series_rows(left: &datatypes::arrow::record_batch::RecordBatch, right: &datatypes::arrow::record_batch::RecordBatch)').replace('field.name() == ROW_COUNT_COLUMN', 'field.name() == crate::series_index::ROW_COUNT_COLUMN').replace('    let discovery_memory = MemoryConsumer::new("ColumnarDiscoveryProbe")\n        .register(&Arc::new(GreedyMemoryPool::new(64 * 1024 * 1024)) as &Arc<dyn datafusion::execution::memory_pool::MemoryPool>);', '    let pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool> = Arc::new(GreedyMemoryPool::new(64 * 1024 * 1024));\n    let discovery_memory = MemoryConsumer::new("ColumnarDiscoveryProbe").register(&pool);').replace('            let mut discovery_position = pos;','            let discovery_position = pos;').replace('                    discovery_position += 1;\n', ''))
