// Copyright 2023 Greptime Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::ffi::OsString;
use std::fs;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::{BufReader, Read};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion_expr::{Expr, col, lit};
use datatypes::arrow::array::{
    Array, BinaryArray, Float64Array, TimestampMillisecondArray, UInt8Array, UInt64Array,
};
use datatypes::series::samples::SampleRef;
use object_store::{ObjectStore, services::Fs};
use serde::Deserialize;
use store_api::metadata::RegionMetadataRef;
use store_api::metric_engine_consts::{
    DATA_SCHEMA_TABLE_ID_COLUMN_NAME as TABLE_ID_COLUMN,
    DATA_SCHEMA_TSID_COLUMN_NAME as TSID_COLUMN,
};
use store_api::region_engine::{PreparedSeriesSource, QueryScanContext, RegionScanner};
use store_api::region_request::PathType;
use store_api::storage::FileId;

use super::*;
use crate::access_layer::AccessLayer;
use crate::config::MitoConfig;
use crate::manifest::manager::{RegionManifestManager, RegionManifestOptions};
use crate::metrics::{COLUMNAR_READ_BYTES, COLUMNAR_READ_COUNT, READ_STAGE_ELAPSED};
use crate::read::flat_projection::FlatProjectionMapper;
use crate::read::read_columns::ReadColumns;
use crate::read::scan_region::{PredicateGroup, ScanInput};
use crate::read::series_scan::{SeriesScan, new_partition_metrics};
use crate::region::ManifestStats;
use crate::series_index::format::FormatWriter;
use crate::series_index::samples::{ColumnarSamplesFormat, writer::SamplesWriter};
use crate::sst::file::{FileFormat, FileHandle, FileMeta};
use crate::sst::file_metadata::FileMetadataInterner;
use crate::sst::file_purger::NoopFilePurger;
use crate::sst::index::{intermediate::IntermediateManager, puffin_manager::PuffinManagerFactory};
use crate::sst::parquet::format::PrimaryKeyArray;

#[derive(Deserialize)]
struct Conversion {
    parts: Vec<ConvertedPart>,
    unique_ids: usize,
}

#[derive(Deserialize)]
struct ConvertedPart {
    source: PathBuf,
    output: PathBuf,
    source_bytes: u64,
    file_size: u64,
    tail_size: u64,
}

struct Fixture {
    access: Arc<AccessLayer>,
    files: Vec<FileHandle>,
    indexes: Vec<FileHandle>,
    metadata: RegionMetadataRef,
    append_mode: bool,
    id_only: bool,
}

impl Fixture {
    fn scanner(&self, predicates: &[Expr], compaction: bool) -> Result<SeriesScan> {
        let projection: Vec<_> = if compaction {
            (0..self.metadata.column_metadatas.len()).collect()
        } else {
            self.metadata
                .column_metadatas
                .iter()
                .enumerate()
                .filter(|(_, column)| {
                    matches!(
                        column.column_schema.name.as_str(),
                        "greptime_value" | "greptime_timestamp"
                    )
                })
                .map(|(index, _)| index)
                .collect()
        };
        let read_columns = ReadColumns::new(
            self.metadata
                .column_metadatas
                .iter()
                .filter(|c| {
                    compaction
                        || matches!(
                            c.column_schema.name.as_str(),
                            "greptime_value" | "greptime_timestamp"
                        )
                        || predicates.iter().any(|p| {
                            p.column_refs()
                                .iter()
                                .any(|col| col.name == c.column_schema.name)
                        })
                })
                .map(|c| c.column_id),
        );
        let mapper =
            FlatProjectionMapper::new_with_read_columns(&self.metadata, projection, read_columns)?;
        Ok(SeriesScan::new(
            ScanInput::builder(self.access.clone(), mapper)
                .with_files(self.files.clone())
                .with_narthex_format(true)
                .with_narthex_series_indexes(self.indexes.clone())
                .with_predicate(PredicateGroup::new(&self.metadata, predicates)?)
                .with_append_mode(self.append_mode)
                .with_filter_deleted(!compaction)
                .with_compaction(compaction)
                .build(),
        ))
    }

    async fn prepare(
        &self,
        predicates: &[Expr],
        compaction: bool,
    ) -> Result<Arc<ColumnarPreparedSource>> {
        self.prepare_with_context(predicates, compaction, QueryScanContext::default())
            .await
    }

    async fn prepare_with_context(
        &self,
        predicates: &[Expr],
        compaction: bool,
        query: QueryScanContext,
    ) -> Result<Arc<ColumnarPreparedSource>> {
        let scanner = self.scanner(predicates, compaction)?;
        let metrics = ExecutionPlanMetricsSet::new();
        if self.id_only {
            let encoded_keys = COLUMNAR_READ_BYTES.with_label_values(&["prepare_encoded_keys"]);
            let before = encoded_keys.get();
            let labels = if compaction {
                RawLabelSource::Explicit
            } else {
                self.labels()
            };
            let raw = if compaction {
                RawScanPreparation {
                    schema: Arc::new(datatypes::series::samples::SeriesSchema {
                        fields: Vec::new().into(),
                        eval_grid: None,
                    }),
                    fields: Vec::new(),
                    predicates: Vec::new(),
                }
            } else {
                scanner
                    .prepare_raw_scan(&labels)
                    .map_err(|e| invalid(e.to_string()))?
                    .ok_or_else(|| invalid("fixture does not support native prepared series"))?
            };
            let source = ColumnarPreparedSource::prepare(
                scanner.stream_ctx.clone(),
                scanner
                    .properties
                    .partitions
                    .iter()
                    .flatten()
                    .copied()
                    .collect(),
                labels,
                raw,
                new_partition_metrics(
                    &scanner.stream_ctx,
                    false,
                    &metrics,
                    0,
                    &scanner.metrics_list,
                ),
                query.memory_pool,
                true,
            )
            .await?;
            assert_eq!(
                encoded_keys.get(),
                before,
                "ID-only preparation encoded an exact key"
            );
            if !compaction && !source.direct_raw_output() {
                return Err(invalid(
                    "ID-only benchmark requires raw series output with explicit labels",
                ));
            }
            return Ok(Arc::new(source));
        }
        if compaction {
            let partitions = scanner.stream_ctx.partition_ranges();
            return scanner
                .prepared
                .prepare_batches(
                    scanner.stream_ctx.clone(),
                    partitions,
                    new_partition_metrics(
                        &scanner.stream_ctx,
                        false,
                        &metrics,
                        0,
                        &scanner.metrics_list,
                    ),
                    query.memory_pool,
                )
                .await;
        }

        let labels = self.labels();
        scanner
            .prepare_series(&query, &metrics, &labels)
            .await
            .map_err(|error| invalid(error.to_string()))?
            .ok_or_else(|| invalid("fixture does not support native prepared series"))?;
        Ok(scanner
            .prepared
            .source
            .get()
            .unwrap()
            .as_ref()
            .unwrap()
            .clone())
    }
    fn labels(&self) -> RawLabelSource {
        let logical_tags = ["cluster", "namespace", "pod"]
            .iter()
            .filter_map(|name| {
                self.metadata.column_by_name(name).map(|column| {
                    store_api::region_engine::BoundTag {
                        column_id: column.column_id,
                        name: Arc::from(*name),
                    }
                })
            })
            .collect::<Vec<_>>()
            .into();
        RawLabelSource::PrimaryKey {
            metric_name: Arc::from("fixture"),
            physical_metadata: self.metadata.clone(),
            logical_tags,
        }
    }
}

fn fs_store(path: &Path) -> object_store::Result<ObjectStore> {
    ObjectStore::new(Fs::default().root(path.to_str().unwrap()))
}

fn read_key_audit(
    path: &Path,
    source: &ColumnarPreparedSource,
    count: usize,
) -> std::result::Result<BTreeSet<MetricSeriesId>, Box<dyn Error>> {
    let mut index = BTreeMap::new();
    for candidate in source.candidates.iter() {
        let id = candidate.key.id();
        index
            .entry(id)
            .and_modify(|key| *key = None)
            .or_insert(Some(&candidate.key));
    }
    let mut input = BufReader::new(fs::File::open(path)?);
    let mut ids = BTreeSet::new();
    let mut key = Vec::new();
    for _ in 0..count {
        let mut header = [0; 16];
        input.read_exact(&mut header)?;
        let id = MetricSeriesId {
            table_id: u32::from_le_bytes(header[..4].try_into()?),
            tsid: u64::from_le_bytes(header[4..12].try_into()?),
        };
        key.resize(u32::from_le_bytes(header[12..].try_into()?) as usize, 0);
        input.read_exact(&mut key)?;
        let expected = index
            .get(&id)
            .ok_or_else(|| format!("ID missing from index: {id:?}"))?
            .ok_or_else(|| format!("ambiguous ID in index: {id:?}"))?;
        assert_eq!(expected.bytes(), key, "index key differs for {id:?}");
        assert!(ids.insert(id), "duplicate audit ID: {id:?}");
    }
    assert_eq!(0, input.read(&mut [0])?, "unexpected audit data");
    Ok(ids)
}

#[derive(Debug, Default, PartialEq, Eq)]
struct ScanResult {
    rows: usize,
    groups: usize,
    digest: u64,
}

fn identity_for_digest(key: &[u8], id_only: bool) -> MetricSeriesId {
    if id_only {
        return SampleIdentity::decode_id(key)
            .expect("ID-only output must carry a compact identity");
    }
    let (table_id, tsid) =
        mito_codec::row_converter::sparse::read_prevalidated_series_ids(key).unwrap();
    MetricSeriesId { table_id, tsid }
}

fn sample_metrics() -> BTreeMap<&'static str, f64> {
    [
        (
            "payload_reads",
            COLUMNAR_READ_COUNT
                .with_label_values(&["payload_reads"])
                .get() as f64,
        ),
        (
            "fetched_bytes",
            COLUMNAR_READ_BYTES.with_label_values(&["fetched"]).get() as f64,
        ),
        (
            "metadata_ms",
            READ_STAGE_ELAPSED
                .with_label_values(&["columnar_metadata_wall"])
                .get_sample_sum()
                * 1000.0,
        ),
        (
            "fetch_ms",
            READ_STAGE_ELAPSED
                .with_label_values(&["columnar_payload_fetch_wall"])
                .get_sample_sum()
                * 1000.0,
        ),
        (
            "decode_ms",
            READ_STAGE_ELAPSED
                .with_label_values(&["columnar_decode"])
                .get_sample_sum()
                * 1000.0,
        ),
    ]
    .into_iter()
    .collect()
}

fn sample_metrics_delta(before: &BTreeMap<&'static str, f64>) -> BTreeMap<&'static str, f64> {
    sample_metrics()
        .into_iter()
        .map(|(key, after)| (key, after - before[key]))
        .collect()
}

async fn scan(
    source: &ColumnarPreparedSource,
    validate: bool,
) -> std::result::Result<ScanResult, Box<dyn Error>> {
    let mut stream = source.read_series(0..source.num_series())?;
    let mut result = ScanResult::default();
    let mut hash = DefaultHasher::new();
    let mut previous = None;
    while let Some(chunk) = stream.try_next().await? {
        result.rows += chunk.time.len();
        result.groups += usize::from(chunk.is_last);
        if validate {
            let values = chunk.fields.get(0).unwrap();
            let id = identity_for_digest(chunk.primary_key.as_slice(), source.benchmark_id_only);
            let labels = chunk
                .metric
                .as_ref()
                .expect("native benchmark requires explicit labels");
            if previous != Some(id) {
                id.hash(&mut hash);
                labels.name().hash(&mut hash);
                for label in labels.tags() {
                    label.name.hash(&mut hash);
                    label.value.hash(&mut hash);
                }
                previous = Some(id);
            }
            for (i, time) in chunk.time.as_buffer().iter().enumerate() {
                time.hash(&mut hash);
                match values.sample(i) {
                    SampleRef::Float(v) => Some(v.to_bits()).hash(&mut hash),
                    SampleRef::Missing => None::<u64>.hash(&mut hash),
                    _ => return Err("expected Float64 samples".into()),
                }
            }
        }
    }
    if validate {
        result.digest = hash.finish();
    }
    Ok(result)
}

struct CompactionResult {
    scan: ScanResult,
    bytes: u64,
    parts: usize,
    prepare_ms: f64,
    work_ms: f64,
    write_ms: f64,
}

async fn compact(
    fixture: &Fixture,
    ids: &BTreeSet<MetricSeriesId>,
    scratch: &ObjectStore,
    keyless: bool,
    validate: bool,
) -> std::result::Result<CompactionResult, Box<dyn Error>> {
    let start = Instant::now();
    let source = fixture.prepare(&[], true).await?;
    let source = source.select_benchmark_candidates(ids, false)?;
    let prepare_ms = start.elapsed().as_secs_f64() * 1000.0;
    let work = Instant::now();
    let id = FileId::random();
    let mut writer = Box::new(SamplesWriter::new(
        ColumnarSamplesFormat::default(),
        fixture.metadata.clone(),
        scratch.clone(),
        &format!("compaction/{id}/"),
        id,
        id,
    )?);
    if keyless {
        writer.omit_benchmark_sample_keys(true)?;
    }
    let mut stream = source.read_batches(0..source.num_series())?;
    let mut result = ScanResult::default();
    let mut hash = DefaultHasher::new();
    let mut write_time = work.elapsed();
    while let Some(batch) = stream.try_next().await? {
        result.rows += batch.num_rows();
        if validate {
            let n = batch.num_columns();
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            let times = batch
                .column(n - 4)
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .unwrap();
            let keys = batch
                .column(n - 3)
                .as_any()
                .downcast_ref::<PrimaryKeyArray>()
                .unwrap();
            let key_values = keys
                .values()
                .as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap();
            let sequences = batch
                .column(n - 2)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();
            let ops = batch
                .column(n - 1)
                .as_any()
                .downcast_ref::<UInt8Array>()
                .unwrap();
            for i in 0..batch.num_rows() {
                identity_for_digest(key_values.value(keys.keys().value(i) as usize), keyless)
                    .hash(&mut hash);
                times.value(i).hash(&mut hash);
                (!values.is_null(i))
                    .then(|| values.value(i).to_bits())
                    .hash(&mut hash);
                sequences.value(i).hash(&mut hash);
                ops.value(i).hash(&mut hash);
            }
        }
        let write_started = Instant::now();
        writer.write(&batch).await?;
        write_time += write_started.elapsed();
    }
    let write_started = Instant::now();
    let output = writer.finish().await?;
    write_time += write_started.elapsed();
    let work_ms = work.elapsed().as_secs_f64() * 1000.0;
    if validate {
        result.digest = hash.finish();
    }
    for object in &output.objects {
        scratch.delete(&object.path).await?;
    }
    Ok(CompactionResult {
        scan: result,
        bytes: output.file_size,
        parts: output.objects.len(),
        prepare_ms,
        work_ms,
        write_ms: write_time.as_secs_f64() * 1000.0,
    })
}

#[derive(Debug, Default)]
struct PeakPool {
    reserved: AtomicUsize,
    peak: AtomicUsize,
}

impl std::fmt::Display for PeakPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

impl MemoryPool for PeakPool {
    fn name(&self) -> &str {
        "Narthex benchmark query pool"
    }

    fn grow(&self, _reservation: &MemoryReservation, additional: usize) {
        let reserved = self.reserved.fetch_add(additional, Ordering::Relaxed) + additional;
        self.peak.fetch_max(reserved, Ordering::Relaxed);
    }

    fn shrink(&self, _reservation: &MemoryReservation, bytes: usize) {
        self.reserved.fetch_sub(bytes, Ordering::Relaxed);
    }

    fn try_grow(
        &self,
        reservation: &MemoryReservation,
        additional: usize,
    ) -> datafusion_common::Result<()> {
        self.grow(reservation, additional);
        Ok(())
    }

    fn reserved(&self) -> usize {
        self.reserved.load(Ordering::Relaxed)
    }

    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Infinite
    }
}

#[derive(serde::Serialize)]
struct ResidentMemory {
    rss_kib: u64,
    peak_rss_kib: u64,
    pool_bytes: usize,
    peak_pool_bytes: usize,
}

impl ResidentMemory {
    fn take(pool: &PeakPool) -> std::io::Result<Self> {
        let status = fs::read_to_string("/proc/self/status")?;
        let read = |key: &str| {
            status
                .lines()
                .find_map(|line| line.strip_prefix(key))
                .and_then(|value| value.split_whitespace().next())
                .and_then(|value| value.parse().ok())
                .ok_or_else(|| std::io::Error::other(format!("missing {key} in /proc/self/status")))
        };
        Ok(Self {
            rss_kib: read("VmRSS:")?,
            peak_rss_kib: read("VmHWM:")?,
            pool_bytes: pool.reserved(),
            peak_pool_bytes: pool.peak.load(Ordering::Relaxed),
        })
    }

    fn reset_peak(pool: &PeakPool) -> std::io::Result<()> {
        fs::write("/proc/self/clear_refs", b"5")?;
        pool.peak.store(pool.reserved(), Ordering::Relaxed);
        Ok(())
    }
}

async fn measure_scan_memory(
    fixture: &Fixture,
    conversion_dir: &Path,
    count: usize,
    arm: &str,
    workload: &str,
) -> std::result::Result<(), Box<dyn Error>> {
    // Read the established fixture audit's IDs without loading any exact-key bytes.
    // The reference benchmark has already checked these against the series index.
    let mut audit = BufReader::new(fs::File::open(conversion_dir.join("keys.bin"))?);
    let mut tables = BTreeMap::<u32, Vec<MetricSeriesId>>::new();
    for _ in 0..count {
        let mut header = [0; 16];
        audit.read_exact(&mut header)?;
        let table_id = u32::from_le_bytes(header[..4].try_into()?);
        let tsid = u64::from_le_bytes(header[4..12].try_into()?);
        audit.seek_relative(i64::from(u32::from_le_bytes(header[12..].try_into()?)))?;
        let series = tables.entry(table_id).or_default();
        let id = MetricSeriesId { table_id, tsid };
        assert!(series.last().is_none_or(|previous| *previous < id));
        series.push(id);
    }
    let (&table, series) = tables
        .iter()
        .max_by_key(|(_, ids)| ids.len())
        .ok_or("empty fixture")?;
    let table_filter = col(TABLE_ID_COLUMN).eq(lit(table));
    let (predicates, selected): (Vec<_>, BTreeSet<_>) = match workload {
        "all_tables" => (Vec::new(), tables.values().flatten().copied().collect()),
        "full_table" => (vec![table_filter], series.iter().copied().collect()),
        "scattered_1024" => (
            vec![table_filter],
            (0..1024)
                .map(|i| series[(2 * i + 1) * series.len() / 2048])
                .collect(),
        ),
        "one" => {
            let id = series[series.len() / 2];
            (
                vec![table_filter, col(TSID_COLUMN).eq(lit(id.tsid))],
                BTreeSet::from([id]),
            )
        }
        _ => return Err("unknown memory workload".into()),
    };
    drop(tables);
    drop(audit);

    let pool = Arc::new(PeakPool::default());
    let query = QueryScanContext {
        memory_pool: pool.clone(),
        ..Default::default()
    };
    ResidentMemory::reset_peak(&pool)?;
    let before_prepare = ResidentMemory::take(&pool)?;
    let prepared = fixture
        .prepare_with_context(&predicates, false, query)
        .await?;
    let after_discovery = ResidentMemory::take(&pool)?;
    let source = prepared.select_benchmark_candidates(&selected, arm == "B")?;
    drop(prepared);
    drop(selected);
    let after_prepare = ResidentMemory::take(&pool)?;

    ResidentMemory::reset_peak(&pool)?;
    let result = scan(&source, false).await?;
    let after_scan = ResidentMemory::take(&pool)?;
    assert!(result.rows > 0);
    println!(
        "{}",
        serde_json::json!({
            "arm": arm, "workload": workload, "series": result.groups, "rows": result.rows,
            "before_prepare": before_prepare, "after_discovery": after_discovery,
            "after_prepare": after_prepare, "after_scan": after_scan,
        })
    );
    Ok(())
}

pub fn run_narthex_sample_keys(args: &[OsString]) -> std::result::Result<(), Box<dyn Error>> {
    let [root, table_dir, conversion, scratch, optional @ ..] = args else {
        return Err("expected DB_ROOT TABLE_DIR CONVERSION_DIR SCRATCH_DIR [REPETITIONS]".into());
    };
    let (repetitions, memory_case) = match optional {
        [] => (5, None),
        [n] => (n.to_str().unwrap().parse()?, None),
        [flag, arm, workload] if flag == "--memory" => {
            (1, Some((arm.to_str().unwrap(), workload.to_str().unwrap())))
        }
        _ => return Err("expected [REPETITIONS] or --memory ARM WORKLOAD".into()),
    };
    assert!(repetitions > 0);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(run(
        Path::new(root),
        table_dir.to_str().unwrap(),
        Path::new(conversion),
        Path::new(scratch),
        repetitions,
        memory_case,
    ))
}

async fn run(
    root: &Path,
    table_dir: &str,
    conversion_dir: &Path,
    scratch: &Path,
    repetitions: usize,
    memory_case: Option<(&str, &str)>,
) -> std::result::Result<(), Box<dyn Error>> {
    let conversion: Conversion =
        serde_json::from_reader(fs::File::open(conversion_dir.join("conversion.json"))?)?;
    assert!(!conversion.parts.is_empty());
    fs::create_dir(scratch)?;
    let overlay = scratch.join("id-only");
    let original = fs_store(root)?;
    let index_aux = scratch.join("index-aux");
    let puffin = PuffinManagerFactory::new(&index_aux, 4096, None, None).await?;
    let intermediate = IntermediateManager::init_fs(index_aux.to_str().unwrap()).await?;
    let access = Arc::new(AccessLayer::new(
        table_dir,
        PathType::Data,
        original.clone(),
        puffin.clone(),
        intermediate.clone(),
    ));

    // The table directory is the physical metric table. This fixture uses region zero.
    let table_id = table_dir
        .rsplit('/')
        .find(|s| !s.is_empty())
        .unwrap()
        .parse()?;
    let region_id = store_api::storage::RegionId::new(table_id, 0);
    let region_dir = access.build_region_dir(region_id);
    let manifest = RegionManifestManager::open(
        RegionManifestOptions::new(
            &MitoConfig::default(),
            &region_dir,
            &original,
            FileMetadataInterner::new(),
        ),
        &ManifestStats::default(),
    )
    .await?
    .ok_or("source region manifest is missing")?
    .manifest();
    assert_eq!(region_id, manifest.metadata.region_id);
    let region_path = overlay.join(&region_dir);
    fs::create_dir_all(&region_path)?;

    let mut keyed = BTreeMap::new();
    let mut keyless = BTreeMap::new();
    for part in &conversion.parts {
        let id: FileId = part
            .source
            .parent()
            .unwrap()
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .parse()?;
        let name = part.source.file_name().unwrap().to_str().unwrap();
        let ordinal: usize = name
            .strip_prefix("part-")
            .unwrap()
            .strip_suffix(".samples")
            .unwrap()
            .parse()?;
        let meta = manifest
            .files
            .get(&id)
            .ok_or("fixture sample is not live in source manifest")?;
        let FileFormat::NarthexSamples(parts) = &meta.format else {
            return Err("fixture is not a Narthex samples file".into());
        };
        assert_eq!(parts.parts[ordinal].file_size, part.source_bytes);
        let original_file = root.join(&region_dir).join(id.to_string()).join(name);
        assert_eq!(original_file.canonicalize()?, part.source);
        let copy = keyless.entry(id).or_insert_with(|| (**meta).clone());
        let FileFormat::NarthexSamples(parts) = &mut copy.format else {
            unreachable!()
        };
        copy.file_size = copy.file_size - parts.parts[ordinal].file_size + part.file_size;
        parts.parts[ordinal].file_size = part.file_size;
        parts.parts[ordinal].tail_size = part.tail_size;
        keyed.insert(id, meta.clone());
        let directory = region_path.join(id.to_string());
        fs::create_dir_all(&directory)?;
        fs::hard_link(&part.output, directory.join(name))?;
    }

    let mut windows = BTreeMap::new();
    let indexes = manifest
        .series_indexes
        .values()
        .map(|index| {
            let FileFormat::NarthexSeriesIndex(info) = &index.format else {
                return Err("fixture contains a non-Narthex series index");
            };
            windows.insert(info.window.start, info.window);
            Ok(index.clone())
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
    for (id, file) in &keyless {
        assert!(
            crate::sst::file::series_windows_cover(&windows, file),
            "uncovered fixture {id}"
        );
        assert_eq!(file.region_id, region_id);
        let FileFormat::NarthexSamples(parts) = &file.format else {
            unreachable!()
        };
        for (ordinal, part) in parts.parts.iter().enumerate() {
            assert_eq!(
                part.file_size,
                fs::metadata(
                    region_path
                        .join(id.to_string())
                        .join(format!("part-{ordinal}.samples"))
                )?
                .len()
            );
        }
    }
    for file in &indexes {
        let source = root.join(&region_dir).join(file.file_id.to_string());
        let output = region_path.join(file.file_id.to_string());
        fs::create_dir(&output)?;
        for path in fs::read_dir(source)? {
            let path = path?;
            fs::hard_link(path.path(), output.join(path.file_name()))?;
        }
    }
    let handles = |files: Vec<_>| {
        files
            .into_iter()
            .map(|meta| FileHandle::new(meta, Arc::new(NoopFilePurger)))
            .collect::<Vec<_>>()
    };
    let indexes = handles(indexes);
    let keyed = Fixture {
        access,
        files: handles(keyed.into_values().collect()),
        indexes: indexes.clone(),
        metadata: manifest.metadata.clone(),
        append_mode: manifest.append_mode.unwrap_or_default(),
        id_only: false,
    };
    let keyless = Fixture {
        access: Arc::new(AccessLayer::new(
            table_dir,
            PathType::Data,
            fs_store(&overlay)?,
            puffin,
            intermediate,
        )),
        files: handles(
            keyless
                .into_values()
                .map(|meta: FileMeta| meta.into())
                .collect(),
        ),
        indexes,
        metadata: manifest.metadata.clone(),
        append_mode: keyed.append_mode,
        id_only: true,
    };

    if let Some((arm, workload)) = memory_case {
        let fixture = match arm {
            "A" | "B" => &keyed,
            "C" => &keyless,
            _ => return Err("memory arm must be A, B, or C".into()),
        };
        return measure_scan_memory(
            fixture,
            conversion_dir,
            conversion.unique_ids,
            arm,
            workload,
        )
        .await;
    }
    let a = keyed.prepare(&[], false).await?;
    let ids = read_key_audit(&conversion_dir.join("keys.bin"), &a, conversion.unique_ids)?;
    let c = keyless.prepare(&[], false).await?;
    let compact_ids: BTreeSet<_> = c
        .candidates
        .iter()
        .map(|candidate| candidate.key.id())
        .collect();
    assert!(ids.is_subset(&compact_ids));
    let mut tables = BTreeMap::<u32, Vec<MetricSeriesId>>::new();
    for &id in &ids {
        tables.entry(id.table_id).or_default().push(id);
    }
    let (&table, series) = tables
        .iter()
        .max_by_key(|(_, ids)| ids.len())
        .ok_or("empty fixture")?;
    assert!(series.len() >= 1024);
    let scatter = |count: usize| -> BTreeSet<_> {
        (0..count)
            .map(|i| series[(2 * i + 1) * series.len() / (2 * count)])
            .collect()
    };
    let cases = [
        ("full_table", series.iter().copied().collect()),
        (
            "range_1024",
            series[series.len() / 2 - 512..series.len() / 2 + 512]
                .iter()
                .copied()
                .collect(),
        ),
        ("one", scatter(1)),
        ("scattered_32", scatter(32)),
        ("scattered_1024", scatter(1024)),
        ("all_tables", ids.clone()),
    ];
    println!(
        "{}",
        serde_json::json!({
            "kind": "fixture", "ids": ids.len(), "tables": tables.len(), "table": table,
            "table_series": series.len(), "append_mode": keyed.append_mode, "repetitions": repetitions,
            "keyed_bytes": conversion.parts.iter().map(|p| p.source_bytes).sum::<u64>(),
            "id_only_bytes": conversion.parts.iter().map(|p| p.file_size).sum::<u64>(),
            "input_rows": keyed.files.iter().map(|f| f.meta_ref().num_rows).sum::<u64>(),
            "manifest_version": manifest.manifest_version,
        })
    );
    for (case, selected) in &cases {
        let arms = [
            a.select_benchmark_candidates(selected, false)?,
            a.select_benchmark_candidates(selected, true)?,
            c.select_benchmark_candidates(selected, false)?,
        ];
        let mut expected = None;
        for source in &arms {
            let output = scan(source, true).await?;
            assert!(output.rows > 0, "empty scan for {case}");
            if let Some(expected) = &expected {
                assert_eq!(expected, &output, "scan output differs for {case}");
            } else {
                expected = Some(output);
            }
        }
        for trial in 0..repetitions {
            for shift in 0..arms.len() {
                let arm = (trial + shift) % arms.len();
                let stages = sample_metrics();
                let start = Instant::now();
                let result = scan(&arms[arm], false).await?;
                let elapsed = start.elapsed().as_secs_f64() * 1000.0;
                assert_eq!(result.rows, expected.as_ref().unwrap().rows);
                println!(
                    "{}",
                    serde_json::json!({
                        "kind": "prepared", "case": case, "arm": (["A","B","C"][arm]), "trial": trial,
                        "rows": result.rows, "series": result.groups, "ms": elapsed,
                        "digest": expected.as_ref().unwrap().digest, "stages": sample_metrics_delta(&stages),
                    })
                );
            }
        }
    }

    let table_filter = col(TABLE_ID_COLUMN).eq(lit(table));
    for (case, predicates) in [
        ("table", vec![table_filter.clone()]),
        (
            "one",
            vec![
                table_filter,
                col(TSID_COLUMN).eq(lit(series[series.len() / 2].tsid)),
            ],
        ),
    ] {
        let mut expected = None;
        for trial in 0..repetitions {
            for shift in 0..3 {
                let arm = (trial + shift) % 3;
                let fixture = if arm == 2 { &keyless } else { &keyed };
                let started = Instant::now();
                let source = fixture.prepare(&predicates, false).await?;
                let prepare_ms = started.elapsed().as_secs_f64() * 1000.0;
                let candidates = source
                    .candidates
                    .iter()
                    .map(|c| c.key.id())
                    .filter(|id| ids.contains(id))
                    .collect();
                let selection = Instant::now();
                let source = source.select_benchmark_candidates(&candidates, arm == 1)?;
                let selection_ms = selection.elapsed().as_secs_f64() * 1000.0;
                let stages = sample_metrics();
                let started = Instant::now();
                let result = scan(&source, false).await?;
                let scan_ms = started.elapsed().as_secs_f64() * 1000.0;
                assert!(result.rows > 0, "empty discovery scan for {case}");
                if let Some(expected) = &expected {
                    assert_eq!(expected, &result, "discovery output differs for {case}");
                } else {
                    expected = Some(ScanResult { ..result });
                }
                println!(
                    "{}",
                    serde_json::json!({
                        "kind": "discovery", "case": case, "arm": (["A","B","C"][arm]), "trial": trial,
                        "rows": result.rows, "series": result.groups, "prepare_ms": prepare_ms,
                        "selection_ms": selection_ms, "scan_ms": scan_ms, "stages": sample_metrics_delta(&stages),
                    })
                );
            }
        }
    }

    let scratch_store = fs_store(scratch)?;
    let expected = compact(&keyed, &ids, &scratch_store, false, true)
        .await?
        .scan;
    assert!(expected.rows > 0);
    assert_eq!(
        expected,
        compact(&keyless, &ids, &scratch_store, true, true)
            .await?
            .scan
    );
    for trial in 0..repetitions.min(3) {
        for keyless_input in [trial % 2 != 0, trial % 2 == 0] {
            let fixture = if keyless_input { &keyless } else { &keyed };
            let result = compact(fixture, &ids, &scratch_store, keyless_input, false).await?;
            assert_eq!(result.scan.rows, expected.rows);
            println!(
                "{}",
                serde_json::json!({
                    "kind": "compaction", "arm": if keyless_input { "C" } else { "A" }, "trial": trial,
                    "rows": result.scan.rows, "bytes": result.bytes, "parts": result.parts,
                    "prepare_ms": result.prepare_ms, "read_merge_write_ms": result.work_ms,
                    "write_ms": result.write_ms, "digest": expected.digest,
                })
            );
        }
    }
    Ok(())
}
