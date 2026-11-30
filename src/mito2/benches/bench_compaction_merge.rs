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

//! Benchmarks compacting L0 files into one output through the engine.
//!
//! Every input file holds all series over its own time span, as consecutive
//! flushes do. Short series are where splitting the inputs by series hands the
//! SST writer one small batch per series and file.
//!
//! Run with:
//! ```sh
//! cargo bench -p mito2 --features test --bench bench_compaction_merge
//! ```

mod writer_fixture;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::File;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use api::v1::region::{StrictWindow, compact_request};
use api::v1::{ArrowIpc, Rows};
use common_test_util::temp_dir::create_temp_dir;
use criterion::{Criterion, SamplingMode, Throughput, criterion_group, criterion_main};
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::prelude::{col, lit};
use datatypes::arrow::array::{
    Array, BinaryArray, BooleanArray, DictionaryArray, TimestampMillisecondArray,
};
use datatypes::arrow::compute::{cast, filter_record_batch};
use datatypes::arrow::datatypes::{DataType, Schema, UInt32Type};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::data_type::DataType as _;
use futures::TryStreamExt;
use mito2::access_layer::{Metrics, WriteType};
use mito2::config::MitoConfig;
use mito2::engine::MitoEngine;
use mito2::manifest::action::RegionEdit;
use mito2::sst::FormatType;
use mito2::sst::file::{FileFormat, FileMeta};
use mito2::sst::parquet::WriteOptions;
use mito2::test_util::{
    BenchSamples, CreateRequestBuilder, TestEnv, bench_compaction_stage_seconds, bench_file_meta,
    bench_ipc_flat_batches, bench_ipc_read_schedule, bench_region_access_layer, bench_region_files,
    bench_samples_read_counters, build_rows_for_key, flush_region, read_narthex_sst_fixture,
    rows_schema,
};
use store_api::metadata::RegionMetadata;
use store_api::region_engine::{
    BoundTag, MitoCopyRegionFromRequest, QueryScanContext, RawLabelSource, RegionEngine, RegionRole,
};
use store_api::region_request::{
    PathType, RegionBulkInsertsRequest, RegionCompactRequest, RegionCreateRequest,
    RegionOpenRequest, RegionPutRequest, RegionRequest,
};
use store_api::storage::{RegionId, ScanRequest};
use writer_fixture::{fixture_write_request, prepare_fixture_write, read_parquet_fixture};

const REGION_ID: RegionId = RegionId::new(1, 1);
/// Series written by each put request.
const SERIES_PER_PUT: usize = 1000;
/// The inputs of every shape fit in one day, so each flush writes one file and
/// one compaction window covers all of them.
const WINDOW_SECONDS: i64 = 24 * 3600;

struct Shape {
    name: &'static str,
    num_files: usize,
    num_series: usize,
    rows_per_series: usize,
}

impl Shape {
    fn num_rows(&self) -> usize {
        self.num_files * self.num_series * self.rows_per_series
    }
}

const SHAPES: [Shape; 2] = [
    // Few enough series for scans to split the inputs, each far shorter than a batch.
    Shape {
        name: "10k_series_x_30_rows",
        num_files: 16,
        num_series: 10_000,
        rows_per_series: 30,
    },
    // Series long enough to fill most of a batch.
    Shape {
        name: "60_series_x_5000_rows",
        num_files: 16,
        num_series: 60,
        rows_per_series: 5_000,
    },
];

/// L0 files of a shape and the options to open the region holding them.
struct Inputs {
    env: TestEnv,
    table_dir: String,
    path_type: PathType,
    options: HashMap<String, String>,
}

impl Inputs {
    /// Opens a copy of the inputs in a new engine, so every compaction starts from the same files.
    async fn open_copy(&self) -> (TestEnv, MitoEngine) {
        let data_home = create_temp_dir("bench_compaction_merge");
        copy_dir(self.env.data_home(), data_home.path());
        let mut env = TestEnv::with_data_home(data_home).await;
        let engine = env.create_engine(engine_config()).await;
        let request = RegionOpenRequest {
            engine: String::new(),
            table_dir: self.table_dir.clone(),
            path_type: self.path_type,
            options: self.options.clone(),
            skip_wal_replay: false,
            checkpoint: None,
            requirements: Default::default(),
        };
        engine
            .handle_request(REGION_ID, RegionRequest::Open(request))
            .await
            .unwrap();
        engine
            .set_region_role(REGION_ID, RegionRole::Leader)
            .unwrap();
        (env, engine)
    }
}

fn engine_config() -> MitoConfig {
    MitoConfig {
        // Keeps automatic compaction from merging the inputs.
        min_compaction_interval: Duration::from_secs(3600),
        ..Default::default()
    }
}

/// Writes `shape.num_files` L0 files, each with every series over its own time span.
async fn write_inputs(shape: &Shape) -> Inputs {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(engine_config()).await;
    let request = CreateRequestBuilder::new().build();
    let schema = rows_schema(&request);
    let table_dir = request.table_dir.clone();
    let path_type = request.path_type;
    let options = request.options.clone();
    engine
        .handle_request(REGION_ID, RegionRequest::Create(request))
        .await
        .unwrap();

    for file in 0..shape.num_files {
        let start = file * shape.rows_per_series;
        let end = start + shape.rows_per_series;
        for first in (0..shape.num_series).step_by(SERIES_PER_PUT) {
            let last = (first + SERIES_PER_PUT).min(shape.num_series);
            let rows = (first..last)
                .flat_map(|series| build_rows_for_key(&format!("host-{series:05}"), start, end, 0))
                .collect();
            let request = RegionPutRequest {
                rows: Rows {
                    schema: schema.clone(),
                    rows,
                },
                // The rows only need to reach the SSTs.
                skip_wal: true,
                hint: None,
                partition_expr_version: None,
            };
            engine
                .handle_request(REGION_ID, RegionRequest::Put(request))
                .await
                .unwrap();
        }
        flush_region(&engine, REGION_ID, None).await;
    }
    let statistic = engine.get_region_statistic(REGION_ID).unwrap();
    assert_eq!(
        shape.num_files as u64, statistic.sst_num,
        "every flush must leave its own input file"
    );
    engine.stop().await.unwrap();

    Inputs {
        env,
        table_dir,
        path_type,
        options,
    }
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

fn compact_request() -> RegionRequest {
    RegionRequest::Compact(RegionCompactRequest {
        options: compact_request::Options::StrictWindow(StrictWindow {
            window_seconds: WINDOW_SECONDS,
        }),
        ..Default::default()
    })
}

fn bench_fixture_writers(c: &mut Criterion, path: &Path) {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (metadata, batches) = if path.extension().is_some_and(|ext| ext == "json") {
        #[derive(serde::Deserialize)]
        struct Fixture {
            region_path: std::path::PathBuf,
            metadata: Arc<RegionMetadata>,
            file: FileMeta,
        }
        let fixture: Fixture = serde_json::from_reader(File::open(path).unwrap()).unwrap();
        let batches = runtime.block_on(read_narthex_sst_fixture(
            &fixture.region_path,
            fixture.file,
            &fixture.metadata,
            1_000_000,
        ));
        (fixture.metadata, batches)
    } else {
        read_parquet_fixture(path)
    };
    if std::env::var_os("MITO_BENCH_POSITIONAL_IPC").is_some() {
        bench_ipc_read_schedule(true, false);
    } else if std::env::var_os("MITO_BENCH_SEPARATE_IPC_RANGES").is_some() {
        bench_ipc_read_schedule(false, true);
    }
    if std::env::var_os("MITO_BENCH_MIXED_LAYOUT").is_some() {
        let prefix = &batches[..12];
        bench_fixture_compaction(
            c,
            &runtime,
            &metadata,
            prefix,
            prefix.iter().map(RecordBatch::num_rows).sum(),
        );
        return;
    }
    let density = std::env::var("MITO_BENCH_DENSITY").ok();
    let batches = if let Some(density) = density {
        writer_fixture::with_series_density(
            &batches,
            (density != "mixed").then(|| density.parse().unwrap()),
            &metadata.time_index_column().column_schema.name,
        )
    } else {
        batches
    };
    if std::env::var_os("MITO_BENCH_PREPARED_READ").is_some() {
        runtime.block_on(bench_prepared_read(&metadata, &batches));
        return;
    }
    if std::env::var_os("MITO_SST_MATCHED_READS").is_some() {
        writer_fixture::matched_read::run(&runtime, &metadata, &batches);
        return;
    }
    let rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
    assert!(rows > 0, "fixture must contain data");
    let mut group = c.benchmark_group("fixture_sst_write");
    group.sample_size(10);
    group.sampling_mode(SamplingMode::Flat);
    group.throughput(Throughput::Elements(rows as u64));
    for (name, format, compress_keys) in [
        ("parquet", FormatType::Flat, false),
        ("narthex", FormatType::Narthex, false),
        ("narthex_key_pages", FormatType::Narthex, true),
    ] {
        group.bench_function(name, |b| {
            b.iter_custom(|iterations| {
                runtime.block_on(async {
                    let mut elapsed = Duration::ZERO;
                    for iteration in 0..iterations {
                        let (_env, layer, request) =
                            prepare_fixture_write(&metadata, &batches, format, compress_keys).await;
                        let mut metrics = Metrics::new(WriteType::Flush);
                        let start = Instant::now();
                        let files = layer
                            .write_sst(request, &WriteOptions::default(), &mut metrics)
                            .await
                            .unwrap();
                        elapsed += start.elapsed();
                        assert_eq!(rows, files.iter().map(|file| file.num_rows).sum::<usize>());
                        if iteration == 0 {
                            let bytes: u64 = files.iter().map(|file| file.file_size).sum();
                            eprintln!("{name}: {rows} rows, {bytes} bytes, {metrics:?}");
                        }
                    }
                    elapsed
                })
            });
        });
    }
    group.finish();
    if std::env::var_os("MITO_SST_WRITER_ONLY").is_some() {
        bench_fixture_memtable(c, &runtime, &metadata, &batches);
        return;
    }
    bench_fixture_key_count(c, &batches, rows);
    bench_fixture_reads(c, &runtime, &metadata, &batches, rows);
    bench_fixture_compaction(c, &runtime, &metadata, &batches, rows);
    bench_fixture_memtable(c, &runtime, &metadata, &batches);
}

fn count_fixture_series(batches: &[RecordBatch], expand_dictionary: bool) -> usize {
    let mut previous = Vec::new();
    let mut series = 0;
    for batch in batches {
        let keys = batch.column_by_name("__primary_key").unwrap();
        let mut observe = |key: &[u8]| {
            if key != previous {
                series += 1;
                previous.clear();
                previous.extend_from_slice(key);
            }
        };
        if expand_dictionary {
            let keys = cast(keys, &DataType::Binary).unwrap();
            let keys = keys.as_any().downcast_ref::<BinaryArray>().unwrap();
            for key in keys.iter().flatten() {
                observe(key);
            }
        } else {
            let dictionary = keys
                .as_any()
                .downcast_ref::<DictionaryArray<UInt32Type>>()
                .unwrap();
            let values = dictionary
                .values()
                .as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap();
            for index in dictionary.keys_iter().flatten() {
                if !values.is_null(index) {
                    observe(values.value(index));
                }
            }
        }
    }
    series
}

fn bench_fixture_key_count(c: &mut Criterion, batches: &[RecordBatch], rows: usize) {
    let expected = count_fixture_series(batches, true);
    assert_eq!(expected, count_fixture_series(batches, false));
    let mut group = c.benchmark_group("fixture_key_statistics");
    group.sample_size(10);
    group.throughput(Throughput::Elements(rows as u64));
    for (name, expand) in [("expand_dictionary", true), ("borrow_dictionary", false)] {
        group.bench_function(name, |b| {
            b.iter(|| assert_eq!(expected, count_fixture_series(batches, expand)));
        });
    }
    group.finish();
}

fn bench_fixture_reads(
    c: &mut Criterion,
    runtime: &tokio::runtime::Runtime,
    metadata: &Arc<RegionMetadata>,
    batches: &[RecordBatch],
    rows: usize,
) {
    let outputs = runtime.block_on(async {
        let mut outputs = Vec::new();
        for compressed in [false, true] {
            let (env, layer, request) =
                prepare_fixture_write(metadata, batches, FormatType::Narthex, compressed).await;
            let info = layer
                .write_sst(
                    request,
                    &WriteOptions::default(),
                    &mut Metrics::new(WriteType::Flush),
                )
                .await
                .unwrap();
            assert_eq!(1, info.len());
            outputs.push((env, layer, info));
        }
        outputs
    });
    let region_dirs: Vec<_> = outputs
        .iter()
        .map(|(_, layer, _)| layer.build_region_dir(metadata.region_id))
        .collect();
    let open = |index: usize, warm| {
        let (_, layer, files) = &outputs[index];
        BenchSamples::open(
            layer.object_store().clone(),
            &region_dirs[index],
            metadata.region_id,
            &files[0],
            warm,
        )
    };
    let key = runtime.block_on(async {
        let raw = open(0, false).await;
        let candidate = open(1, false).await;
        let key = raw.first_key().await;
        raw.assert_equal(&candidate, None).await;
        raw.assert_equal(&candidate, Some(&key)).await;
        key
    });
    let mut group = c.benchmark_group("fixture_narthex_read");
    group.sample_size(10);
    group.sampling_mode(SamplingMode::Flat);
    for (index, layout) in ["raw_keys", "paged_keys"].into_iter().enumerate() {
        let warm = runtime.block_on(open(index, true));
        for (name, key) in [("broad", None), ("exact_series", Some(key.as_slice()))] {
            let expected = runtime.block_on(warm.scan(key));
            if key.is_none() {
                assert_eq!(rows, expected);
            } else {
                assert!(expected > 0);
            }
            #[cfg(target_os = "linux")]
            {
                let directory = outputs[index]
                    .0
                    .data_home()
                    .join("data")
                    .join(&region_dirs[index]);
                for repeat in 1..=3 {
                    writer_fixture::evict_fixture_from_page_cache(&directory);
                    let before = bench_samples_read_counters();
                    let started = Instant::now();
                    let actual =
                        runtime.block_on(async { open(index, false).await.scan(key).await });
                    let elapsed = started.elapsed();
                    let after = bench_samples_read_counters();
                    assert_eq!(expected, actual);
                    eprintln!(
                        "{layout}/{name}/os_eviction_requested repetition {repeat}: {elapsed:?}, {} rows, {} payload bytes fetched",
                        actual,
                        after[1] - before[1],
                    );
                }
            }
            for cached in [false, true] {
                let cache = if cached {
                    "warm"
                } else {
                    "engine_cache_disabled"
                };
                let scan = || {
                    let actual = runtime.block_on(async {
                        if cached {
                            warm.scan(key).await
                        } else {
                            open(index, false).await.scan(key).await
                        }
                    });
                    assert_eq!(expected, actual);
                };
                let before = bench_samples_read_counters();
                scan();
                let after = bench_samples_read_counters();
                let [requested, fetched, hits, misses] =
                    std::array::from_fn(|index| after[index] - before[index]);
                eprintln!(
                    "{layout}/{name}/{cache}: {expected} rows; payload bytes {requested} requested / {fetched} fetched; {hits} cache hits / {misses} misses"
                );
                group.bench_function(format!("{layout}/{name}/{cache}"), |b| b.iter(&scan));
            }
        }
    }
    group.finish();
}

/// Measures candidate discovery and consumes the real raw-series stream.
async fn bench_prepared_read(metadata: &Arc<RegionMetadata>, batches: &[RecordBatch]) {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(engine_config()).await;
    let id = metadata.region_id;
    create_fixture_region(&engine, metadata, "narthex").await;
    let layer = bench_region_access_layer(&engine, id);
    if std::env::var_os("MITO_BENCH_DENSE_BLOCKS").is_some() {
        layer.enable_benchmark_compressed_keys();
    } else {
        layer.set_benchmark_ipc_samples(Some(false));
    }
    let files = layer
        .write_sst(
            fixture_write_request(metadata, batches, FormatType::Narthex),
            &WriteOptions::default(),
            &mut Metrics::new(WriteType::Flush),
        )
        .await
        .unwrap();
    engine
        .edit_region(
            id,
            RegionEdit {
                files_to_add: files.iter().map(|file| bench_file_meta(id, file)).collect(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let id = if std::env::var_os("MITO_BENCH_COPY_V6").is_some() {
        assert!(files.iter().all(|file| {
            matches!(&file.format, FileFormat::NarthexSamples(meta) if meta.part_tail_sizes.is_some())
        }));
        let target = RegionId::from_u64(id.as_u64() ^ 1);
        let mut target_metadata = metadata.as_ref().clone();
        target_metadata.region_id = target;
        create_fixture_region(&engine, &target_metadata, "narthex").await;
        let copy = engine
            .copy_region_from(
                target,
                MitoCopyRegionFromRequest {
                    source_region_id: id,
                    parallelism: 2,
                },
            )
            .await
            .unwrap();
        assert_eq!(copy.copied_file_ids.len(), files.len());
        target
    } else {
        id
    };
    let live_metadata = engine.get_metadata(id).await.unwrap();
    let labels = RawLabelSource::PrimaryKey {
        metric_name: Arc::from("fixture"),
        physical_metadata: live_metadata.clone(),
        logical_tags: live_metadata
            .column_metadatas
            .iter()
            .filter(|column| {
                column.semantic_type == api::v1::SemanticType::Tag
                    && live_metadata.primary_key.contains(&column.column_id)
                    && column.column_schema.name != "__name__"
                    && column.column_schema.data_type.as_arrow_type() == DataType::Utf8
            })
            .map(|column| BoundTag {
                column_id: column.column_id,
                name: Arc::from(column.column_schema.name.as_str()),
            })
            .collect::<Vec<_>>()
            .into(),
    };
    let mut by_table = BTreeMap::<u32, BTreeSet<u64>>::new();
    for batch in batches {
        let keys = cast(
            batch.column_by_name("__primary_key").unwrap(),
            &DataType::Binary,
        )
        .unwrap();
        for key in keys
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap()
            .iter()
            .flatten()
        {
            let (table, tsid) =
                mito_codec::row_converter::sparse::read_prevalidated_series_ids(key).unwrap();
            by_table.entry(table).or_default().insert(tsid);
        }
    }
    let (&table, ids) = by_table.iter().max_by_key(|(_, ids)| ids.len()).unwrap();
    let ids = ids.iter().copied().collect::<Vec<_>>();
    for (scenario, count) in [("full", 0), ("one", 1), ("scattered_1024", 1024)] {
        if count > ids.len() {
            continue;
        }
        let filters = if count == 0 {
            vec![]
        } else {
            let selected = (0..count)
                .map(|i| {
                    if count == 1 {
                        ids[ids.len() / 2]
                    } else {
                        ids[i * ids.len() / count]
                    }
                })
                .map(lit)
                .collect();
            vec![
                col("__table_id").eq(lit(table)),
                col("__tsid").in_list(selected, false),
            ]
        };
        let mut timings = Vec::new();
        let mut expected = None;
        let mut digest = DefaultHasher::new();
        let mut io = (0, 0);
        for repeat in 0..8 {
            let fetched = bench_samples_read_counters()[1];
            let page_count = bench_ipc_flat_batches();
            let started = Instant::now();
            let scanner = engine
                .handle_query(
                    id,
                    ScanRequest {
                        filters: filters.clone(),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            let metrics = ExecutionPlanMetricsSet::new();
            let source = scanner
                .prepare_series(&QueryScanContext::default(), &metrics, &labels)
                .await
                .unwrap()
                .expect("Narthex scanner must expose prepared series");
            let discovery = started.elapsed();
            let mut stream = source.read_series(0..source.num_series()).unwrap();
            let (mut chunks, mut rows, mut finished) = (0, 0, 0);
            while let Some(chunk) = stream.try_next().await.unwrap() {
                rows += chunk.time.len();
                chunks += 1;
                finished += usize::from(chunk.is_last);
                if repeat == 0 {
                    // Fingerprint rows and logical series ends, independent of chunk boundaries.
                    for (row, timestamp) in chunk.time.as_buffer().iter().enumerate() {
                        timestamp.hash(&mut digest);
                        for field in chunk.fields.iter() {
                            match field.sample(row) {
                                datatypes::series::samples::SampleRef::Float(value) => {
                                    Some(value.to_bits()).hash(&mut digest);
                                }
                                datatypes::series::samples::SampleRef::Missing => {
                                    None::<u64>.hash(&mut digest);
                                }
                                _ => panic!("this fixture must have numeric fields"),
                            }
                        }
                        let last = chunk.is_last && row + 1 == chunk.time.len();
                        last.hash(&mut digest);
                        if last {
                            chunk.primary_key.as_slice().hash(&mut digest);
                        }
                    }
                }
            }
            let elapsed = started.elapsed();
            if repeat == 0 {
                io = (
                    bench_samples_read_counters()[1] - fetched,
                    bench_ipc_flat_batches() - page_count,
                );
            } else {
                timings.push((elapsed, discovery));
            }
            assert!(rows > 0 && chunks > 0);
            assert_eq!(finished, source.num_series());
            if count > 0 {
                assert_eq!(
                    finished, count,
                    "fixture selectors identify distinct series"
                );
            }
            assert_eq!(*expected.get_or_insert((rows, chunks)), (rows, chunks));
        }
        timings.sort_unstable();
        let (total, discovery) = timings[timings.len() / 2];
        let (rows, chunks) = expected.unwrap();
        println!(
            "prepared_read,{scenario},{rows},{chunks},{:.3},{:.3},{},{},{}",
            total.as_secs_f64() * 1000.0,
            discovery.as_secs_f64() * 1000.0,
            digest.finish(),
            io.0,
            io.1,
        );
    }
    engine.stop().await.unwrap();
}

async fn create_fixture_region(engine: &MitoEngine, metadata: &RegionMetadata, format: &str) {
    engine
        .handle_request(
            metadata.region_id,
            RegionRequest::Create(RegionCreateRequest {
                engine: "mito".into(),
                column_metadatas: metadata.column_metadatas.clone(),
                primary_key: metadata.primary_key.clone(),
                options: HashMap::from([
                    ("primary_key_encoding".into(), "sparse".into()),
                    ("sst_format".into(), format.into()),
                    ("memtable.type".into(), "bulk".into()),
                ]),
                table_dir: "fixture_replay".into(),
                path_type: PathType::Bare,
                partition_expr_json: None,
                requirements: Default::default(),
            }),
        )
        .await
        .unwrap();
}

fn bench_fixture_memtable(
    c: &mut Criterion,
    runtime: &tokio::runtime::Runtime,
    metadata: &RegionMetadata,
    fixture: &[RecordBatch],
) {
    // Use a fixed prefix small enough to time insert and explicit flush separately.
    let batches: Vec<_> = fixture
        .iter()
        .take(12)
        .map(|batch| {
            let mut fields = Vec::new();
            let mut arrays = Vec::new();
            for (field, array) in batch.schema().fields().iter().zip(batch.columns()) {
                match field.name().as_str() {
                    "__sequence" | "__op_type" => continue,
                    "__primary_key" => {
                        fields.push(field.as_ref().clone().with_data_type(DataType::Binary));
                        arrays.push(cast(array, &DataType::Binary).unwrap());
                    }
                    _ => {
                        fields.push(field.as_ref().clone());
                        arrays.push(array.clone());
                    }
                }
            }
            RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
        })
        .collect();
    let rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
    let id = metadata.region_id;
    let mut group = c.benchmark_group("fixture_memtable");
    group.sample_size(10);
    group.sampling_mode(SamplingMode::Flat);
    group.throughput(Throughput::Elements(rows as u64));
    for (name, format, compress_keys) in [
        ("parquet", "flat", false),
        ("narthex", "narthex", false),
        ("narthex_key_pages", "narthex", true),
    ] {
        for timed_flush in [false, true] {
            let phase = if timed_flush { "flush" } else { "insert" };
            group.bench_function(format!("{name}/{phase}"), |b| {
                b.iter_custom(|iterations| {
                    runtime.block_on(async {
                        let mut elapsed = Duration::ZERO;
                        for _ in 0..iterations {
                            let mut env = TestEnv::new().await;
                            let engine = env.create_engine(engine_config()).await;
                            create_fixture_region(&engine, metadata, format).await;
                            if compress_keys {
                                bench_region_access_layer(&engine, id)
                                    .enable_benchmark_compressed_keys();
                            }
                            let start = Instant::now();
                            let mut affected = 0;
                            for payload in &batches {
                                let response = engine
                                    .handle_request(
                                        id,
                                        RegionRequest::BulkInserts(RegionBulkInsertsRequest {
                                            skip_wal: true,
                                            region_id: id,
                                            payload: payload.clone(),
                                            raw_data: ArrowIpc::default(),
                                            partition_expr_version: None,
                                            aligned_schema_version: None,
                                        }),
                                    )
                                    .await
                                    .unwrap();
                                affected += response.affected_rows;
                            }
                            let insert = start.elapsed();
                            assert_eq!(rows, affected);
                            assert_eq!(0, engine.get_region_statistic(id).unwrap().sst_num);
                            let start = Instant::now();
                            flush_region(&engine, id, None).await;
                            let flush = start.elapsed();
                            assert!(engine.get_region_statistic(id).unwrap().sst_num > 0);
                            elapsed += if timed_flush { flush } else { insert };
                            engine.stop().await.unwrap();
                        }
                        elapsed
                    })
                });
            });
        }
    }
    group.finish();
}

fn bench_fixture_compaction(
    c: &mut Criterion,
    runtime: &tokio::runtime::Runtime,
    metadata: &Arc<RegionMetadata>,
    batches: &[RecordBatch],
    rows: usize,
) {
    let ts_column = &metadata.time_index_column().column_schema.name;
    let mut inputs = Vec::new();
    // Retain sorted order within each file and give all arms exactly the same input rows.
    for shard in 0..3 {
        let mut filtered = Vec::new();
        for batch in batches {
            let timestamps = batch
                .column_by_name(ts_column)
                .unwrap()
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .unwrap();
            let mask = BooleanArray::from_iter(
                timestamps
                    .values()
                    .iter()
                    .map(|ts| Some(ts.div_euclid(30_000).rem_euclid(3) == shard)),
            );
            let part = filter_record_batch(batch, &mask).unwrap();
            if part.num_rows() > 0 {
                filtered.push(part);
            }
        }
        if !filtered.is_empty() {
            inputs.push(filtered);
        }
    }
    assert!(
        inputs.len() > 1,
        "fixture must span multiple scrape intervals"
    );
    let mut group = c.benchmark_group("fixture_compaction");
    group.sample_size(10);
    group.sampling_mode(SamplingMode::Flat);
    group.throughput(Throughput::Elements(rows as u64));
    for (name, format, setting, compress_keys) in [
        ("parquet", FormatType::Flat, "flat", false),
        ("narthex", FormatType::Narthex, "narthex", false),
        ("narthex_key_pages", FormatType::Narthex, "narthex", true),
    ] {
        group.bench_function(name, |b| {
            b.iter_custom(|iterations| runtime.block_on(async {
                let mut elapsed = Duration::ZERO;
                for iteration in 0..iterations {
                    let mut env = TestEnv::new().await;
                    let engine = env.create_engine(engine_config()).await;
                    let id = metadata.region_id;
                    create_fixture_region(&engine, metadata, setting).await;
                    let layer = bench_region_access_layer(&engine, id);
                    if compress_keys {
                        layer.enable_benchmark_compressed_keys();
                    }
                    let mut files = Vec::new();
                    for (index, input) in inputs.iter().enumerate() {
                        if std::env::var_os("MITO_BENCH_MIXED_LAYOUT").is_some() {
                            layer.set_benchmark_ipc_samples((index % 2 == 1).then_some(false));
                        }
                        let files_written = layer.write_sst(
                            fixture_write_request(metadata, input, format),
                            &WriteOptions::default(),
                            &mut Metrics::new(WriteType::Flush),
                        ).await.unwrap();
                        files.extend(files_written.iter().map(|file| bench_file_meta(id, file)));
                    }
                    assert_eq!(rows as u64, files.iter().map(|file| file.num_rows).sum::<u64>());
                    let input_bytes: u64 = files.iter().map(|file| file.file_size).sum();
                    let input_files = files.len();
                    let region_dir = env.data_home().join("data").join(layer.build_region_dir(id));
                    let input_paths: Vec<_> = files.iter().map(|file| {
                        let name = match &file.format {
                            FileFormat::NarthexSamples(meta) if meta.part_tail_sizes.is_some() => {
                                format!("{}/part-0.samples", file.file_id)
                            }
                            FileFormat::NarthexSamples(_) => format!("{}/manifest.json", file.file_id),
                            _ => format!("{}.parquet", file.file_id),
                        };
                        region_dir.join(name)
                    }).collect();
                    assert!(input_paths.iter().all(|path| path.exists()));
                    engine.edit_region(id, RegionEdit {
                        files_to_add: files,
                        ..Default::default()
                    }).await.unwrap();
                    if std::env::var_os("MITO_BENCH_MIXED_LAYOUT").is_some() {
                        layer.set_benchmark_ipc_samples(None);
                    }
                    let stages_before = bench_compaction_stage_seconds();
                    let page_batches_before = bench_ipc_flat_batches();
                    let start = Instant::now();
                    engine.handle_request(id, compact_request()).await.unwrap();
                    let compaction_elapsed = start.elapsed();
                    if std::env::var_os("MITO_BENCH_MIXED_LAYOUT").is_some() {
                        let [source, write] = bench_compaction_stage_seconds();
                        println!(
                            "compaction_stages,{name},{:.3},{:.3},{:.3},{}",
                            compaction_elapsed.as_secs_f64() * 1000.0,
                            (source - stages_before[0]) * 1000.0,
                            (write - stages_before[1]) * 1000.0,
                            bench_ipc_flat_batches() - page_batches_before,
                        );
                    }
                    elapsed += compaction_elapsed;
                    let stats = engine.get_region_statistic(id).unwrap();
                    assert!(stats.sst_num < input_files as u64, "compaction must reduce file count");
                    if iteration == 0 && std::env::var_os("MITO_BENCH_MIXED_LAYOUT").is_some() {
                        let output = bench_region_files(&engine, id);
                        assert_eq!(output.len(), 1);
                        let decoded = read_narthex_sst_fixture(
                            &region_dir, output[0].clone(), metadata, rows + 1,
                        ).await;
                        let schema = batches[0].schema();
                        for field in schema.fields() {
                            // Implicit sequence normalization belongs to compaction.
                            if field.name() == "__sequence" { continue; }
                            let arrays = |batches: &[RecordBatch]| {
                                let data = batches.iter().map(|batch| {
                                    let array = batch.column_by_name(field.name()).unwrap();
                                    if field.name() == "__primary_key" {
                                        cast(array, &DataType::Binary).unwrap()
                                    } else { array.clone() }
                                }).collect::<Vec<_>>();
                                datatypes::arrow::compute::concat(&data.iter().map(|array| array.as_ref()).collect::<Vec<_>>()).unwrap()
                            };
                            assert_eq!(arrays(batches).to_data(), arrays(&decoded).to_data(), "{}", field.name());
                        }
                        eprintln!("verified mixed-layout compaction output for {rows} rows");
                    }
                    if iteration == 0 {
                        let purge_started = Instant::now();
                        while input_paths.iter().any(|path| path.exists())
                            && purge_started.elapsed() < Duration::from_secs(3)
                        {
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                        let retained = input_paths.iter().filter(|path| path.exists()).count();
                        eprintln!(
                            "{name}: compacted {input_files} files ({rows} rows, {input_bytes} bytes) into {} files ({} rows, {} bytes) in {compaction_elapsed:?}; {retained} obsolete paths after {:?} purge wait",
                            stats.sst_num, stats.num_rows, stats.sst_size, purge_started.elapsed(),
                        );
                    }
                    engine.stop().await.unwrap();
                }
                elapsed
            }));
        });
    }
    group.finish();
}

fn bench_compaction_merge(c: &mut Criterion) {
    if let Some(path) = std::env::var_os("MITO_SST_FIXTURE") {
        common_telemetry::logging::init_default_ut_logging();
        bench_fixture_writers(c, Path::new(&path));
        return;
    }

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut group = c.benchmark_group("compaction_merge");
    group.sample_size(10);
    group.sampling_mode(SamplingMode::Flat);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(20));
    for shape in &SHAPES {
        let inputs = runtime.block_on(write_inputs(shape));
        group.throughput(Throughput::Elements(shape.num_rows() as u64));
        group.bench_function(shape.name, |b| {
            b.iter_custom(|iterations| {
                runtime.block_on(async {
                    let mut elapsed = Duration::ZERO;
                    for _ in 0..iterations {
                        let (_env, engine) = inputs.open_copy().await;
                        let start = Instant::now();
                        engine
                            .handle_request(REGION_ID, compact_request())
                            .await
                            .unwrap();
                        elapsed += start.elapsed();
                        let statistic = engine.get_region_statistic(REGION_ID).unwrap();
                        assert_eq!(1, statistic.sst_num, "inputs must merge into one output");
                        engine.stop().await.unwrap();
                    }
                    elapsed
                })
            });
        });
    }
    group.finish();
}

criterion_group!(benches, bench_compaction_merge);
criterion_main!(benches);
