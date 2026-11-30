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
use std::fs::File;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::{BufReader, Read};
use std::path::Path;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::time::Instant;

use bytes::Bytes;
use datatypes::arrow::array::{Array, BinaryArray, BooleanArray, DictionaryArray, Float64Array};
use datatypes::arrow::compute::cast;
use datatypes::arrow::datatypes::DataType;
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::data_type::DataType as _;
use mito_codec::row_converter::sparse::read_prevalidated_series_ids;
use mito2::access_layer::{Metrics, WriteType};
use mito2::sst::{FormatType, parquet::WriteOptions};
use mito2::test_util::{
    BenchSamples, BenchSeriesSelection, bench_ipc_group_io, bench_ipc_native_backend,
    bench_ipc_open_tail, bench_ipc_read_schedule, bench_ipc_repack_tail,
    bench_samples_index_stage_seconds, bench_samples_open_stage_seconds, bench_samples_read_calls,
    bench_samples_read_counters, bench_samples_stage_seconds,
};
use parquet::arrow::{
    ProjectionMask,
    arrow_reader::{
        ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder, RowSelection,
    },
};
use parquet::file::metadata::PageIndexPolicy;
use parquet::file::reader::{ChunkReader, Length};
use store_api::metadata::RegionMetadata;

use super::{evict_fixture_from_page_cache, prepare_fixture_write, verify_cold_fixture};

type SeriesId = (u32, u64);

#[derive(Default)]
struct Io {
    bytes: AtomicU64,
    calls: AtomicU64,
}

struct TrackedFile {
    file: File,
    io: Arc<Io>,
}

struct TrackedRead {
    reader: BufReader<File>,
    io: Arc<Io>,
}

impl Read for TrackedRead {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        let n = self.reader.read(bytes)?;
        self.io.bytes.fetch_add(n as u64, Ordering::Relaxed);
        Ok(n)
    }
}

impl Length for TrackedFile {
    fn len(&self) -> u64 {
        self.file.len()
    }
}

impl ChunkReader for TrackedFile {
    type T = TrackedRead;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        self.io.calls.fetch_add(1, Ordering::Relaxed);
        Ok(TrackedRead {
            reader: self.file.get_read(start)?,
            io: self.io.clone(),
        })
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        let bytes = self.file.get_bytes(start, length)?;
        self.io.calls.fetch_add(1, Ordering::Relaxed);
        self.io
            .bytes
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        Ok(bytes)
    }
}

fn parquet_scan(
    path: &Path,
    metadata: Option<&ArrowReaderMetadata>,
    ids: Option<&BTreeSet<SeriesId>>,
    projection: &[String],
    mut consume: impl FnMut(&RecordBatch),
) -> (usize, u64, u64, u64, u128) {
    let io = Arc::new(Io::default());
    let open = || TrackedFile {
        file: File::open(path).unwrap(),
        io: io.clone(),
    };
    let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional);
    let metadata = metadata
        .cloned()
        .unwrap_or_else(|| ArrowReaderMetadata::load(&open(), options).unwrap());
    let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(open(), metadata.clone());
    let schema = builder.parquet_schema();
    let key = builder.schema().index_of("__primary_key").unwrap();
    let columns = projection
        .iter()
        .map(|name| builder.schema().index_of(name).unwrap());
    let projection_mask = ProjectionMask::roots(schema, columns);
    let mut builder = builder.with_projection(projection_mask);
    let mut prefilter_us = 0;
    let mut prefilter_bytes = 0;
    if let Some(ids) = ids {
        let started = Instant::now();
        let before = io.bytes.load(Ordering::Relaxed);
        let groups: Vec<_> = builder
            .metadata()
            .row_groups()
            .iter()
            .enumerate()
            .filter_map(|(index, group)| {
                let bounds = group.column(key).statistics().and_then(|stats| {
                    Some((
                        read_prevalidated_series_ids(stats.min_bytes_opt()?)?,
                        read_prevalidated_series_ids(stats.max_bytes_opt()?)?,
                    ))
                });
                bounds
                    .is_none_or(|(min, max)| min > max || ids.range(min..=max).next().is_some())
                    .then_some(index)
            })
            .collect();
        let keys = ParquetRecordBatchReaderBuilder::new_with_metadata(open(), metadata);
        let mask = ProjectionMask::roots(keys.parquet_schema(), [key]);
        let filters: Vec<_> = keys
            .with_projection(mask)
            .with_row_groups(groups.clone())
            .build()
            .unwrap()
            .map(|batch| {
                let batch = batch.unwrap();
                let matches = |key: Option<&[u8]>| {
                    key.and_then(read_prevalidated_series_ids)
                        .is_some_and(|id| ids.contains(&id))
                };
                if let Some(keys) = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<DictionaryArray<datatypes::arrow::datatypes::UInt32Type>>()
                {
                    let values = keys
                        .values()
                        .as_any()
                        .downcast_ref::<BinaryArray>()
                        .unwrap();
                    let selected: Vec<_> = values.iter().map(matches).collect();
                    return BooleanArray::from_iter(
                        keys.keys_iter()
                            .map(|index| Some(index.is_some_and(|index| selected[index]))),
                    );
                }
                let keys = cast(batch.column(0), &DataType::Binary).unwrap();
                let keys = keys.as_any().downcast_ref::<BinaryArray>().unwrap();
                BooleanArray::from_iter(keys.iter().map(|key| Some(matches(key))))
            })
            .collect();
        builder = builder
            .with_row_groups(groups)
            .with_row_selection(RowSelection::from_filters(&filters));
        prefilter_us = started.elapsed().as_micros();
        prefilter_bytes = io.bytes.load(Ordering::Relaxed) - before;
    }
    let mut rows = 0;
    for batch in builder.build().unwrap() {
        let batch = batch.unwrap();
        rows += batch.num_rows();
        consume(&batch);
    }
    (
        rows,
        io.bytes.load(Ordering::Relaxed),
        io.calls.load(Ordering::Relaxed),
        prefilter_bytes,
        prefilter_us,
    )
}

fn consume_rows(batch: &RecordBatch, columns: &[String], hash: &mut DefaultHasher) {
    let time = cast(batch.column_by_name(&columns[0]).unwrap(), &DataType::Int64).unwrap();
    let time = time
        .as_any()
        .downcast_ref::<datatypes::arrow::array::Int64Array>()
        .unwrap();
    let values = batch
        .column_by_name(&columns[1])
        .unwrap()
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    for (time, value) in time.iter().zip(values.iter()) {
        time.hash(hash);
        value.map(f64::to_bits).hash(hash);
    }
}

fn cpu_ticks() -> u64 {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap();
    let fields: Vec<_> = stat
        .rsplit_once(')')
        .unwrap()
        .1
        .split_whitespace()
        .collect();
    fields[11].parse::<u64>().unwrap() + fields[12].parse::<u64>().unwrap()
}

fn same_file_ipc(
    runtime: &tokio::runtime::Runtime,
    open: impl AsyncFn() -> BenchSamples + Clone + Send + 'static,
    projection: &[String],
    table_id: Option<u32>,
    selection: Option<Arc<BenchSeriesSelection>>,
    expected_rows: usize,
    case: &'static str,
    artifact: &Path,
) {
    use datatypes::arrow::datatypes::UInt32Type;

    let modes = [
        ("positional", true, true),
        ("opendal", false, true),
        ("coalesced", false, false),
        ("positional_coalesced", true, false),
        ("positional_one_worker", true, false),
        ("opendal_reused_reader", false, false),
    ];
    // The sample-only replay uses OpenDAL fetch for concurrent ranges.
    let modes = if case == "samples_only" {
        &modes[..3]
    } else if case == "one" && std::env::var_os("MITO_BENCH_COLD_IPC").is_none() {
        &modes[..]
    } else if case == "one" {
        &modes[..5]
    } else {
        &modes[..4]
    };
    let mut modes = modes.to_vec();
    if case != "samples_only" && std::env::var_os("MITO_BENCH_IPC_COMPARE_NATIVE").is_some() {
        modes.push(("native_coalesced", false, false));
    }
    let cold = std::env::var_os("MITO_BENCH_COLD_IPC").is_some();
    let mut observations = [const { Vec::new() }; 7];
    let mut reused_reader = None;
    let projection = Arc::<[String]>::from(projection);
    let mut fingerprint = None;
    for repeat in 0..12 {
        for offset in 0..modes.len() {
            let arm = (repeat + offset) % modes.len();
            let (mode, positional, separate) = modes[arm];
            bench_ipc_read_schedule(positional, separate);
            bench_ipc_native_backend(mode == "native_coalesced");
            let reader = if mode == "opendal_reused_reader" {
                Some(Arc::clone(
                    reused_reader.get_or_insert_with(|| Arc::new(runtime.block_on(open()))),
                ))
            } else {
                None
            };
            let io = bench_ipc_group_io();
            let before = bench_samples_stage_seconds();
            let opened = bench_samples_open_stage_seconds();
            let index_before = bench_samples_index_stage_seconds();
            let verified = !cold || verify_cold_fixture(artifact);
            let open = open.clone();
            let projection = projection.clone();
            let selection = selection.clone();
            let read = move || async move {
                let mut hash = DefaultHasher::new();
                let fresh;
                let reader = if let Some(reader) = &reader {
                    reader.as_ref()
                } else {
                    fresh = open().await;
                    &fresh
                };
                let rows = if case == "samples_only" {
                    reader
                        .scan_ipc_sample_pages(&projection, |batch| {
                            std::hint::black_box(batch);
                            if repeat == 0 {
                                consume_rows(batch, &projection, &mut hash);
                            }
                        })
                        .await
                        .unwrap()
                } else {
                    reader
                        .scan_ipc_flat(table_id, selection.as_deref(), &projection, |batch| {
                            std::hint::black_box(batch);
                            if repeat == 0 {
                                consume_rows(batch, &projection, &mut hash);
                                let keys = batch
                                    .column_by_name("__primary_key")
                                    .unwrap()
                                    .as_any()
                                    .downcast_ref::<DictionaryArray<UInt32Type>>()
                                    .unwrap();
                                let values = keys
                                    .values()
                                    .as_any()
                                    .downcast_ref::<BinaryArray>()
                                    .unwrap();
                                for index in keys.keys().values() {
                                    values.value(*index as usize).hash(&mut hash);
                                }
                            }
                        })
                        .await
                };
                (rows, hash.finish())
            };
            let started = Instant::now();
            let (rows, hash) = if mode == "positional_one_worker" {
                let handle = runtime.handle().clone();
                runtime.block_on(async {
                    tokio::task::spawn_blocking(move || handle.block_on(read()))
                        .await
                        .unwrap()
                })
            } else {
                runtime.block_on(read())
            };
            let elapsed = started.elapsed().as_secs_f64() * 1000.;
            assert_eq!(expected_rows, rows);
            if repeat == 0 {
                assert_eq!(*fingerprint.get_or_insert(hash), hash);
                continue;
            }
            if !verified {
                continue;
            }
            let after = bench_samples_stage_seconds();
            let open = bench_samples_open_stage_seconds();
            let stage = std::array::from_fn::<_, 7, _>(|i| (after[i] - before[i]) * 1000.);
            let open = std::array::from_fn::<_, 8, _>(|i| (open[i] - opened[i]) * 1000.);
            let index_after = bench_samples_index_stage_seconds();
            let index =
                std::array::from_fn::<_, 3, _>(|i| (index_after[i] - index_before[i]) * 1000.);
            let now = bench_ipc_group_io();
            let range_ms = (now.2 - io.2) * 1000.;
            observations[arm].push((
                elapsed,
                now.0 - io.0,
                now.1 - io.1,
                range_ms,
                stage,
                open,
                index,
            ));
        }
    }
    bench_ipc_read_schedule(false, false);
    bench_ipc_native_backend(false);
    for ((mode, ..), mut rows) in modes.iter().copied().zip(observations) {
        if rows.is_empty() {
            println!("same_file_cold,{case},{mode},unverified");
            continue;
        }
        if cold {
            println!("same_file_cold,{case},{mode},{}", rows.len());
        }
        rows.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        let (
            elapsed,
            bytes,
            calls,
            range_ms,
            [directory, fetch, keys, samples, batch, unpack, prune],
            open,
            index,
        ) = rows[rows.len() / 2];
        let open_total: f64 = open.iter().sum();
        println!(
            "same_file_ipc,{case},{mode},{elapsed:.3},{bytes},{calls},{open_total:.3},{range_ms:.3},{directory:.3},{fetch:.3},{keys:.3},{samples:.3},{batch:.3}"
        );
        println!("same_file_ipc_directory,{case},{mode},{unpack:.3},{prune:.3}");
        let [
            manifest_reader,
            manifest_read,
            manifest_decode,
            part_reader,
            header,
            footer,
            index_read,
            index_decode,
        ] = open;
        let [checksum, entries, inventory] = index;
        println!(
            "same_file_open,{case},{mode},{manifest_reader:.3},{manifest_read:.3},{manifest_decode:.3},{part_reader:.3},{header:.3},{footer:.3},{index_read:.3},{index_decode:.3},{checksum:.3},{entries:.3},{inventory:.3}"
        );
    }
}

pub(crate) fn run(
    runtime: &tokio::runtime::Runtime,
    metadata: &Arc<RegionMetadata>,
    batches: &[RecordBatch],
) {
    let outputs = runtime.block_on(async {
        let mut outputs = Vec::new();
        for (format, compress) in [
            (FormatType::Flat, false),
            (FormatType::Narthex, false),
            (FormatType::Narthex, true),
        ] {
            let (env, layer, request) =
                prepare_fixture_write(metadata, batches, format, compress).await;
            let files = layer
                .write_sst(
                    request,
                    &WriteOptions::default(),
                    &mut Metrics::new(WriteType::Flush),
                )
                .await
                .unwrap();
            assert_eq!(files.len(), 1);
            let region = layer.build_region_dir(metadata.region_id);
            let dir = env.data_home().join("data").join(&region);
            let files = files.into_iter().map(Arc::new).collect::<Vec<_>>();
            outputs.push((env, layer, region, dir, files));
        }
        outputs
    });
    let projection = [
        metadata.time_index_column().column_schema.name.clone(),
        metadata
            .field_columns()
            .find(|column| column.column_schema.data_type.as_arrow_type() == DataType::Float64)
            .unwrap()
            .column_schema
            .name
            .clone(),
    ];
    let same_file = std::env::var_os("MITO_BENCH_SAME_IPC_FILE").is_some();
    if same_file {
        if let Some(export) = std::env::var_os("MITO_BENCH_EXPORT_IPC_FILE") {
            let (_, _, _, dir, files) = &outputs[1];
            let artifact = dir.join(files[0].file_id.to_string());
            let export = std::path::PathBuf::from(export);
            std::fs::create_dir(&export).unwrap();
            for entry in std::fs::read_dir(artifact).unwrap() {
                let entry = entry.unwrap();
                std::fs::copy(entry.path(), export.join(entry.file_name())).unwrap();
            }
            let part = std::fs::read(export.join("part-0.samples")).unwrap();
            let descriptor = std::fs::read(export.join("manifest.json")).unwrap();
            let (part, tail_size) = bench_ipc_repack_tail(&part, &descriptor);
            std::fs::write(export.join("part-tail.prototype"), &part).unwrap();
            let mut opens = Vec::new();
            for repeat in 0..21 {
                let started = Instant::now();
                let groups =
                    runtime.block_on(bench_ipc_open_tail(&export, part.len() as u64, tail_size));
                assert!(groups > 0);
                if repeat > 0 {
                    opens.push(started.elapsed().as_micros());
                }
            }
            opens.sort_unstable();
            println!("native_tail_open,{},{}", tail_size, opens[opens.len() / 2]);
        }
        assert!(cfg!(unix));
        let (_, layer, region, dir, files) = &outputs[1];
        let store = layer.object_store().clone();
        let region = region.clone();
        let file = files[0].clone();
        let region_id = metadata.region_id;
        same_file_ipc(
            runtime,
            async move || BenchSamples::open(store.clone(), &region, region_id, &file, false).await,
            &projection,
            None,
            None,
            batches.iter().map(RecordBatch::num_rows).sum(),
            "samples_only",
            &dir.join(files[0].file_id.to_string()),
        );
    }
    if !same_file && std::env::var_os("MITO_BENCH_IPC_SAMPLES").is_some() {
        let (_, layer, region, _, files) = &outputs[1];
        let mut timings = Vec::new();
        let mut bytes = 0;
        let mut requests = 0;
        for _ in 0..9 {
            let before = bench_samples_read_counters();
            let calls = bench_samples_read_calls();
            let start = Instant::now();
            let rows = runtime.block_on(async {
                BenchSamples::open(
                    layer.object_store().clone(),
                    region,
                    metadata.region_id,
                    &files[0],
                    false,
                )
                .await
                .scan_ipc_sample_pages(&projection, |batch| {
                    std::hint::black_box(batch);
                })
                .await
                .unwrap()
            });
            timings.push(start.elapsed());
            bytes = bench_samples_read_counters()[1] - before[1];
            requests = bench_samples_read_calls() - calls;
            assert_eq!(
                rows,
                batches.iter().map(RecordBatch::num_rows).sum::<usize>()
            );
        }
        timings.sort_unstable();
        println!(
            "ipc_samples_only,{:.3},{bytes},{requests}",
            timings[4].as_secs_f64() * 1000.
        );
    }
    if let Some(path) = std::env::var_os("MITO_BENCH_IPC_READ_PROFILE") {
        let (_, layer, region, _, files) = &outputs[1];
        let scan = || {
            runtime.block_on(async {
                BenchSamples::open(
                    layer.object_store().clone(),
                    region,
                    metadata.region_id,
                    &files[0],
                    false,
                )
                .await
                .scan_series_set(None, None, &projection, |_| ())
                .await
            })
        };
        let expected = scan();
        let guard = pprof::ProfilerGuardBuilder::default()
            .frequency(499)
            .blocklist(&["libc", "libgcc", "pthread", "vdso"])
            .build()
            .unwrap();
        for _ in 0..10 {
            assert_eq!(scan(), expected);
        }
        let profile = guard.report().build().unwrap();
        drop(guard);
        profile
            .flamegraph(std::fs::File::create(path).unwrap())
            .unwrap();
        return;
    }
    let mut series = BTreeMap::<SeriesId, BTreeSet<Vec<u8>>>::new();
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
            series
                .entry(read_prevalidated_series_ids(key).unwrap())
                .or_default()
                .insert(key.to_vec());
        }
    }
    let mut by_table = BTreeMap::<u32, Vec<SeriesId>>::new();
    for &id in series.keys() {
        by_table.entry(id.0).or_default().push(id);
    }
    let (&table, candidates) = by_table.iter().max_by_key(|(_, ids)| ids.len()).unwrap();
    let parquet = outputs[0]
        .3
        .join(format!("{}.parquet", outputs[0].4[0].file_id));
    let parquet_metadata = ArrowReaderMetadata::load(
        &File::open(&parquet).unwrap(),
        ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional),
    )
    .unwrap();
    let scenarios = [
        ("full", 0, false),
        ("one", 1, false),
        ("clustered_32", 32, false),
        ("scattered_32", 32, true),
        ("clustered_1024", 1024, false),
        ("scattered_1024", 1024, true),
    ];
    for (name, count, spread) in scenarios {
        if count > candidates.len() {
            continue;
        }
        let selection = (count > 0).then(|| {
            assert!(candidates.len() >= count);
            (0..count)
                .map(|i| {
                    candidates[if spread {
                        i * candidates.len() / count
                    } else {
                        candidates.len() / 2 + i - count / 2
                    }]
                })
                .collect::<BTreeSet<_>>()
        });
        let keys = selection.as_ref().map(|ids| {
            ids.iter()
                .flat_map(|id| series[id].iter().cloned())
                .collect::<Vec<_>>()
        });
        let exact = keys
            .as_deref()
            .map(BenchSeriesSelection::from_keys)
            .map(Arc::new);
        let mut expected = DefaultHasher::new();
        let expected_rows = parquet_scan(
            &parquet,
            Some(&parquet_metadata),
            selection.as_ref(),
            &projection,
            |batch| consume_rows(batch, &projection, &mut expected),
        )
        .0;
        let expected = expected.finish();
        assert!(expected_rows > 0);
        if same_file {
            if matches!(name, "full" | "one" | "scattered_1024") {
                let (_, layer, region, dir, files) = &outputs[1];
                let store = layer.object_store().clone();
                let region = region.clone();
                let file = files[0].clone();
                let region_id = metadata.region_id;
                same_file_ipc(
                    runtime,
                    async move || {
                        BenchSamples::open(store.clone(), &region, region_id, &file, false).await
                    },
                    &projection,
                    selection.as_ref().map(|_| table),
                    exact.clone(),
                    expected_rows,
                    name,
                    &dir.join(files[0].file_id.to_string()),
                );
            }
            continue;
        }
        let mut input_rows = 0;
        let mut input_hash = DefaultHasher::new();
        for batch in batches {
            if let Some(ids) = &selection {
                let keys = cast(
                    batch.column_by_name("__primary_key").unwrap(),
                    &DataType::Binary,
                )
                .unwrap();
                let keys = keys.as_any().downcast_ref::<BinaryArray>().unwrap();
                let mask = BooleanArray::from_iter(keys.iter().map(|key| {
                    Some(
                        key.and_then(read_prevalidated_series_ids)
                            .is_some_and(|id| ids.contains(&id)),
                    )
                }));
                let filtered =
                    datatypes::arrow::compute::filter_record_batch(batch, &mask).unwrap();
                input_rows += filtered.num_rows();
                consume_rows(&filtered, &projection, &mut input_hash);
            } else {
                input_rows += batch.num_rows();
                consume_rows(batch, &projection, &mut input_hash);
            }
        }
        assert_eq!(
            (expected_rows, expected),
            (input_rows, input_hash.finish()),
            "{name}"
        );

        for (index, layout) in ["parquet", "narthex_raw", "narthex_paged"]
            .into_iter()
            .enumerate()
        {
            let (_, layer, region, dir, files) = &outputs[index];
            let open = |warm| {
                BenchSamples::open(
                    layer.object_store().clone(),
                    region,
                    metadata.region_id,
                    &files[0],
                    warm,
                )
            };
            let warm = (index > 0).then(|| runtime.block_on(open(true)));
            if let Some(reader) = &warm {
                let mut actual = DefaultHasher::new();
                let rows = runtime.block_on(reader.scan_series_set(
                    selection.as_ref().map(|_| table),
                    exact.as_deref(),
                    &projection,
                    |batch| consume_rows(batch, &projection, &mut actual),
                ));
                assert_eq!(
                    (rows, actual.finish()),
                    (expected_rows, expected),
                    "{layout}/{name}"
                );
            }
            for (cache, repeats) in [
                ("warm", 9),
                ("os_warm_no_reader_cache", 7),
                ("eviction_requested", 3),
            ] {
                let mut cpu = 0;
                let mut read_stage = [0.0; 5];
                let mut open_stage = [0.0; 8];
                let mut samples = Vec::new();
                for _ in 0..repeats {
                    let cached = cache == "warm";
                    if cache == "eviction_requested" {
                        evict_fixture_from_page_cache(dir);
                    }
                    let before = bench_samples_read_counters();
                    let calls_before = bench_samples_read_calls();
                    let stages_before = bench_samples_stage_seconds();
                    let open_before = bench_samples_open_stage_seconds();
                    let ticks = cpu_ticks();
                    let start = Instant::now();
                    let (rows, bytes, calls, prefilter_bytes, prefilter_us) = if index == 0 {
                        parquet_scan(
                            &parquet,
                            cached.then_some(&parquet_metadata),
                            selection.as_ref(),
                            &projection,
                            |_| (),
                        )
                    } else {
                        let rows = runtime.block_on(async {
                            if let Some(reader) = warm.as_ref().filter(|_| cached) {
                                reader
                                    .scan_series_set(
                                        selection.as_ref().map(|_| table),
                                        exact.as_deref(),
                                        &projection,
                                        |_| (),
                                    )
                                    .await
                            } else {
                                open(false)
                                    .await
                                    .scan_series_set(
                                        selection.as_ref().map(|_| table),
                                        exact.as_deref(),
                                        &projection,
                                        |_| (),
                                    )
                                    .await
                            }
                        });
                        let after = bench_samples_read_counters();
                        (
                            rows,
                            after[1] - before[1],
                            bench_samples_read_calls() - calls_before,
                            0,
                            0,
                        )
                    };
                    let elapsed = start.elapsed().as_micros();
                    cpu += cpu_ticks() - ticks;
                    if index != 0 {
                        let after = bench_samples_stage_seconds();
                        for i in 0..read_stage.len() {
                            read_stage[i] += after[i] - stages_before[i];
                        }
                        let open_after = bench_samples_open_stage_seconds();
                        for (i, elapsed) in open_stage.iter_mut().enumerate() {
                            *elapsed += open_after[i] - open_before[i];
                        }
                    }
                    assert_eq!(rows, expected_rows);
                    samples.push((elapsed, bytes, calls, prefilter_bytes, prefilter_us));
                }
                samples.sort_unstable();
                let (us, bytes, calls, prefilter_bytes, prefilter_us) = samples[samples.len() / 2];
                let [meta, fetch, key_decode, sample_decode, key_and_batch] =
                    read_stage.map(|seconds| seconds * 1000.0 / f64::from(repeats));
                if index != 0 {
                    let [
                        manifest_reader,
                        manifest_read,
                        manifest_decode,
                        part_reader,
                        header,
                        footer,
                        index_read,
                        index_decode,
                    ] = open_stage.map(|s| s * 1000.0 / f64::from(repeats));
                    println!(
                        "open_stage,{layout},{name},{cache},{manifest_reader:.3},{manifest_read:.3},{manifest_decode:.3},{part_reader:.3},{header:.3},{footer:.3},{index_read:.3},{index_decode:.3}"
                    );
                }
                println!(
                    "matched_stage,{layout},{name},{cache},{meta:.3},{fetch:.3},{key_decode:.3},{sample_decode:.3},{key_and_batch:.3}"
                );
                println!(
                    "matched,{layout},{name},{cache},{count},{expected_rows},{us},{bytes},{calls},{prefilter_bytes},{prefilter_us},{cpu},{repeats}"
                );
            }
        }
    }
}
