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

//! Run with FLUSH_FIXTURE pointing to the handoff directory and
//! cargo test --release -p mito2 --lib bench_narthex_flush -- --ignored --nocapture.
//! FLUSH_CASES selects comma-separated case names. FLUSH_DISK selects local storage.
//! FLUSH_RUNS defaults to 9 (discard iterations 0 and 1). Set FLUSH_PROFILE to an
//! existing directory for separate CPU captures. Each FLUSH line reports the case,
//! iteration, wall ms, process CPU ms, data bytes, series bytes and peak RSS in KiB.

use std::env;
use std::path::PathBuf;

use datatypes::arrow::array::{
    BinaryDictionaryBuilder, Float64Array, Float64Builder, TimestampMillisecondArray,
    TimestampMillisecondBuilder, UInt8Array, UInt8Builder, UInt64Array, UInt64Builder,
};
use mito_codec::row_converter::SparseOffsetsCache;
use mito_codec::row_converter::sparse::SparsePrimaryKeyView;
use nix::sys::time::TimeValLike;
use nix::time::{ClockId, clock_gettime};
use object_store::ObjectStore;
use object_store::services::{Fs, Memory};
use serde_json::Value;
use store_api::metadata::RegionMetadataRef;
use store_api::region_request::PathType;

use super::*;
use crate::access_layer::{Metrics, WriteType};
use crate::cache::CacheManager;
use crate::config::Mode;
use crate::memtable::EncodedData;
use crate::memtable::bulk::part::BulkPartEncoder;
use crate::series_index::format::SamplesReadRequest;
use crate::sst::parquet::WriteOptions;
use crate::sst::{FlatSchemaOptions, FormatType, to_flat_sst_arrow_schema};
use crate::test_util::sst_util::new_flat_source_from_record_batches;
use crate::test_util::{TestEnv, new_noop_file_purger};

const ROWS: usize = 1_000_000;
const SERIES: u64 = 406_610;

struct Fixture {
    metadata: RegionMetadataRef,
    file: FileMeta,
    batches: Vec<RecordBatch>,
}

async fn read_samples(
    store: ObjectStore,
    dir: &str,
    file: FileMeta,
    metadata: &RegionMetadata,
) -> Vec<RecordBatch> {
    let schema = to_flat_sst_arrow_schema(
        metadata,
        &FlatSchemaOptions::from_encoding(metadata.primary_key_encoding),
    );
    let reader = SamplesReader::open(store, FileHandle::new(file, new_noop_file_purger()), dir)
        .await
        .unwrap();
    let mut stream = reader
        .read(SamplesReadRequest {
            projection: [
                "greptime_timestamp",
                "__sequence",
                "__op_type",
                "greptime_value",
            ]
            .map(String::from)
            .to_vec(),
            ..Default::default()
        })
        .unwrap();
    let mut batches = Vec::new();
    let mut values = Float64Builder::new();
    let mut times = TimestampMillisecondBuilder::new();
    let mut keys = BinaryDictionaryBuilder::<UInt32Type>::new();
    let mut seq = UInt64Builder::new();
    let mut op = UInt8Builder::new();
    let mut rows = 0usize;
    while let Some(b) = stream.try_next().await.unwrap() {
        let ts = b
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap();
        let s = b.column(1).as_any().downcast_ref::<UInt64Array>().unwrap();
        let o = b.column(2).as_any().downcast_ref::<UInt8Array>().unwrap();
        let v = b.column(3).as_any().downcast_ref::<Float64Array>().unwrap();
        for i in 0..b.num_rows() {
            values.append_option(v.is_valid(i).then(|| v.value(i)));
            times.append_value(ts.value(i));
            keys.append(b.key().bytes()).unwrap();
            seq.append_value(s.value(i));
            op.append_value(o.value(i));
            rows += 1;
            if rows.is_multiple_of(8192) || rows == ROWS {
                batches.push(
                    RecordBatch::try_new(
                        schema.clone(),
                        vec![
                            Arc::new(values.finish()),
                            Arc::new(times.finish()),
                            Arc::new(keys.finish()),
                            Arc::new(seq.finish()),
                            Arc::new(op.finish()),
                        ],
                    )
                    .unwrap(),
                );
            }
        }
    }
    assert_eq!(rows, ROWS);
    batches
}

async fn verify_series(store: ObjectStore, dir: &str, file: FileMeta, batches: &[RecordBatch]) {
    let reader = ColumnarReader::open(store, FileHandle::new(file, new_noop_file_purger()), dir)
        .await
        .unwrap();
    let mut index = reader.read_full_keys();
    let mut remaining = 0u64;
    let mut prev: Vec<u8> = Vec::new();
    let mut series = 0;
    let mut labels = 0u64;
    let mut offsets = SparseOffsetsCache::new();
    for batch in batches {
        let keys = batch
            .column(2)
            .as_any()
            .downcast_ref::<DictionaryArray<UInt32Type>>()
            .unwrap();
        let values = keys
            .values()
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        for id in keys.keys().values() {
            let key = values.value(*id as usize);
            if remaining == 0 {
                let (exact, count) = index.try_next().await.unwrap().unwrap();
                assert!(prev.as_slice() < key);
                assert_eq!(exact.bytes(), key);
                SparsePrimaryKeyView::new(key, &mut offsets)
                    .unwrap()
                    .visit_label_ids(|_| {
                        labels += 1;
                        Ok(())
                    })
                    .unwrap();
                prev.clear();
                prev.extend_from_slice(key);
                remaining = count;
                series += 1;
            }
            assert_eq!(prev, key);
            remaining -= 1;
        }
    }
    assert_eq!(remaining, 0);
    assert_eq!(series, series_count());
    println!("Verified {series} exact series with {labels} labels");
    assert!(index.try_next().await.unwrap().is_none());
}

fn series_count() -> u64 {
    if env::var_os("SP_CASE").is_some() {
        ROWS as u64
    } else {
        SERIES
    }
}
async fn fixture() -> Fixture {
    if env::var_os("SP_CASE").is_some() {
        let (metadata, keys) = crate::series_index::columnar::tests::sparse_input();
        assert_eq!(keys.len(), ROWS);
        let schema = to_flat_sst_arrow_schema(
            &metadata,
            &FlatSchemaOptions::from_encoding(metadata.primary_key_encoding),
        );
        let mut batches = Vec::new();
        for chunk in keys.chunks(8192) {
            let mut b = BinaryDictionaryBuilder::<UInt32Type>::new();
            for key in chunk {
                b.append(key).unwrap();
            }
            let n = chunk.len();
            batches.push(
                RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(Float64Array::from(vec![1.; n])),
                        Arc::new(TimestampMillisecondArray::from(vec![1000; n])),
                        Arc::new(b.finish()),
                        Arc::new(UInt64Array::from(vec![1; n])),
                        Arc::new(UInt8Array::from(vec![api::v1::OpType::Put as u8; n])),
                    ],
                )
                .unwrap(),
            );
        }
        let ts = common_time::Timestamp::new_millisecond(1000);
        let file = FileMeta {
            region_id: metadata.region_id,
            file_id: FileId::random(),
            sequence: std::num::NonZeroU64::new(1),
            time_range: (ts, ts),
            ..Default::default()
        };
        return Fixture {
            metadata,
            file,
            batches,
        };
    }
    let root = PathBuf::from(env::var_os("FLUSH_FIXTURE").unwrap()).join("current");
    let json = |name: &str| {
        serde_json::from_slice::<Value>(&std::fs::read(root.join(name)).unwrap()).unwrap()
    };
    let metadata: RegionMetadataRef = Arc::new(
        serde_json::from_value(
            json("00000000000000001010.checkpoint")["checkpoint"]["metadata"].take(),
        )
        .unwrap(),
    );
    let mut edit = json("00000000000000001017.json")["actions"][0]["Edit"].take();
    let file: FileMeta = serde_json::from_value(edit["files_to_add"][0].take()).unwrap();
    let series = serde_json::from_value(edit["series_indexes_to_add"][0].take()).unwrap();
    let store = ObjectStore::new(Fs::default().root(root.to_str().unwrap())).unwrap();
    let batches = read_samples(store.clone(), "", file.clone(), &metadata).await;
    verify_series(store, "", series, &batches).await;
    Fixture {
        metadata,
        file,
        batches,
    }
}

struct Guard;

#[async_trait::async_trait]
impl SstWriteGuard for Guard {
    async fn before_create(&self, _: RegionFileId) -> Result<()> {
        Ok(())
    }
    async fn before_create_narthex(&self, _: RegionFileId, _: NarthexFileKind) -> Result<()> {
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Case {
    Flat,
    Both,
    Samples,
    BulkFlat,
    BulkBoth,
    Prepared,
}

impl Fixture {
    async fn run(&self, layer: &AccessLayer, case: Case, iteration: usize, profile: Option<&str>) {
        let options = WriteOptions::default();
        let cache = Arc::new(CacheManager::builder().build());
        let region = self.metadata.region_id;
        let seq = self.file.sequence.unwrap().get();
        let batches = self.batches.clone();
        let mut metrics = Metrics::new(WriteType::Flush);
        let flat = matches!(case, Case::Flat | Case::BulkFlat);
        let profiler = profile.map(|_| {
            pprof::ProfilerGuardBuilder::default()
                .frequency(199)
                .blocklist(&["libc", "libgcc", "pthread", "vdso"])
                .build()
                .unwrap()
        });
        let cpu = || {
            clock_gettime(ClockId::CLOCK_PROCESS_CPUTIME_ID)
                .unwrap()
                .num_nanoseconds()
        };
        // Reset the process RSS high-water mark after setup and previous read-backs.
        let reset = std::fs::write("/proc/self/clear_refs", "5").is_ok();
        let cpu_start = cpu();
        let mut phases = None;
        let mut resident = None;
        let start = Instant::now();
        let (info, series) = if matches!(case, Case::BulkFlat | Case::BulkBoth | Case::Prepared) {
            let schema = batches[0].schema();
            let part = BulkPartEncoder::new(self.metadata.clone(), options.row_group_size)
                .unwrap()
                .with_narthex_format(!flat)
                .encode_record_batch_iter(
                    Box::new(batches.into_iter().map(Ok)),
                    schema.clone(),
                    self.file.time_range.0.value(),
                    self.file.time_range.1.value(),
                    seq..=seq,
                    &mut Default::default(),
                )
                .unwrap()
                .unwrap();
            let encoded = start.elapsed();
            let mut info = part.to_sst_info(FileId::random()).unwrap();
            let data = part.encoded_data();
            let mut prepared = None;
            if case == Case::Prepared {
                // Simulate compaction finishing the index for an immutable encoded part.
                // Retain all parts in memory until the flush boundary.
                let EncodedData::Narthex(data) = &data else {
                    unreachable!()
                };
                let store = ObjectStore::new(Memory::default()).unwrap();
                let id = FileId::random();
                let mut writer = ColumnarSeriesFormat::default()
                    .narthex_writer(self.metadata.clone(), store.clone(), id, "")
                    .unwrap();
                for (key, count) in data.series_keys() {
                    writer.append_key(&key, count).await.unwrap();
                }
                let (file_size, meta) = writer.finish().await.unwrap();
                let prefix = location::narthex_series_index_dir("", id);
                let mut payloads = Vec::new();
                for i in 0..meta.parts.len() {
                    let path = location::narthex_part_path(&prefix, i, "series");
                    payloads.push(store.read(&path).await.unwrap().to_bytes());
                }
                prepared = Some((
                    FileMeta {
                        file_id: id,
                        region_id: region,
                        time_range: info.time_range,
                        file_size,
                        format: FileFormat::NarthexSeriesIndex(Box::new(meta)),
                        ..Default::default()
                    },
                    payloads,
                ));
            }
            let ready = start.elapsed();
            let cpu_ready = cpu();
            let mut uploaded = None;
            let index = match data {
                EncodedData::Narthex(data) => {
                    layer
                        .put_narthex_part(region, &data, &cache, false)
                        .await
                        .unwrap();
                    uploaded = Some(start.elapsed());
                    let index = if let Some((file, payloads)) = prepared {
                        let dir = location::narthex_series_index_dir(
                            &layer.build_region_dir(region),
                            file.file_id,
                        );
                        for (i, bytes) in payloads.into_iter().enumerate() {
                            let path = location::narthex_part_path(&dir, i, "series");
                            layer.object_store().write(&path, bytes).await.unwrap();
                        }
                        file
                    } else {
                        write_bulk_series(
                            layer,
                            None,
                            self.metadata.clone(),
                            &data,
                            info.time_range,
                            &Guard,
                        )
                        .await
                        .unwrap()
                    };
                    resident = Some((data, schema));
                    Some(index)
                }
                EncodedData::Parquet(data) => {
                    layer
                        .put_sst(
                            &data,
                            region,
                            &mut info,
                            &cache,
                            options.write_buffer_size,
                            None,
                            false,
                            &mut metrics,
                        )
                        .await
                        .unwrap();
                    None
                }
            };
            let done = start.elapsed();
            let uploaded = uploaded.unwrap_or(done);
            phases = Some((
                encoded,
                ready - encoded,
                uploaded - ready,
                done - uploaded,
                done - ready,
                cpu() - cpu_ready,
            ));
            (info, index)
        } else {
            let mut request = SstWriteRequest {
                index_build_inputs: None,
                op_type: OperationType::Flush,
                metadata: self.metadata.clone(),
                source: new_flat_source_from_record_batches(batches),
                cache_manager: cache,
                max_sequence: Some(seq),
                sst_write_format: if flat {
                    FormatType::Flat
                } else {
                    FormatType::Narthex
                },
                preserve_row_sequence: false,
                index_options: Default::default(),
                index_config: Default::default(),
                inverted_index_config: Default::default(),
                fulltext_index_config: Default::default(),
                bloom_filter_index_config: Default::default(),
            };
            // Compare just the formats, excluding optional auxiliary indexes in both paths.
            request.bloom_filter_index_config.create_on_flush = Mode::Disable;
            request.inverted_index_config.create_on_flush = Mode::Disable;
            request.fulltext_index_config.create_on_flush = Mode::Disable;
            let (mut files, series) = if flat {
                (
                    layer
                        .write_sst_with_context(request, &options, &mut metrics, Default::default())
                        .await
                        .unwrap(),
                    None,
                )
            } else {
                let sequence = request.sequence_override();
                write_samples(
                    layer,
                    request,
                    sequence,
                    None,
                    None,
                    case == Case::Both,
                    false,
                )
                .await
                .unwrap()
            };
            assert_eq!(files.len(), 1);
            (files.pop().unwrap(), series)
        };
        let wall_ms = start.elapsed().as_secs_f64() * 1000.;
        let cpu_ms = (cpu() - cpu_start) as f64 / 1e6;
        if let Some(guard) = profiler {
            let report = guard.report().build().unwrap();
            assert!(!report.data.is_empty());
            let prefix = format!("{}/{case:?}-{iteration}", profile.unwrap());
            std::fs::write(format!("{prefix}.txt"), format!("{report:?}")).unwrap();
            report
                .flamegraph(std::fs::File::create(format!("{prefix}.svg")).unwrap())
                .unwrap();
        }
        let status = std::fs::read_to_string("/proc/self/status").unwrap();
        let peak = status
            .lines()
            .find(|line| line.starts_with("VmHWM:"))
            .unwrap()
            .split_whitespace()
            .nth(1)
            .unwrap();
        let peak = if reset { peak } else { "NA" };
        println!(
            "FLUSH {case:?} {iteration} {wall_ms:.3} {cpu_ms:.3} {} {} {peak}",
            info.file_size,
            series.as_ref().map_or(0, |s| s.file_size)
        );
        assert_eq!(info.num_rows, ROWS);
        assert_eq!(info.time_range, self.file.time_range);
        assert_eq!(
            series.is_some(),
            matches!(case, Case::Both | Case::BulkBoth | Case::Prepared)
        );
        if let Some((encode, build, upload, index, flush, flush_cpu)) = phases {
            let ms = |t: std::time::Duration| t.as_secs_f64() * 1000.;
            println!(
                "PHASE {case:?} {iteration} {:.3} {:.3} {:.3} {:.3} {:.3} {:.3}",
                ms(encode),
                ms(build),
                ms(upload),
                ms(index),
                ms(flush),
                flush_cpu as f64 / 1e6
            );
            if let Some((part, schema)) = resident {
                let size = part.size_bytes();
                if env::var_os("FLUSH_SCAN").is_some() {
                    let start = Instant::now();
                    let mut rows = 0;
                    let mut batches = 0;
                    for result in part.read(schema) {
                        let batch = std::hint::black_box(result.unwrap());
                        rows += batch.num_rows();
                        batches += 1;
                    }
                    assert_eq!(rows, ROWS);
                    println!(
                        "SCAN {case:?} {iteration} {:.3} {size} {batches}",
                        ms(start.elapsed())
                    );
                }
                println!("RETAIN {case:?} {iteration} {size}");
            }
        }
        if iteration != 0 || profile.is_some() {
            return;
        }
        let store = layer.object_store();
        let dir = layer.build_region_dir(region);
        if flat {
            let path = location::sst_file_path(
                layer.table_dir(),
                RegionFileId::new(region, info.file_id),
                layer.path_type(),
            );
            let bytes = store.read(&path).await.unwrap().to_bytes();
            assert_eq!(bytes.len() as u64, info.file_size);
            let reader =
                parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes)
                    .unwrap()
                    .with_batch_size(8192)
                    .build()
                    .unwrap();
            let mut count = 0;
            for b in reader {
                let b = b.unwrap();
                let expected = &self.batches[count];
                for (i, c) in b.columns().iter().enumerate() {
                    if i == 2 {
                        assert_eq!(
                            cast(c, &DataType::Binary).unwrap().as_ref(),
                            cast(expected.column(i), &DataType::Binary)
                                .unwrap()
                                .as_ref()
                        );
                    } else {
                        assert_eq!(c, expected.column(i));
                    }
                }
                count += 1;
            }
            assert_eq!(count, self.batches.len());
        } else {
            assert_eq!(info.num_series, series_count());
            let file = FileMeta {
                region_id: region,
                file_id: info.file_id,
                file_size: info.file_size,
                format: info.format,
                time_range: info.time_range,
                ..Default::default()
            };
            let actual = read_samples(store.clone(), &dir, file.clone(), &self.metadata).await;
            assert!(actual == self.batches);
            if let Some(index) = series {
                verify_series(store.clone(), &dir, index.clone(), &self.batches).await;
                if let Some(output) = env::var_os("FLUSH_EXPORT") {
                    let root = PathBuf::from(output).join(format!("{case:?}/current"));
                    std::fs::create_dir_all(&root).unwrap();
                    let source =
                        PathBuf::from(env::var_os("FLUSH_FIXTURE").unwrap()).join("current");
                    let checkpoint = "00000000000000001010.checkpoint";
                    std::fs::copy(source.join(checkpoint), root.join(checkpoint)).unwrap();
                    let name = "00000000000000001017.json";
                    let mut edit: Value =
                        serde_json::from_slice(&std::fs::read(source.join(name)).unwrap()).unwrap();
                    let dest = &mut edit["actions"][0]["Edit"];
                    dest["files_to_add"][0] = serde_json::to_value(&file).unwrap();
                    dest["series_indexes_to_add"][0] = serde_json::to_value(&index).unwrap();
                    for meta in [&file, &index] {
                        let (prefix, ext, count) = match &meta.format {
                            FileFormat::NarthexSeriesIndex(m) => (
                                location::narthex_series_index_dir(&dir, meta.file_id),
                                "series",
                                m.parts.len(),
                            ),
                            FileFormat::NarthexSamples(m) => (
                                location::narthex_samples_dir(&dir, meta.file_id),
                                "samples",
                                m.parts.len(),
                            ),
                            _ => unreachable!(),
                        };
                        for i in 0..count {
                            let path = location::narthex_part_path(&prefix, i, ext);
                            let out =
                                root.join(path.strip_prefix(&dir).unwrap().trim_start_matches('/'));
                            std::fs::create_dir_all(out.parent().unwrap()).unwrap();
                            std::fs::write(out, store.read(&path).await.unwrap().to_bytes())
                                .unwrap();
                        }
                    }
                    std::fs::write(root.join(name), serde_json::to_vec(&edit).unwrap()).unwrap();
                }
            }
        }
    }
}

#[tokio::test]
#[ignore = "requires the external Narthex L0 fixture"]
async fn bench_narthex_flush() {
    use Case::*;
    let fixture = fixture().await;
    let profile = env::var("FLUSH_PROFILE").ok();
    let disk = env::var_os("FLUSH_DISK").is_some();
    let filter = env::var("FLUSH_CASES").unwrap_or_default();
    let mut cases = [Flat, Both, Samples, BulkFlat, BulkBoth, Prepared]
        .into_iter()
        .filter(|c| {
            (filter.is_empty() && *c != Prepared)
                || filter.split(',').any(|s| s == format!("{c:?}"))
        })
        .collect::<Vec<_>>();
    assert!(!cases.is_empty());
    let runs = env::var("FLUSH_RUNS").map_or(9, |s| s.parse().unwrap());
    for i in 0..runs {
        for &case in &cases {
            let mut env = TestEnv::new().await;
            let store = if disk {
                env.init_object_store_manager()
            } else {
                ObjectStore::new(Memory::default()).unwrap()
            };
            let layer = AccessLayer::new(
                "bench",
                PathType::Bare,
                store,
                env.get_puffin_manager(),
                env.get_intermediate_manager(),
            );
            fixture.run(&layer, case, i, profile.as_deref()).await;
        }
        cases.rotate_left(1);
    }
}
