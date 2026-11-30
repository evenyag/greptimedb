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

pub(super) mod matched_read;

use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use datatypes::arrow::compute::cast;
use datatypes::arrow::datatypes::DataType;
use datatypes::arrow::record_batch::RecordBatch;
use mito2::access_layer::{AccessLayer, OperationType, SstWriteRequest};
use mito2::cache::CacheManager;
use mito2::read::FlatSource;
use mito2::sst::parquet::PARQUET_METADATA_KEY;
use mito2::sst::{FlatSchemaOptions, FormatType, to_flat_sst_arrow_schema};
use mito2::test_util::TestEnv;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use store_api::metadata::RegionMetadata;
use store_api::region_request::PathType;

pub(super) fn read_parquet_fixture(path: &Path) -> (Arc<RegionMetadata>, Vec<RecordBatch>) {
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap()).unwrap();
    let mut key_stored = 0;
    let mut key_uncompressed = 0;
    let mut other_stored = 0;
    for group in builder.metadata().row_groups() {
        for column in group.columns() {
            if column
                .column_path()
                .parts()
                .first()
                .is_some_and(|name| name == "__primary_key")
            {
                key_stored += column.compressed_size();
                key_uncompressed += column.uncompressed_size();
            } else {
                other_stored += column.compressed_size();
            }
        }
    }
    eprintln!(
        "Parquet fixture: {} rows, {} row groups, key bytes {key_stored} stored / {key_uncompressed} uncompressed, other column bytes {other_stored}",
        builder.metadata().file_metadata().num_rows(),
        builder.metadata().num_row_groups(),
    );
    let metadata: Arc<RegionMetadata> = Arc::new(
        serde_json::from_str(
            builder
                .metadata()
                .file_metadata()
                .key_value_metadata()
                .unwrap()
                .iter()
                .find(|entry| entry.key == PARQUET_METADATA_KEY)
                .and_then(|entry| entry.value.as_deref())
                .expect("fixture must contain GreptimeDB region metadata"),
        )
        .unwrap(),
    );
    let schema = to_flat_sst_arrow_schema(
        &metadata,
        &FlatSchemaOptions::from_encoding(metadata.primary_key_encoding),
    );
    let batches = builder
        .with_batch_size(8192)
        .with_limit(1_000_000)
        .build()
        .unwrap()
        .map(|batch| {
            let batch = batch.unwrap();
            let columns = schema
                .fields()
                .iter()
                .map(|field| {
                    let column = batch
                        .column_by_name(field.name())
                        .unwrap_or_else(|| panic!("fixture column {} is missing", field.name()));
                    if column.data_type() == field.data_type() {
                        column.clone()
                    } else {
                        cast(column, field.data_type()).unwrap()
                    }
                })
                .collect();
            RecordBatch::try_new(schema.clone(), columns).unwrap()
        })
        .collect();
    (metadata, batches)
}

/// Replays one retained SST through both production SST writers.
/// Decode fixture batches before timing. Run with MITO_SST_FIXTURE set to the file path.
pub(super) async fn prepare_fixture_write(
    metadata: &Arc<RegionMetadata>,
    batches: &[RecordBatch],
    format: FormatType,
    compress_keys: bool,
) -> (TestEnv, AccessLayer, SstWriteRequest) {
    let mut env = TestEnv::new().await;
    let store = env.init_object_store_manager();
    let layer = AccessLayer::new(
        "fixture",
        PathType::Bare,
        store,
        env.get_puffin_manager(),
        env.get_intermediate_manager(),
    );
    let layer = if compress_keys {
        layer.with_benchmark_compressed_keys()
    } else {
        layer
    };
    (env, layer, fixture_write_request(metadata, batches, format))
}

pub(super) fn fixture_write_request(
    metadata: &Arc<RegionMetadata>,
    batches: &[RecordBatch],
    format: FormatType,
) -> SstWriteRequest {
    let source = FlatSource::new_iter(
        batches[0].schema(),
        Box::new(batches.to_vec().into_iter().map(Ok)),
    );
    SstWriteRequest {
        index_build_inputs: None,
        op_type: OperationType::Flush,
        metadata: metadata.clone(),
        source,
        cache_manager: Arc::new(CacheManager::builder().build()),
        max_sequence: None,
        sst_write_format: format,
        preserve_row_sequence: true,
        index_options: Default::default(),
        index_config: Default::default(),
        inverted_index_config: Default::default(),
        fulltext_index_config: Default::default(),
        bloom_filter_index_config: Default::default(),
    }
}

pub(super) fn evict_fixture_from_page_cache(path: &Path) {
    // Target only the files owned by this benchmark. Flush dirty pages first,
    // as POSIX_FADV_DONTNEED may otherwise leave them resident.
    let status = std::process::Command::new("python3")
        .args([
            "-c",
            r#"
import os
import sys
for root, _, files in os.walk(sys.argv[1]):
    for name in files:
        if not (name.endswith((".samples", ".parquet")) or name == "manifest.json"):
            continue
        with open(os.path.join(root, name), "rb", buffering=0) as source:
            os.fdatasync(source.fileno())
            os.posix_fadvise(source.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
"#,
        ])
        .arg(path)
        .status()
        .unwrap();
    assert!(status.success(), "could not evict the isolated fixture");
}

/// Request eviction of this fixture and check every page with mincore.
pub(super) fn verify_cold_fixture(path: &Path) -> bool {
    let status = std::process::Command::new("python3")
        .args([
            "-c",
            r#"
import ctypes as c
import os
import sys

libc = c.CDLL(None, use_errno=True)
libc.mmap.argtypes = [c.c_void_p, c.c_size_t, c.c_int, c.c_int, c.c_int, c.c_long]
libc.mmap.restype = c.c_void_p
libc.mincore.argtypes = [c.c_void_p, c.c_size_t, c.c_void_p]
libc.munmap.argtypes = [c.c_void_p, c.c_size_t]
page = os.sysconf("SC_PAGE_SIZE")
resident = False
checked = 0
for root, _, names in os.walk(sys.argv[1]):
    for name in names:
        if not (name.endswith(".samples") or name == "manifest.json"):
            continue
        with open(os.path.join(root, name), "rb", buffering=0) as source:
            fd = source.fileno()
            size = os.fstat(fd).st_size
            assert size > 0
            os.fdatasync(fd)
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
            address = libc.mmap(None, size, 1, 1, fd, 0)
            assert address != c.c_void_p(-1).value
            states = (c.c_ubyte * ((size + page - 1) // page))()
            try:
                assert libc.mincore(address, size, states) == 0
                resident |= any(state & 1 for state in states)
                checked += 1
            finally:
                assert libc.munmap(address, size) == 0
assert checked > 0
sys.exit(3 if resident else 0)
"#,
        ])
        .arg(path)
        .status()
        .unwrap();
    assert!(
        status.success() || status.code() == Some(3),
        "failed to check fixture page residency"
    );
    status.success()
}

/// Build a fixed-row replay with controlled, sorted series runs from real exact keys.
pub(super) fn with_series_density(
    batches: &[RecordBatch],
    run_rows: Option<usize>,
    timestamp: &str,
) -> Vec<RecordBatch> {
    use datatypes::arrow::array::{
        ArrayRef, BinaryArray, DictionaryArray, Int64Array, UInt32Array,
    };

    const ROWS: usize = 98_304;
    let key_name = "__primary_key";
    let schema = batches[0].schema();
    let mut run_ids = Vec::with_capacity(ROWS);
    let mut run_times = Vec::with_capacity(ROWS);
    let mut run_count = 0;
    while run_ids.len() < ROWS {
        // Mixed files have fifteen short runs followed by one long run.
        let width = run_rows.unwrap_or_else(|| if run_count % 16 == 15 { 64 } else { 2 });
        let take = width.min(ROWS - run_ids.len());
        run_ids.extend(std::iter::repeat_n(run_count, take));
        run_times.extend((0..take).map(|i| i as i64));
        run_count += 1;
    }
    eprintln!("controlled density: {ROWS} rows, {run_count} runs");
    let mut exact = Vec::<Vec<u8>>::new();
    for batch in batches {
        let keys = cast(batch.column_by_name(key_name).unwrap(), &DataType::Binary).unwrap();
        let keys = keys.as_any().downcast_ref::<BinaryArray>().unwrap();
        for key in keys.iter().flatten() {
            if exact.last().is_none_or(|last| last.as_slice() != key) {
                exact.push(key.to_vec());
                if exact.len() >= run_count {
                    break;
                }
            }
        }
        if exact.len() >= run_count {
            break;
        }
    }
    assert_eq!(exact.len(), run_count);
    let mut absolute = 0;
    batches
        .iter()
        .take(12)
        .map(|batch| {
            let rows = batch.num_rows();
            let first = run_ids[absolute];
            let last = run_ids[absolute + rows - 1];
            let dictionary = Arc::new(BinaryArray::from_iter_values(
                exact[first..=last].iter().map(Vec::as_slice),
            ));
            let keys = UInt32Array::from_iter_values(
                run_ids[absolute..absolute + rows]
                    .iter()
                    .map(|i| (i - first) as u32),
            );
            let primary: ArrayRef = Arc::new(DictionaryArray::new(keys, dictionary));
            let times: ArrayRef = Arc::new(Int64Array::from_iter_values(
                run_times[absolute..absolute + rows].iter().copied(),
            ));
            let arrays = schema
                .fields()
                .iter()
                .zip(batch.columns())
                .map(|(field, array)| {
                    if field.name() == key_name {
                        primary.clone()
                    } else if field.name() == timestamp {
                        cast(&times, field.data_type()).unwrap()
                    } else {
                        array.clone()
                    }
                })
                .collect();
            absolute += rows;
            RecordBatch::try_new(schema.clone(), arrays).unwrap()
        })
        .collect()
}
