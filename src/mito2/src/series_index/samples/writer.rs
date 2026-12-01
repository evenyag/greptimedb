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

//! Streaming sample writing with bounded blocks and owned outputs.

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use datatypes::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, DictionaryArray, Float64Array, StructArray, UInt8Array,
    UInt64Array,
};
use datatypes::arrow::compute::concat;
use datatypes::arrow::datatypes::{DataType, UInt32Type};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::prelude::DataType as _;
use datatypes::timestamp::timestamp_array_to_primitive;
use object_store::ObjectStore;
use snafu::ResultExt;
use store_api::metadata::RegionMetadataRef;
use store_api::storage::{FileId, consts};

use crate::error::{ComputeArrowSnafu, Result, SerdeJsonSnafu};
use crate::series_index::artifact::{ArtifactFormat, ArtifactMetadata, ArtifactObject};
use crate::series_index::artifact_writer::Outputs;
use crate::series_index::format::FormatWriter;
use crate::series_index::identity::{ExactSeriesKey, IdentityEncoding};
use crate::series_index::samples::histogram::ChunkBound;
use crate::series_index::samples::metadata::{
    self, Block, Column, KeyRef, Page, PageReference, pack,
};
use crate::series_index::samples::{
    ColumnarSamplesFormat, FLOAT64_ENCODING, KEY_PAGES_VERSION, MANIFEST_LIMIT, Manifest,
    MetricSeriesId, PAGED_RAW_KEYS_VERSION, Part, RAW_KEYS_VERSION, TimestampColumn, TimestampUnit,
    VERSION, ValueColumn, checksummed_keys, codec, histogram, invalid, ipc_pages, key_pages,
    require, valid_rows,
};

use crate::sst::DEFAULT_WRITE_BUFFER_SIZE;

/// Coalesces encoded columns across blocks before handing them to OpenDAL.
#[derive(Default)]
struct SampleBuffer {
    bytes: Vec<u8>,
}

impl SampleBuffer {
    async fn write(&mut self, outputs: &mut Outputs, mut bytes: &[u8]) -> Result<()> {
        let capacity = DEFAULT_WRITE_BUFFER_SIZE.as_bytes() as usize;
        while !bytes.is_empty() {
            if self.bytes.capacity() == 0 {
                self.bytes.reserve_exact(capacity);
            }
            let count = bytes.len().min(capacity - self.bytes.len());
            self.bytes.extend_from_slice(&bytes[..count]);
            bytes = &bytes[count..];
            if self.bytes.len() == capacity {
                self.flush(outputs).await?;
            }
        }
        Ok(())
    }

    async fn flush(&mut self, outputs: &mut Outputs) -> Result<()> {
        if !self.bytes.is_empty() {
            outputs.write(std::mem::take(&mut self.bytes)).await?;
        }
        Ok(())
    }
}

#[derive(Default)]
struct BlockScratch {
    timestamps: Vec<i64>,
    sequences: Vec<u64>,
    operations: Vec<u8>,
    encoded: Vec<u8>,
    compressed: Vec<u8>,
}

#[derive(Default)]
struct DescriptorScratch {
    raw: Vec<u8>,
    compressed: Vec<u8>,
}

struct Row {
    id: MetricSeriesId,
    time: i64,
    sequence: u64,
    operation: u8,
}
/// One field's values for the rows of the pending block, in row order.
enum PendingField {
    Float(Vec<Option<u64>>),
    /// Runs of rows borrowed from input batches, concatenated once when the block is encoded.
    Histogram {
        runs: Vec<(ArrayRef, usize, usize)>,
        bound: ChunkBound,
    },
}
impl PendingField {
    fn clear(&mut self) {
        match self {
            Self::Float(values) => values.clear(),
            Self::Histogram { runs, bound } => {
                runs.clear();
                *bound = ChunkBound::default();
            }
        }
    }

    fn new(field: &ValueColumn) -> Self {
        if field.is_histogram() {
            Self::Histogram {
                runs: Vec::new(),
                bound: ChunkBound::default(),
            }
        } else {
            Self::Float(Vec::new())
        }
    }
}
/// One input batch's column for a field.
enum FieldInput<'a> {
    Float(&'a Float64Array),
    Histogram(&'a ArrayRef, &'a StructArray),
}
#[derive(Default)]
pub(crate) struct SamplesWriteTimings {
    pub(crate) encode_blocks: Duration,
    pub(crate) encode_keys: Duration,
    pub(crate) descriptors: Duration,
    pub(crate) append_chunks: Duration,
    pub(crate) append_key: Duration,
    pub(crate) row_ingestion: Duration,
    pub(crate) flush_blocks: Duration,
    pub(crate) finish_groups: Duration,
    pub(crate) key_area: Duration,
    pub(crate) part_close: Duration,
    pub(crate) manifest_publish: Duration,
    pub(crate) part_tail_write: Duration,
    pub(crate) key_output: Duration,
    pub(crate) ipc_sample_bytes: u64,
    pub(crate) ipc_key_bytes: u64,
    pub(crate) ipc_directory_bytes: u64,
    pub(crate) ipc_visible_buffers: usize,
    pub(crate) part_directory: Duration,
    pub(crate) sample_preparation: Duration,
    pub(crate) part_close_wait: Duration,
    pub(crate) part_tail_bytes: usize,
    pub(crate) descriptor_bounds: Duration,
    pub(crate) descriptor_serialize: Duration,
    pub(crate) descriptor_pages: usize,
    pub(crate) sample_blocks: usize,
    pub(crate) descriptor_raw_bytes: usize,
    pub(crate) descriptor_stored_bytes: usize,
    pub(crate) nested_group_and_part: Duration,
}

pub(crate) struct SamplesWriter {
    timings: SamplesWriteTimings,
    override_sequence: Option<u64>,
    scratch: Option<BlockScratch>,
    descriptor_scratch: Option<DescriptorScratch>,
    stage_timers: bool,
    ipc_pages: Option<ipc_pages::Encoder>,
    sample_tail_sizes: Option<smallvec::SmallVec<[u64; 1]>>,
    contiguous_payload: bool,
    lz4_values: bool,
    linear_values: bool,
    shuffle_values: bool,
    packed_sequences: bool,
    skip_block_id_scan: bool,
    descriptor_compressor: Option<zstd::bulk::Compressor<'static>>,
    options: ColumnarSamplesFormat,
    manifest: Manifest,
    outputs: Outputs,
    compressor: zstd::bulk::Compressor<'static>,
    key_compressor: Option<zstd::bulk::Compressor<'static>>,
    output_buffer: SampleBuffer,
    /// Canonical sparse key of the series that owns `rows` and `last`.
    series_key: Option<ExactSeriesKey>,
    rows: Vec<Row>,
    /// Field values of `rows`, one entry per manifest field.
    fields: Vec<PendingField>,
    last: Option<(MetricSeriesId, i64, u64)>,
    ordinal: u64,
    leaves: Vec<Vec<Block>>,
    leaf_bytes: usize,
    descriptor_bytes: usize,
    position: u64,
    groups: Vec<metadata::Group>,
    group_rows: u64,
    group_blocks: u64,
    /// Keys and their checksums for the active group. Pending blocks reference offsets
    /// within this buffer until the final payload position is known.
    keys: Vec<u8>,
    manifest_bytes: usize,
    failed: bool,
}
impl SamplesWriter {
    /// Set a uniform effective sequence for the SST write.
    pub(crate) fn set_override_sequence(&mut self, sequence: Option<u64>) {
        self.override_sequence = sequence;
    }

    pub(crate) fn set_upload(&mut self, upload: crate::cache::write_cache::NarthexUpload) {
        self.outputs.upload = Some(upload);
    }

    pub fn new(
        options: ColumnarSamplesFormat,
        metadata: RegionMetadataRef,
        store: ObjectStore,
        prefix: &str,
        source_file_id: FileId,
        generation: FileId,
    ) -> Result<Self> {
        super::validate_narthex_metadata(&metadata)?;
        require(
            (1..=super::MAX_ROWS).contains(&options.block_rows)
                && (1..=metadata::ROOT_CAPACITY).contains(&options.root_capacity)
                && (188..=metadata::PAGE_LIMIT).contains(&options.page_bytes)
                && options.part_bytes > 0
                && options.metadata_bytes > 0,
            "invalid samples packing options",
        )?;
        let timestamp = metadata.time_index_column();
        let DataType::Timestamp(unit, None) = timestamp.column_schema.data_type.as_arrow_type()
        else {
            return Err(invalid("samples require a timestamp time index"));
        };
        let fields = metadata
            .field_columns()
            .map(ValueColumn::new)
            .collect::<Result<Vec<_>>>()?;
        let pending_fields = fields.iter().map(PendingField::new).collect();
        let no_key_checksum =
            cfg!(feature = "test") && std::env::var_os("MITO_BENCH_NO_KEY_CHECKSUM").is_some();
        let inline_tail = options.ipc_samples.is_some()
            && (options.inline_ipc_tail
                || (cfg!(feature = "test") && std::env::var_os("MITO_BENCH_IPC_TAIL").is_some()));
        let ipc = options
            .ipc_samples
            .map(|compress| ipc_pages::Encoder::new(compress, !inline_tail))
            .transpose()?;
        let ipc_samples = ipc.is_some();
        let manifest = Manifest {
            prefix: prefix.to_string(),
            format: ArtifactFormat::ColumnarSamples,
            version: if inline_tail {
                super::IPC_TAIL_VERSION
            } else if ipc_samples {
                super::IPC_PAGES_VERSION
            } else {
                match (options.compress_keys, no_key_checksum) {
                    (true, true) => PAGED_RAW_KEYS_VERSION,
                    (true, false) => KEY_PAGES_VERSION,
                    (false, true) => RAW_KEYS_VERSION,
                    (false, false) => VERSION,
                }
            },
            identity_encoding: if options.compress_keys && !ipc_samples {
                IdentityEncoding::ExactSparseKeyPages
            } else {
                IdentityEncoding::CURRENT_SAMPLES
            },
            region_id: metadata.region_id.as_u64(),
            source_file_id,
            generation,
            timestamp: TimestampColumn {
                column_id: timestamp.column_id,
                name: timestamp.column_schema.name.clone(),
                unit: TimestampUnit::from_arrow(&unit),
            },
            fields,
            files: Vec::new(),
        };
        manifest.validate_schema()?;
        require(
            prefix.ends_with('/') && !prefix.split('/').any(|part| part == ".."),
            "invalid samples output prefix",
        )?;
        let manifest_bytes = serde_json::to_vec(&manifest).context(SerdeJsonSnafu)?.len();
        require(
            manifest_bytes <= MANIFEST_LIMIT,
            "samples schema exceeds manifest limit",
        )?;
        let key_compressor = if options.compress_keys {
            Some(
                zstd::bulk::Compressor::new(1)
                    .map_err(|error| invalid(format!("sample key compressor: {error}")))?,
            )
        } else {
            None
        };
        #[cfg(feature = "test")]
        let (reuse_buffers, reuse_descriptors, stage_timers, fast_descriptors) = (
            std::env::var_os("MITO_BENCH_REUSE_SAMPLES").is_some(),
            std::env::var_os("MITO_BENCH_REUSE_DESCRIPTORS").is_some(),
            std::env::var_os("MITO_BENCH_STAGE_TIMERS").is_some(),
            std::env::var_os("MITO_BENCH_FAST_DESCRIPTORS").is_some(),
        );
        #[cfg(not(feature = "test"))]
        let (reuse_buffers, reuse_descriptors, stage_timers, fast_descriptors) =
            (false, false, false, false);
        #[cfg(feature = "test")]
        let contiguous_payload = std::env::var_os("MITO_BENCH_CONTIGUOUS_PAYLOAD").is_some();
        #[cfg(not(feature = "test"))]
        let contiguous_payload = false;
        let descriptor_compressor = if fast_descriptors {
            Some(
                zstd::bulk::Compressor::new(1)
                    .map_err(|e| invalid(format!("descriptor compression: {e}")))?,
            )
        } else {
            None
        };
        Ok(Self {
            override_sequence: None,
            scratch: (reuse_buffers || contiguous_payload).then(BlockScratch::default),
            descriptor_scratch: reuse_descriptors.then(DescriptorScratch::default),
            stage_timers,
            ipc_pages: ipc,
            sample_tail_sizes: inline_tail.then(Default::default),
            contiguous_payload,
            lz4_values: cfg!(feature = "test")
                && std::env::var_os("MITO_BENCH_LZ4_SAMPLE_VALUES").is_some(),
            linear_values: cfg!(feature = "test")
                && std::env::var_os("MITO_BENCH_LINEAR_SAMPLE_VALUES").is_some(),
            shuffle_values: cfg!(feature = "test")
                && std::env::var_os("MITO_BENCH_SHUFFLED_SAMPLE_VALUES").is_some(),
            packed_sequences: cfg!(feature = "test")
                && std::env::var_os("MITO_BENCH_PACKED_SAMPLE_SEQUENCES").is_some(),
            skip_block_id_scan: cfg!(feature = "test")
                && std::env::var_os("MITO_BENCH_SKIP_BLOCK_ID_SCAN").is_some(),
            descriptor_compressor,
            timings: Default::default(),
            options,
            key_compressor,
            manifest,
            outputs: Outputs {
                store,
                active: None,
                paths: Vec::new(),
                committed: false,
                upload: None,
            },
            compressor: zstd::bulk::Compressor::new(3)
                .map_err(|e| invalid(format!("sample compression: {e}")))?,
            output_buffer: SampleBuffer::default(),
            series_key: None,
            rows: Vec::new(),
            fields: pending_fields,
            last: None,
            ordinal: 0,
            leaves: Vec::new(),
            leaf_bytes: 12,
            descriptor_bytes: 0,
            position: 0,
            groups: Vec::new(),
            group_rows: 0,
            group_blocks: 0,
            keys: Vec::new(),
            manifest_bytes,
            failed: false,
        })
    }
    async fn write_ipc_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let (samples, key) = ipc_pages::input_columns(batch, &self.manifest)?;
        let page_rows = ipc_pages::Encoder::page_rows(&samples);
        for offset in (0..samples.num_rows()).step_by(page_rows) {
            if self.outputs.active.is_none() {
                let id = u32::try_from(self.manifest.files.len())
                    .map_err(|_| invalid("too many sample parts"))?;
                self.outputs.open(self.manifest.part_path(id)).await?;
                self.output_buffer
                    .write(&mut self.outputs, &metadata::header(self.manifest.version))
                    .await?;
                self.position = metadata::HEADER_SIZE;
            }
            let input = samples.slice(offset, page_rows.min(samples.num_rows() - offset));
            let start = Instant::now();
            let encoder = self.ipc_pages.as_mut().unwrap();
            let page = encoder.encode(&input, batch.column(key).as_ref(), offset, self.position)?;
            self.timings.encode_blocks += start.elapsed();
            let end = page.group.root.payload.end()?;
            self.timings.ipc_sample_bytes += page.group.payload_end - page.group.start;
            self.timings.ipc_key_bytes += page.key_area.len() as u64;
            self.timings.ipc_directory_bytes += page.directory.len() as u64;
            self.timings.ipc_visible_buffers = self.timings.ipc_visible_buffers.max(
                DEFAULT_WRITE_BUFFER_SIZE.as_bytes() as usize
                    + page.sample.ipc_message.capacity()
                    + page.sample.arrow_data.capacity()
                    + page.key_area.capacity()
                    + page.directory.capacity()
                    + self.groups.capacity() * std::mem::size_of::<metadata::Group>(),
            );
            let length = page.sample.ipc_message.len();
            self.output_buffer
                .write(&mut self.outputs, &(length as u64).to_le_bytes())
                .await?;
            self.output_buffer
                .write(&mut self.outputs, &page.sample.ipc_message)
                .await?;
            self.output_buffer
                .write(
                    &mut self.outputs,
                    &[0; 7][..length.next_multiple_of(8) - length],
                )
                .await?;
            self.output_buffer
                .write(&mut self.outputs, &page.sample.arrow_data)
                .await?;
            self.output_buffer
                .write(&mut self.outputs, &page.key_area)
                .await?;
            self.output_buffer
                .write(&mut self.outputs, &page.directory)
                .await?;
            encoder.recycle_key_area(page.key_area);
            self.groups.push(page.group);
            self.position = end;
            if self.position >= self.options.part_bytes || self.groups.len() == metadata::MAX_GROUPS
            {
                self.finish_part().await?;
            }
        }
        Ok(())
    }

    async fn write_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        require(batch.num_columns() >= 4, "samples require flat batches")?;
        let column = |name: &str| {
            batch
                .column_by_name(name)
                .ok_or_else(|| invalid(format!("missing sample input column {name}")))
        };
        let time = column(&self.manifest.timestamp.name)?;
        require(
            time.data_type() == &DataType::Timestamp(self.manifest.timestamp.unit.arrow(), None)
                && time.null_count() == 0,
            "samples timestamp type/null mismatch",
        )?;
        let (times, _) = timestamp_array_to_primitive(time)
            .ok_or_else(|| invalid("invalid sample timestamp array"))?;
        let sequence = column(consts::SEQUENCE_COLUMN_NAME)?
            .as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or_else(|| invalid("invalid sample sequence type"))?;
        let operations = column(consts::OP_TYPE_COLUMN_NAME)?
            .as_any()
            .downcast_ref::<UInt8Array>()
            .ok_or_else(|| invalid("invalid sample operation type"))?;
        require(
            sequence.null_count() == 0 && operations.null_count() == 0,
            "null sample sequence/operation",
        )?;
        let fields = self
            .manifest
            .fields
            .iter()
            .map(|field| {
                let array = column(&field.name)?;
                let input = if field.is_histogram() {
                    array
                        .as_struct_opt()
                        .map(|s| FieldInput::Histogram(array, s))
                } else {
                    array.as_any().downcast_ref().map(FieldInput::Float)
                };
                input.ok_or_else(|| invalid("invalid sample field array"))
            })
            .collect::<Result<Vec<_>>>()?;
        let keys = column(consts::PRIMARY_KEY_COLUMN_NAME)?;
        require(keys.null_count() == 0, "null sample primary key")?;
        let binary = keys.as_any().downcast_ref::<BinaryArray>();
        let dictionary = keys.as_any().downcast_ref::<DictionaryArray<UInt32Type>>();
        let values = dictionary.and_then(|d| d.values().as_any().downcast_ref::<BinaryArray>());
        require(
            binary.is_some() || values.is_some(),
            "samples require binary or UInt32 dictionary primary keys",
        )?;
        for i in 0..batch.num_rows() {
            let key = if let Some(binary) = binary {
                binary.value(i)
            } else {
                let dictionary = dictionary.ok_or_else(|| invalid("missing sample dictionary"))?;
                let values = values.ok_or_else(|| invalid("invalid sample dictionary values"))?;
                let index = dictionary.keys().value(i) as usize;
                require(
                    index < values.len() && !values.is_null(index),
                    "invalid sample dictionary key",
                )?;
                values.value(index)
            };
            let time = times.value(i);
            let seq = self.override_sequence.unwrap_or_else(|| sequence.value(i));
            let op = operations.value(i);
            require(op <= 1, "unknown sample operation")?;
            // Identity is the exact sparse key, not `(table_id, tsid)`: two distinct
            // series may share a `tsid`, and every block records which exact key owns it.
            let new_series = self
                .series_key
                .as_ref()
                .is_none_or(|current| current.bytes() != key);
            if new_series {
                let exact = ExactSeriesKey::from_prevalidated_sparse_key(key)
                    .ok_or_else(|| invalid("sample series key is shorter than its ID fields"))?;
                if self.last.is_some() {
                    // Rows arrive in canonical sparse-key order.
                    let previous = self
                        .series_key
                        .as_ref()
                        .ok_or_else(|| invalid("missing sample series key"))?;
                    require(
                        exact > *previous,
                        "sample input is not sorted by primary key",
                    )?;
                    // A different key that shares `(table_id, tsid)` is a different
                    // series: it opens its own block, which records its exact key, so
                    // timestamps and ordinals may restart.
                    self.flush_block().await?;
                    self.ordinal = 0;
                }
                self.series_key = Some(exact);
            }
            let id = match self.last {
                Some((id, last_time, last_seq)) if !new_series => {
                    // The same exact series continues: the existing monotonic rules hold.
                    require(
                        time > last_time || (time == last_time && seq <= last_seq),
                        "sample input is not sorted",
                    )?;
                    id
                }
                _ => self
                    .series_key
                    .as_ref()
                    .ok_or_else(|| invalid("missing sample series key"))?
                    .id(),
            };
            let mut bounds = self.histogram_bounds(&fields, i);
            if self.rows.len() == self.options.block_rows
                || !valid_rows(self.rows.len() + 1, fields.len())
                || bounds.is_none()
            {
                self.flush_block().await?;
                bounds = self.histogram_bounds(&fields, i);
            }
            let mut bounds = bounds
                .ok_or_else(|| invalid("native histogram sample exceeds the chunk limit"))?
                .into_iter();
            self.rows.push(Row {
                id,
                time,
                sequence: seq,
                operation: op,
            });
            for (pending, input) in self.fields.iter_mut().zip(&fields) {
                match (pending, input) {
                    (PendingField::Float(values), FieldInput::Float(array)) => {
                        values.push(array.is_valid(i).then(|| array.value(i).to_bits()));
                    }
                    (PendingField::Histogram { runs, bound }, FieldInput::Histogram(array, _)) => {
                        *bound = bounds
                            .next()
                            .ok_or_else(|| invalid("missing native histogram bound"))?;
                        match runs.last_mut() {
                            Some((run, start, len))
                                if Arc::ptr_eq(run, array) && *start + *len == i =>
                            {
                                *len += 1
                            }
                            _ => runs.push(((*array).clone(), i, 1)),
                        }
                    }
                    _ => return Err(invalid("sample field kind changed between rows")),
                }
            }
            self.last = Some((id, time, seq));
        }
        Ok(())
    }
    /// Each histogram field's chunk bound with row `i` appended to the pending block, in field
    /// order, or `None` when one of those chunks would no longer fit.
    fn histogram_bounds(&self, fields: &[FieldInput<'_>], i: usize) -> Option<Vec<ChunkBound>> {
        self.fields
            .iter()
            .zip(fields)
            .filter_map(|(pending, input)| match (pending, input) {
                (PendingField::Histogram { bound, .. }, FieldInput::Histogram(_, array)) => {
                    Some(bound.with_row(array, i))
                }
                _ => None,
            })
            .collect()
    }
    async fn flush_block(&mut self) -> Result<()> {
        if self.rows.is_empty() {
            return Ok(());
        }
        let start = self.stage_timers.then(|| {
            (
                Instant::now(),
                self.timings.finish_groups + self.timings.part_close,
            )
        });
        let result = self.flush_block_inner().await;
        if let Some((start, nested)) = start {
            self.timings.flush_blocks += start.elapsed();
            self.timings.sample_blocks += 1;
            self.timings.nested_group_and_part +=
                self.timings.finish_groups + self.timings.part_close - nested;
        }
        result
    }

    async fn flush_block_inner(&mut self) -> Result<()> {
        let mut rows = std::mem::take(&mut self.rows);
        let mut fields = if self.scratch.is_some() {
            std::mem::take(&mut self.fields)
        } else {
            std::mem::replace(
                &mut self.fields,
                self.manifest.fields.iter().map(PendingField::new).collect(),
            )
        };
        let key = self
            .series_key
            .as_ref()
            .ok_or_else(|| invalid("sample block has no series key"))?;
        let started = Instant::now();
        let (mut block, chunks, preparation) = encode_block(
            &rows,
            &fields,
            key,
            &self.manifest,
            self.ordinal,
            &mut self.compressor,
            self.scratch.as_mut(),
            self.contiguous_payload,
            self.lz4_values,
            self.linear_values,
            self.shuffle_values,
            self.packed_sequences,
            self.skip_block_id_scan,
            self.stage_timers,
        )?;
        self.timings.sample_preparation += preparation;
        if self.scratch.is_some() {
            rows.clear();
            fields.iter_mut().for_each(PendingField::clear);
            self.rows = rows;
            self.fields = fields;
        }
        self.timings.encode_blocks += started.elapsed();
        // Bytes one copy of this series' key costs in a part's key area: the key and its stored
        // checksum.
        let checksummed = checksummed_keys(self.manifest.version);
        let key_len = key.bytes().len() as u64
            + if checksummed {
                metadata::KEY_CHECKSUM_BYTES
            } else {
                0
            };
        self.ordinal = self
            .ordinal
            .checked_add(1)
            .ok_or_else(|| invalid("sample ordinal overflow"))?;
        let size = metadata::descriptor_bytes(block.columns.len());
        // The descriptor carries a fixed-size key reference, not the key, so this bound is a
        // function of the field count only: a key longer than a whole metadata page is no
        // longer a build failure, and only a narrower configured page can reject a descriptor.
        require(
            size + 12 <= self.options.page_bytes,
            "sample descriptor exceeds leaf limit",
        )?;
        let budget = self.options.metadata_bytes as u64;
        let new_series = block.ordinal == 0;
        let pending = self.descriptor_bytes as u64 + self.keys.len() as u64;
        // Prefer a series boundary after three quarters of the budget; a long series
        // may continue into the next group when the hard budget or leaf fanout is reached.
        let projected = pending + size as u64 + if new_series { key_len } else { 0 };
        if !self.leaves.is_empty()
            && ((new_series && pending >= budget - budget / 4)
                || projected > budget
                || (self.leaf_bytes + size > self.options.page_bytes
                    && self.leaves.len() == self.options.root_capacity))
        {
            self.finish_group().await?;
            if self.groups.len() == metadata::MAX_GROUPS {
                self.finish_part().await?;
            }
        }
        if self.outputs.active.is_none() {
            let id = u32::try_from(self.manifest.files.len())
                .map_err(|_| invalid("too many sample parts"))?;
            self.outputs.open(self.manifest.part_path(id)).await?;
            self.output_buffer
                .write(&mut self.outputs, &metadata::header(self.manifest.version))
                .await?;
            self.position = metadata::HEADER_SIZE;
        }
        let append_start = self.stage_timers.then(Instant::now);
        if self.contiguous_payload {
            let end = self
                .position
                .checked_add(chunks.bytes.len() as u64)
                .ok_or_else(|| invalid("sample payload offset overflow"))?;
            for column in &mut block.columns {
                column.payload.offset += self.position;
            }
            self.output_buffer
                .write(&mut self.outputs, &chunks.bytes)
                .await?;
            self.position = end;
            self.scratch.as_mut().unwrap().encoded = chunks.bytes;
        } else {
            for (column, chunk) in block.columns.iter_mut().zip(chunks.columns) {
                column.payload.offset = self.position;
                self.position = column.payload.end()?;
                self.output_buffer.write(&mut self.outputs, &chunk).await?;
            }
        }
        if let Some(start) = append_start {
            self.timings.append_chunks += start.elapsed();
        }
        let key_start = self.stage_timers.then(Instant::now);
        if !new_series && let Some(previous) = self.leaves.last().and_then(|leaf| leaf.last()) {
            block.key = previous.key;
        } else {
            let key = self
                .series_key
                .as_ref()
                .ok_or_else(|| invalid("sample block has no series key"))?
                .bytes();
            block.key.offset = self.keys.len() as u64;
            self.keys.extend_from_slice(key);
            if checksummed {
                self.keys
                    .extend_from_slice(&codec::checksum(key).to_le_bytes());
            }
        }
        if let Some(start) = key_start {
            self.timings.append_key += start.elapsed();
        }
        if self.leaves.is_empty() || self.leaf_bytes + size > self.options.page_bytes {
            self.leaves.push(Vec::new());
            self.leaf_bytes = 12;
        }
        self.leaf_bytes += size;
        self.descriptor_bytes += size;
        self.group_rows = self
            .group_rows
            .checked_add(u64::from(block.rows))
            .ok_or_else(|| invalid("sample row count overflow"))?;
        self.group_blocks += 1;
        self.leaves
            .last_mut()
            .ok_or_else(|| invalid("missing sample leaf"))?
            .push(block);
        if self.position.saturating_add(self.keys.len() as u64) >= self.options.part_bytes {
            self.finish_part().await?;
        }
        Ok(())
    }
    async fn write_page(&mut self, page: Page) -> Result<PageReference> {
        let descriptor_start = self.stage_timers.then(Instant::now);
        let bounds = page.bounds()?;
        let after_bounds = self.stage_timers.then(Instant::now);
        if let (Some(start), Some(end)) = (descriptor_start, after_bounds) {
            self.timings.descriptor_bounds += end - start;
        }
        let compressor = self
            .descriptor_compressor
            .as_mut()
            .unwrap_or(&mut self.compressor);
        let allocated;
        let (payload, bytes) = if let Some(scratch) = self.descriptor_scratch.as_mut() {
            page.encode_into(&mut scratch.raw);
            if let Some(start) = after_bounds {
                self.timings.descriptor_serialize += start.elapsed();
                self.timings.descriptor_raw_bytes += scratch.raw.len();
            }
            metadata::pack_page_into(
                Some(compressor),
                &scratch.raw,
                &mut scratch.compressed,
                self.position,
                true,
            )?
        } else {
            let (payload, bytes) = pack(compressor, &page.encode(), self.position, 1, true)?;
            allocated = bytes;
            (payload, allocated.as_slice())
        };
        if let Some(start) = descriptor_start {
            self.timings.descriptors += start.elapsed();
            self.timings.descriptor_pages += 1;
            self.timings.descriptor_stored_bytes += bytes.len();
        }
        self.position = payload.end()?;
        self.output_buffer.write(&mut self.outputs, bytes).await?;
        Ok(PageReference { bounds, payload })
    }
    async fn finish_group(&mut self) -> Result<()> {
        if self.leaves.is_empty() {
            return Ok(());
        }
        let group_start = self.stage_timers.then(Instant::now);
        let payload_end = self.position;
        let raw_keys = std::mem::take(&mut self.keys);
        let stored_keys = match &mut self.key_compressor {
            Some(compressor) => {
                let started = Instant::now();
                let encoded = key_pages::encode(&raw_keys, compressor)?;
                self.timings.encode_keys += started.elapsed();
                encoded
            }
            None => raw_keys,
        };
        let key_end = payload_end
            .checked_add(stored_keys.len() as u64)
            .ok_or_else(|| invalid("sample key area overflow"))?;
        let output_start = self.stage_timers.then(Instant::now);
        self.output_buffer
            .write(&mut self.outputs, &stored_keys)
            .await?;
        if let Some(start) = output_start {
            self.timings.key_output += start.elapsed();
        }
        if let Some(start) = group_start {
            self.timings.key_area += start.elapsed();
        }
        self.position = key_end;
        let mut children = Vec::with_capacity(self.leaves.len());
        for mut leaf in std::mem::take(&mut self.leaves) {
            for block in &mut leaf {
                // All relative offsets lie within the key buffer whose end was checked above.
                block.key.offset += payload_end;
            }
            children.push(self.write_page(Page::Leaf(leaf)).await?);
        }
        let depth = if children.len() == 1 { 1 } else { 2 };
        let root = if depth == 1 {
            children.remove(0)
        } else {
            self.write_page(Page::Internal(children)).await?
        };
        let start = match self.groups.last() {
            Some(group) => group.root.payload.end()?,
            None => metadata::HEADER_SIZE,
        };
        self.groups.push(metadata::Group {
            start,
            rows: self.group_rows,
            blocks: self.group_blocks,
            root,
            depth,
            payload_end,
            key_end,
        });
        self.group_rows = 0;
        self.group_blocks = 0;
        self.descriptor_bytes = 0;
        self.leaf_bytes = 12;
        if let Some(start) = group_start {
            self.timings.finish_groups += start.elapsed();
        }
        Ok(())
    }
    async fn finish_part(&mut self) -> Result<()> {
        self.finish_group().await?;
        let groups = std::mem::take(&mut self.groups);
        if groups.is_empty() {
            return Ok(());
        }
        let part_start = self.stage_timers.then(Instant::now);
        let part_id = u32::try_from(self.manifest.files.len())
            .map_err(|_| invalid("too many sample parts"))?;
        let bytes = if let Some(tail_sizes) = &mut self.sample_tail_sizes {
            let mut descriptor = self.manifest.clone();
            descriptor.files = vec![Part::from_groups(part_id, 0, &groups)?];
            let descriptor = serde_json::to_vec(&descriptor).context(SerdeJsonSnafu)?;
            let bytes = metadata::encode_part_tail(&groups, &descriptor);
            tail_sizes.push(bytes.len() as u64);
            bytes
        } else {
            metadata::encode_directory(&groups)
        };
        if let Some(start) = part_start {
            self.timings.part_directory += start.elapsed();
        }
        let file_length = self
            .position
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| invalid("sample part length overflow"))?;
        let tail_start = self.stage_timers.then(Instant::now);
        if self.stage_timers {
            self.timings.part_tail_bytes += self.output_buffer.bytes.len() + bytes.len();
        }
        self.output_buffer.write(&mut self.outputs, &bytes).await?;
        self.output_buffer.flush(&mut self.outputs).await?;
        let close_start = self.stage_timers.then(Instant::now);
        if let (Some(start), Some(end)) = (tail_start, close_start) {
            self.timings.part_tail_write += end - start;
        }
        self.outputs.close().await?;
        if let Some(start) = close_start {
            self.timings.part_close_wait += start.elapsed();
        }
        let part = Part::from_groups(part_id, file_length, &groups)?;
        self.manifest_bytes += serde_json::to_vec(&part).context(SerdeJsonSnafu)?.len()
            + usize::from(!self.manifest.files.is_empty());
        require(
            self.manifest_bytes <= MANIFEST_LIMIT,
            "samples manifest exceeds size limit",
        )?;
        self.manifest.files.push(part);
        self.position = 0;
        if let Some(start) = part_start {
            self.timings.part_close += start.elapsed();
        }
        Ok(())
    }
    async fn complete(&mut self) -> Result<ArtifactMetadata> {
        require(!self.failed, "sample writer failed previously")?;
        self.flush_block().await?;
        self.finish_part().await?;
        if let Some(tail_sizes) = self.sample_tail_sizes.take() {
            let mut file_size = 0u64;
            let mut objects = Vec::with_capacity(self.manifest.files.len());
            for part in &self.manifest.files {
                file_size = file_size
                    .checked_add(part.file_size)
                    .ok_or_else(|| invalid("sample artifact size overflow"))?;
                objects.push(ArtifactObject {
                    path: self.manifest.part_path(part.part_id),
                    file_size: part.file_size,
                });
            }
            self.outputs.commit().await;
            return Ok(ArtifactMetadata {
                format: ArtifactFormat::ColumnarSamples,
                generation: self.manifest.generation,
                objects,
                file_size,
                sample_tail_sizes: Some(tail_sizes),
            });
        }
        let manifest_start = self.stage_timers.then(Instant::now);
        let bytes = serde_json::to_vec(&self.manifest).context(SerdeJsonSnafu)?;
        require(
            bytes.len() <= MANIFEST_LIMIT,
            "samples manifest exceeds limit",
        )?;
        let mut file_size = bytes.len() as u64;
        let mut objects = vec![ArtifactObject {
            path: self.manifest.path(),
            file_size,
        }];
        for part in &self.manifest.files {
            objects.push(ArtifactObject {
                path: self.manifest.part_path(part.part_id),
                file_size: part.file_size,
            });
            file_size = file_size
                .checked_add(part.file_size)
                .ok_or_else(|| invalid("sample artifact size overflow"))?;
        }
        self.outputs.open(self.manifest.path()).await?;
        self.outputs.write(bytes).await?;
        self.outputs.close().await?;
        self.outputs.commit().await;
        if let Some(start) = manifest_start {
            self.timings.manifest_publish += start.elapsed();
        }
        Ok(ArtifactMetadata {
            format: ArtifactFormat::ColumnarSamples,
            sample_tail_sizes: None,
            generation: self.manifest.generation,
            objects,
            file_size,
        })
    }
}

impl SamplesWriter {
    pub(crate) async fn finish_with_timings(
        mut self: Box<Self>,
    ) -> Result<(ArtifactMetadata, SamplesWriteTimings)> {
        let result = self.complete().await;
        if result.is_err()
            && let Err(error) = self.outputs.cleanup().await
        {
            common_telemetry::warn!(error; "Cleaning failed samples build");
        }
        result.map(|artifact| (artifact, self.timings))
    }
}

#[cfg(test)]
impl SamplesWriter {
    /// The current part's accounting, for the rollover tests: `(position, counted key bytes,
    /// blocks in the current group, finished parts)`.
    ///
    /// A key copy that is not counted defers the part boundary silently, and the parts it makes
    /// are still readable, so only the accounting itself shows the difference.
    pub(super) fn part_accounting(&self) -> (u64, u64, u64, usize) {
        (
            self.position,
            self.keys.len() as u64,
            self.group_blocks,
            self.manifest.files.len(),
        )
    }
}
#[async_trait]
impl FormatWriter for SamplesWriter {
    async fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        require(!self.failed, "sample writer failed previously")?;
        self.failed = true;
        let start = self
            .stage_timers
            .then(|| (Instant::now(), self.timings.flush_blocks));
        let result = if self.ipc_pages.is_some() {
            self.write_ipc_batch(batch).await
        } else {
            self.write_batch(batch).await
        };
        if let Some((start, blocks)) = start {
            self.timings.row_ingestion += start.elapsed() - (self.timings.flush_blocks - blocks);
        }
        if result.is_ok() {
            self.failed = false;
        }
        result
    }
    async fn finish(self: Box<Self>) -> Result<ArtifactMetadata> {
        self.finish_with_timings()
            .await
            .map(|(artifact, _)| artifact)
    }
    async fn abort(mut self: Box<Self>) -> Result<()> {
        self.outputs.cleanup().await
    }
}
#[derive(Default)]
struct EncodedChunks {
    columns: Vec<Vec<u8>>,
    bytes: Vec<u8>,
}

fn append_float_block(
    values: &[Option<u64>],
    out: &mut Vec<u8>,
    nulls: usize,
    linear_values: bool,
    shuffle_values: bool,
) -> u16 {
    if nulls == 0 {
        if linear_values && codec::try_append_linear_float(values, out) {
            return super::LINEAR_FLOAT64_ENCODING;
        }
        if shuffle_values && values.len() >= 32 {
            codec::append_shuffled_float(values, out);
            return super::SHUFFLED_FLOAT64_ENCODING;
        }
    }
    codec::append_float(values, out);
    FLOAT64_ENCODING
}

fn encode_block(
    rows: &[Row],
    fields: &[PendingField],
    key: &ExactSeriesKey,
    manifest: &Manifest,
    ordinal: u64,
    compressor: &mut zstd::bulk::Compressor<'_>,
    scratch: Option<&mut BlockScratch>,
    contiguous: bool,
    lz4_values: bool,
    linear_values: bool,
    shuffle_values: bool,
    packed_sequences: bool,
    skip_block_id_scan: bool,
    stage_timers: bool,
) -> Result<(Block, EncodedChunks, Duration)> {
    let started = stage_timers.then(Instant::now);
    let mut preparation = Duration::ZERO;
    let first = rows.first().ok_or_else(|| invalid("empty sample block"))?;
    let last = rows.last().ok_or_else(|| invalid("empty sample block"))?;
    require(
        skip_block_id_scan || rows.iter().all(|row| row.id == key.id()),
        "sample block mixes series",
    )?;
    let mut block = Block {
        id: key.id(),
        key: KeyRef {
            offset: 0,
            length: u32::try_from(key.bytes().len())
                .map_err(|_| invalid("sample series key exceeds 4 GiB"))?,
        },
        min: first.time,
        max: last.time,
        ordinal,
        rows: rows.len() as u32,
        columns: Vec::new(),
    };
    let mut chunks = EncodedChunks::default();
    let mut push = |role,
                    id,
                    encoding,
                    bytes: &mut Vec<u8>,
                    nulls,
                    start,
                    compressed: &mut Vec<u8>|
     -> Result<()> {
        let payload = if lz4_values && role == 4 && encoding == FLOAT64_ENCODING {
            let payload =
                metadata::pack_lz4_value(&bytes[start..], compressed, start as u64, encoding)?;
            if contiguous {
                if payload.compression != 0 {
                    bytes.truncate(start);
                    bytes.extend_from_slice(compressed);
                }
            } else {
                chunks.columns.push(if payload.compression == 0 {
                    std::mem::take(bytes)
                } else {
                    bytes.clear();
                    compressed.clone()
                });
            }
            payload
        } else if contiguous {
            metadata::pack_chunk_tail(compressor, bytes, compressed, start, encoding)?
        } else {
            let (payload, stored) = pack(compressor, bytes, 0, encoding, false)?;
            chunks.columns.push(stored);
            bytes.clear();
            payload
        };
        block.columns.push(Column {
            role,
            id,
            payload,
            nulls,
        });
        Ok(())
    };
    let mut unused_compression_buffer = Vec::new();
    let mut scratch = scratch;
    if let Some(scratch) = scratch.as_deref_mut() {
        scratch.timestamps.clear();
        scratch.sequences.clear();
        scratch.operations.clear();
        for row in rows {
            scratch.timestamps.push(row.time);
            scratch.sequences.push(row.sequence);
            scratch.operations.push(row.operation);
        }
        preparation = started.map_or(Duration::ZERO, |start| start.elapsed());
        let out = &mut scratch.encoded;
        out.clear();
        let start = out.len();
        let encoding = codec::append_time(&scratch.timestamps, out);
        push(
            1,
            manifest.timestamp.column_id,
            encoding,
            out,
            0,
            start,
            &mut scratch.compressed,
        )?;
        let start = out.len();
        let encoding = codec::append_sequence_for_disk(&scratch.sequences, out, packed_sequences);
        push(2, 0, encoding, out, 0, start, &mut scratch.compressed)?;
        let start = out.len();
        let encoding = codec::append_operations(&scratch.operations, out);
        push(3, 0, encoding, out, 0, start, &mut scratch.compressed)?;
    } else {
        let (encoding, mut bytes) =
            codec::encode_time(&rows.iter().map(|r| r.time).collect::<Vec<_>>());
        push(
            1,
            manifest.timestamp.column_id,
            encoding,
            &mut bytes,
            0,
            0,
            &mut unused_compression_buffer,
        )?;
        let mut bytes = Vec::new();
        let encoding = codec::append_sequence_for_disk(
            &rows.iter().map(|row| row.sequence).collect::<Vec<_>>(),
            &mut bytes,
            packed_sequences,
        );
        push(
            2,
            0,
            encoding,
            &mut bytes,
            0,
            0,
            &mut unused_compression_buffer,
        )?;
        let (encoding, mut bytes) =
            codec::encode_operations(&rows.iter().map(|r| r.operation).collect::<Vec<_>>());
        push(
            3,
            0,
            encoding,
            &mut bytes,
            0,
            0,
            &mut unused_compression_buffer,
        )?;
    }
    for (field, pending) in manifest.fields.iter().zip(fields) {
        match pending {
            PendingField::Float(values) => {
                require(
                    values.len() == rows.len(),
                    "sample field row count mismatch",
                )?;
                let nulls = values.iter().filter(|v| v.is_none()).count();
                if nulls != rows.len() {
                    if let Some(scratch) = scratch.as_deref_mut() {
                        let start = scratch.encoded.len();
                        let encoding = append_float_block(
                            values,
                            &mut scratch.encoded,
                            nulls,
                            linear_values,
                            shuffle_values,
                        );
                        push(
                            4,
                            field.column_id,
                            encoding,
                            &mut scratch.encoded,
                            nulls as u32,
                            start,
                            &mut scratch.compressed,
                        )?;
                    } else {
                        let mut encoded = Vec::new();
                        let encoding = append_float_block(
                            values,
                            &mut encoded,
                            nulls,
                            linear_values,
                            shuffle_values,
                        );
                        push(
                            4,
                            field.column_id,
                            encoding,
                            &mut encoded,
                            nulls as u32,
                            0,
                            &mut unused_compression_buffer,
                        )?;
                    }
                }
            }
            PendingField::Histogram { runs, .. } => {
                let slices = runs
                    .iter()
                    .map(|(array, start, len)| array.slice(*start, *len))
                    .collect::<Vec<_>>();
                let array = concat(&slices.iter().map(|a| a.as_ref()).collect::<Vec<_>>())
                    .context(ComputeArrowSnafu)?;
                let array = array
                    .as_struct_opt()
                    .ok_or_else(|| invalid("invalid native histogram sample array"))?;
                require(array.len() == rows.len(), "sample field row count mismatch")?;
                // An all-null field has no chunk, as for Float64 fields.
                if array.null_count() != rows.len() {
                    let mut encoded = histogram::encode(array)?;
                    if let Some(scratch) = scratch.as_deref_mut().filter(|_| contiguous) {
                        let start = scratch.encoded.len();
                        scratch.encoded.extend_from_slice(&encoded);
                        push(
                            4,
                            field.column_id,
                            histogram::ENCODING,
                            &mut scratch.encoded,
                            array.null_count() as u32,
                            start,
                            &mut scratch.compressed,
                        )?;
                    } else {
                        push(
                            4,
                            field.column_id,
                            histogram::ENCODING,
                            &mut encoded,
                            array.null_count() as u32,
                            0,
                            &mut unused_compression_buffer,
                        )?;
                    }
                }
            }
        }
    }
    if let Some(scratch) = scratch.filter(|_| contiguous) {
        chunks.bytes = std::mem::take(&mut scratch.encoded);
    }
    Ok((block, chunks, preparation))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn outputs() -> Outputs {
        Outputs {
            store: ObjectStore::new(object_store::services::Memory::default()).unwrap(),
            active: None,
            paths: Vec::new(),
            committed: false,
            upload: None,
        }
    }

    #[tokio::test]
    async fn buffered_output_boundaries_and_parts() {
        let capacity = DEFAULT_WRITE_BUFFER_SIZE.as_bytes() as usize;
        let mut outputs = outputs();
        let mut buffer = SampleBuffer::default();
        for size in [0, capacity - 1, capacity, capacity + 1, capacity * 2 + 13] {
            let path = format!("part-{size}");
            outputs.open(path.clone()).await.unwrap();
            let bytes: Vec<_> = (0..size).map(|i| (i % 251) as u8).collect();
            // Exercise both tiny fragments and an input larger than the staging buffer.
            let split = size.min(1000);
            for chunk in bytes[..split].chunks(7) {
                buffer.write(&mut outputs, chunk).await.unwrap();
            }
            buffer.write(&mut outputs, &bytes[split..]).await.unwrap();
            assert_eq!(buffer.bytes.len(), size % capacity);
            buffer.flush(&mut outputs).await.unwrap();
            outputs.close().await.unwrap();
            assert!(buffer.bytes.is_empty());
            assert_eq!(outputs.store.read(&path).await.unwrap().to_vec(), bytes);
        }
        outputs.cleanup().await.unwrap();
    }

    #[tokio::test]
    async fn abort_discards_pending_bytes() {
        let mut outputs = outputs();
        let mut buffer = SampleBuffer::default();
        outputs.open("part".into()).await.unwrap();
        buffer.write(&mut outputs, b"pending").await.unwrap();
        outputs.cleanup().await.unwrap();
        drop(buffer);
        assert!(!outputs.store.exists("part").await.unwrap());
    }

    /// Synthetic small-write benchmark; run explicitly with --ignored --nocapture.
    #[tokio::test]
    #[ignore]
    async fn benchmark_small_sample_writes() {
        common_telemetry::init_default_ut_logging();
        let capacity = DEFAULT_WRITE_BUFFER_SIZE.as_bytes() as usize;
        let fragment = vec![42; 100];
        let count = capacity / fragment.len() + 1;
        for buffered in [false, true] {
            let mut outputs = outputs();
            outputs.open("bench".into()).await.unwrap();
            let mut buffer = SampleBuffer::default();
            let started = std::time::Instant::now();
            for _ in 0..count {
                if buffered {
                    buffer.write(&mut outputs, &fragment).await.unwrap();
                } else {
                    outputs.write(fragment.clone()).await.unwrap();
                }
            }
            buffer.flush(&mut outputs).await.unwrap();
            outputs.close().await.unwrap();
            common_telemetry::info!(
                "buffered={buffered}, elapsed={:?}, submitted_fragments={}",
                started.elapsed(),
                if buffered { 2 } else { count }
            );
            assert_eq!(
                outputs.store.read("bench").await.unwrap().len(),
                count * fragment.len()
            );
            outputs.cleanup().await.unwrap();
        }
    }
}
