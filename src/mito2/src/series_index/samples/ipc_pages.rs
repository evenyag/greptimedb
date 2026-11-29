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

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use datatypes::arrow::array::{
    Array, BinaryArray, DictionaryArray, RecordBatch, RecordBatchOptions, UInt32Array, UInt64Array,
};
use datatypes::arrow::buffer::Buffer;
use datatypes::arrow::datatypes::{Schema, SchemaRef, UInt32Type};
use datatypes::arrow::ipc::{
    self,
    reader::read_record_batch,
    writer::{DictionaryTracker, EncodedData, IpcDataGenerator, IpcWriteContext, IpcWriteOptions},
};
use mito_codec::row_converter::{SparseOffsetsCache, sparse::read_prevalidated_series_ids};
use snafu::ResultExt;

use super::metadata::{self, Bounds, Group, PageReference};
use super::{Manifest, MetricSeriesId, codec, invalid, require};
use crate::cache::columnar::ObjectReader;
use crate::error::{OpenDalSnafu, Result};
use crate::metrics::ColumnarReadMetrics;
use crate::series_index::format::{SamplesBatch, SamplesReadRequest};
use crate::series_index::identity::ExactSeriesKey;

const PAGE_ROWS: usize = 1024;
const KEY_BYTES: usize = 64 * 1024;
const KEY_COUNT: usize = 128;
const MAX_KEY_BYTES: usize = 16 * 1024 * 1024;
const MAX_SAMPLE_BYTES: usize = 64 * 1024 * 1024;

fn failure(error: impl std::fmt::Display) -> crate::error::Error {
    invalid(format!("sample IPC: {error}"))
}

fn series_id(key: &[u8]) -> Result<MetricSeriesId> {
    let (table_id, tsid) = read_prevalidated_series_ids(key)
        .ok_or_else(|| invalid("invalid IPC sample series prefix"))?;
    Ok(MetricSeriesId { table_id, tsid })
}

pub(super) fn input_columns(
    batch: &RecordBatch,
    manifest: &Manifest,
) -> Result<(RecordBatch, usize)> {
    let key = batch
        .schema()
        .index_of(super::PRIMARY_KEY)
        .map_err(failure)?;
    let schema = manifest.schema();
    let fields = schema
        .fields()
        .iter()
        .skip(2)
        .take(3 + manifest.fields.len())
        .cloned()
        .collect::<Vec<_>>();
    let arrays = fields
        .iter()
        .map(|field| {
            batch
                .column_by_name(field.name())
                .cloned()
                .ok_or_else(|| invalid("missing IPC sample column"))
        })
        .collect::<Result<Vec<_>>>()?;
    let samples = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).map_err(failure)?;
    Ok((samples, key))
}

struct Run {
    id: MetricSeriesId,
    end: u16,
}

struct Chunk {
    first: u16,
    offset: u64,
    stored: u32,
    decoded: u32,
}

pub(super) struct Encoder {
    options: IpcWriteOptions,
    ipc: IpcWriteContext,
    dictionaries: DictionaryTracker,
    key_compressor: zstd::bulk::Compressor<'static>,
    directory_compressor: zstd::bulk::Compressor<'static>,
    raw: Vec<u8>,
    stored: Vec<u8>,
    key_area: Vec<u8>,
    previous_key: Vec<u8>,
}

pub(super) struct EncodedPage {
    pub(super) sample: EncodedData,
    pub(super) key_area: Vec<u8>,
    pub(super) directory: Vec<u8>,
    pub(super) group: Group,
}

impl Encoder {
    pub(super) fn new(compress_samples: bool) -> Result<Self> {
        let options = if compress_samples {
            IpcWriteOptions::default()
                .try_with_compression(Some(ipc::CompressionType::ZSTD))
                .and_then(|opts| opts.try_with_compression_level(Some(1)))
                .map_err(failure)?
        } else {
            IpcWriteOptions::default()
        };
        Ok(Self {
            options,
            ipc: IpcWriteContext::default(),
            dictionaries: DictionaryTracker::new(false),
            key_compressor: zstd::bulk::Compressor::new(1).map_err(failure)?,
            directory_compressor: zstd::bulk::Compressor::new(1).map_err(failure)?,
            raw: Vec::new(),
            stored: Vec::new(),
            key_area: Vec::new(),
            previous_key: Vec::new(),
        })
    }

    pub(super) fn page_rows(batch: &RecordBatch) -> usize {
        // Also bound pages for wide schemas and large variable-width arrays.
        let average = batch
            .get_array_memory_size()
            .div_ceil(batch.num_rows().max(1));
        PAGE_ROWS.min((MAX_SAMPLE_BYTES / 4 / average.max(1)).max(1))
    }

    pub(super) fn encode(
        &mut self,
        samples: &RecordBatch,
        keys: &dyn Array,
        first: usize,
        start: u64,
    ) -> Result<EncodedPage> {
        let dictionary = keys.as_any().downcast_ref::<DictionaryArray<UInt32Type>>();
        let binary = if let Some(dictionary) = dictionary {
            dictionary.values().as_any().downcast_ref::<BinaryArray>()
        } else {
            keys.as_any().downcast_ref::<BinaryArray>()
        }
        .ok_or_else(|| invalid("unsupported IPC key array"))?;
        let mut keys_in_page = Vec::<(&[u8], u16)>::new();
        let mut prior_index = None;
        for row in first..first + samples.num_rows() {
            require(keys.is_valid(row), "null IPC sample key")?;
            let index = dictionary.map_or(row, |dict| dict.keys().value(row) as usize);
            let end = (row - first + 1) as u16;
            if dictionary.is_some() && prior_index == Some(index) {
                keys_in_page.last_mut().unwrap().1 = end;
                continue;
            }
            require(
                index < binary.len() && binary.is_valid(index),
                "invalid IPC key dictionary entry",
            )?;
            let key = binary.value(index);
            match keys_in_page.last_mut() {
                Some((last, count)) if *last == key => *count = end,
                Some((last, _)) => {
                    require(*last < key, "unsorted IPC page keys")?;
                    keys_in_page.push((key, end));
                }
                None => keys_in_page.push((key, end)),
            }
            prior_index = Some(index);
        }
        require(
            self.previous_key.as_slice() <= keys_in_page[0].0,
            "unsorted IPC page boundary",
        )?;
        self.previous_key.clear();
        self.previous_key
            .extend_from_slice(keys_in_page.last().unwrap().0);
        let (dictionaries, data) = IpcDataGenerator::default()
            .encode(
                samples,
                &mut self.dictionaries,
                &self.options,
                &mut self.ipc,
            )
            .map_err(failure)?;
        require(dictionaries.is_empty(), "unexpected sample IPC dictionary")?;
        let metadata_len = data.ipc_message.len();
        let body_offset = 8 + metadata_len.next_multiple_of(8);
        let size = body_offset + data.arrow_data.len();
        require(
            size <= MAX_SAMPLE_BYTES,
            "IPC sample page exceeds byte limit",
        )?;
        let payload_end = start + size as u64;
        self.key_area.clear();
        let mut chunks = Vec::new();
        let mut runs = Vec::with_capacity(keys_in_page.len());
        let mut offset = 0;
        while offset < keys_in_page.len() {
            self.raw.clear();
            let first = offset;
            while let Some(&(key, end)) = keys_in_page.get(offset) {
                require(key.len() <= MAX_KEY_BYTES, "IPC key exceeds byte limit")?;
                if first != offset
                    && (offset - first == KEY_COUNT || self.raw.len() + key.len() + 4 > KEY_BYTES)
                {
                    break;
                }
                self.raw.extend((key.len() as u32).to_le_bytes());
                self.raw.extend_from_slice(key);
                runs.push(Run {
                    id: series_id(key)?,
                    end,
                });
                offset += 1;
            }
            self.stored.clear();
            self.stored
                .reserve(zstd::zstd_safe::compress_bound(self.raw.len()));
            self.key_compressor
                .compress_to_buffer(&self.raw, &mut self.stored)
                .map_err(failure)?;
            chunks.push(Chunk {
                first: first as u16,
                offset: self.key_area.len() as u64,
                stored: self.stored.len() as u32,
                decoded: self.raw.len() as u32,
            });
            require(
                self.key_area.len() + self.stored.len() <= MAX_SAMPLE_BYTES,
                "IPC page key area exceeds byte limit",
            )?;
            self.key_area.extend_from_slice(&self.stored);
        }
        let key_end = payload_end + self.key_area.len() as u64;
        self.raw.clear();
        self.raw.extend((runs.len() as u16).to_le_bytes());
        self.raw.extend((chunks.len() as u16).to_le_bytes());
        for run in &runs {
            self.raw.extend(run.id.table_id.to_le_bytes());
            self.raw.extend(run.id.tsid.to_le_bytes());
            self.raw.extend(run.end.to_le_bytes());
        }
        for c in &chunks {
            self.raw.extend(c.first.to_le_bytes());
            self.raw.extend(c.offset.to_le_bytes());
            self.raw.extend(c.stored.to_le_bytes());
            self.raw.extend(c.decoded.to_le_bytes());
        }
        let (payload, bytes) = metadata::pack_page_into(
            &mut self.directory_compressor,
            &self.raw,
            &mut self.stored,
            key_end,
        )?;
        let (time, _) = datatypes::timestamp::timestamp_array_to_primitive(samples.column(0))
            .ok_or_else(|| invalid("IPC page lacks timestamp"))?;
        let min = time
            .values()
            .iter()
            .copied()
            .min()
            .ok_or_else(|| invalid("empty IPC page"))?;
        let max = time.values().iter().copied().max().unwrap();
        let bounds = Bounds {
            first: runs[0].id,
            last: runs.last().unwrap().id,
            min,
            max,
        };
        Ok(EncodedPage {
            sample: data,
            key_area: std::mem::take(&mut self.key_area),
            directory: bytes.to_vec(),
            group: Group {
                start,
                rows: samples.num_rows() as u64,
                blocks: runs.len() as u64,
                root: PageReference { bounds, payload },
                depth: 1,
                payload_end,
                key_end,
            },
        })
    }
    pub(super) fn recycle_key_area(&mut self, bytes: Vec<u8>) {
        self.key_area = bytes;
    }
}

fn number<const N: usize>(bytes: &[u8], at: usize) -> Result<[u8; N]> {
    bytes
        .get(at..at + N)
        .ok_or_else(|| invalid("truncated IPC page directory"))?
        .try_into()
        .map_err(failure)
}

#[derive(Default)]
pub(super) struct Decoder {
    raw: Vec<u8>,
    validation_probe: Option<SparseOffsetsCache>,
    zstd: Option<zstd::bulk::Decompressor<'static>>,
    directory: codec::PayloadDecoder,
}

impl Decoder {
    pub(super) fn new() -> Self {
        Self {
            validation_probe: (cfg!(feature = "test")
                && std::env::var_os("MITO_BENCH_VALIDATE_IPC_KEYS").is_some())
            .then(SparseOffsetsCache::new),
            ..Default::default()
        }
    }

    pub(super) async fn read_group(
        &mut self,
        reader: &ObjectReader,
        group: &Group,
        request: &SamplesReadRequest,
        ids: Option<&BTreeSet<MetricSeriesId>>,
        projection: &[usize],
        schema: SchemaRef,
        disk_schema: SchemaRef,
        metrics: &mut ColumnarReadMetrics,
    ) -> Result<Vec<SamplesBatch>> {
        let directory_started = Instant::now();
        let reference = &group.root.payload;
        let stored = reader
            .read(reference.offset..reference.end()?)
            .await
            .context(OpenDalSnafu)?;
        let index = reference.unpack_with_decoder(&stored, &mut self.directory)?;
        let run_count = u16::from_le_bytes(number(index, 0)?) as usize;
        let chunk_count = u16::from_le_bytes(number(index, 2)?) as usize;
        require(
            run_count > 0
                && run_count as u64 == group.blocks
                && chunk_count > 0
                && index.len() == 4 + run_count * 14 + chunk_count * 18,
            "invalid IPC directory length",
        )?;
        let run = |i| -> Result<Run> {
            let at = 4 + i * 14;
            Ok(Run {
                id: MetricSeriesId {
                    table_id: u32::from_le_bytes(number(index, at)?),
                    tsid: u64::from_le_bytes(number(index, at + 4)?),
                },
                end: u16::from_le_bytes(number(index, at + 12)?),
            })
        };
        let mut selected = Vec::new();
        let mut previous = 0;
        for i in 0..run_count {
            let current = run(i)?;
            require(
                current.end > previous && u64::from(current.end) <= group.rows,
                "invalid IPC row span",
            )?;
            if ids.is_none_or(|ids| ids.contains(&current.id))
                && request.table_id.is_none_or(|id| id == current.id.table_id)
            {
                selected.push((i, previous, current));
                previous = selected.last().unwrap().2.end;
            } else {
                previous = current.end;
            }
        }
        require(
            u64::from(previous) == group.rows,
            "invalid IPC group row count",
        )?;
        metrics.add_elapsed("columnar_metadata_wall", directory_started.elapsed());
        if selected.is_empty() {
            return Ok(Vec::new());
        }
        let len = group.payload_end - group.start;
        require(
            len <= MAX_SAMPLE_BYTES as u64,
            "IPC sample page exceeds byte limit",
        )?;
        let sample_started = Instant::now();
        let payload = reader
            .read(group.start..group.payload_end)
            .await
            .context(OpenDalSnafu)?;
        *metrics.bytes.entry("fetched").or_default() += payload.len() as u64;
        *metrics.counts.entry("payload_reads").or_default() += 1;
        metrics.add_elapsed("columnar_payload_fetch_wall", sample_started.elapsed());
        let decode_started = Instant::now();
        let batch = decode_batch(payload, disk_schema)?;
        metrics.add_elapsed("columnar_decode", decode_started.elapsed());
        require(
            batch.num_rows() as u64 == group.rows,
            "IPC batch row mismatch",
        )?;
        let (time, _) = datatypes::timestamp::timestamp_array_to_primitive(batch.column(0))
            .ok_or_else(|| invalid("IPC batch lacks timestamp"))?;
        let mut output = Vec::new();
        let mut position = 0;
        for chunk_idx in 0..chunk_count {
            let at = 4 + run_count * 14 + chunk_idx * 18;
            let first = u16::from_le_bytes(number(index, at)?) as usize;
            let stored = u32::from_le_bytes(number(index, at + 10)?) as usize;
            let decoded = u32::from_le_bytes(number(index, at + 14)?) as usize;
            let offset = u64::from_le_bytes(number(index, at + 2)?);
            let end = if chunk_idx + 1 == chunk_count {
                run_count
            } else {
                u16::from_le_bytes(number(index, at + 18)?) as usize
            };
            require(
                first < end
                    && end <= run_count
                    && decoded <= MAX_KEY_BYTES + 4
                    && stored <= zstd::zstd_safe::compress_bound(decoded),
                "invalid IPC key chunk",
            )?;
            let next = position + selected[position..].partition_point(|(i, _, _)| *i < end);
            if next == position {
                continue;
            }
            require(selected[position].0 >= first, "invalid IPC key chunk order")?;
            let offset = group
                .payload_end
                .checked_add(offset)
                .ok_or_else(|| invalid("IPC key offset overflow"))?;
            let limit = offset
                .checked_add(stored as u64)
                .ok_or_else(|| invalid("IPC key range overflow"))?;
            require(limit <= group.key_end, "IPC key chunk outside key area")?;
            let key_started = Instant::now();
            let stored = reader.read(offset..limit).await.context(OpenDalSnafu)?;
            *metrics.bytes.entry("fetched").or_default() += stored.len() as u64;
            *metrics.counts.entry("payload_reads").or_default() += 1;
            metrics.add_elapsed("columnar_payload_fetch_wall", key_started.elapsed());
            let key_decode_started = Instant::now();
            if self.zstd.is_none() {
                self.zstd = Some(zstd::bulk::Decompressor::new().map_err(failure)?);
            }
            self.raw.clear();
            self.raw.reserve(decoded);
            self.zstd
                .as_mut()
                .unwrap()
                .decompress_to_buffer(&stored, &mut self.raw)
                .map_err(failure)?;
            metrics.add_elapsed("columnar_key_page_decode", key_decode_started.elapsed());
            require(
                self.raw.len() == decoded,
                "IPC key chunk decoded length mismatch",
            )?;
            let output_started = Instant::now();
            let mut cursor = 0;
            let mut slot = first;
            for (i, start, run) in &selected[position..next] {
                while slot < *i {
                    cursor += 4 + u32::from_le_bytes(number(&self.raw, cursor)?) as usize;
                    slot += 1;
                }
                let len = u32::from_le_bytes(number(&self.raw, cursor)?) as usize;
                let key = self
                    .raw
                    .get(cursor + 4..cursor + 4 + len)
                    .ok_or_else(|| invalid("truncated IPC key"))?;
                if request
                    .keys
                    .as_ref()
                    .is_some_and(|keys| !keys.contains(key))
                {
                    continue;
                }
                // The writer derives the directory ID from this exact key. The normal read
                // path trusts that mapping and uses the full bytes for collision-safe lookup.
                let key = if let Some(offsets) = self.validation_probe.as_mut() {
                    let key = ExactSeriesKey::from_sparse_key(key, offsets)?;
                    require(key.id() == run.id, "IPC key identifier mismatch")?;
                    key
                } else {
                    ExactSeriesKey::from_ipc_directory(run.id, key)
                };
                let values = &time.values()[usize::from(*start)..usize::from(run.end)];
                let low = request
                    .start
                    .map_or(0, |start| values.partition_point(|&v| v < start));
                let high = request
                    .end
                    .map_or(values.len(), |end| values.partition_point(|&v| v < end));
                if low >= high {
                    continue;
                }
                let count = high - low;
                let offset = usize::from(*start) + low;
                let arrays = projection
                    .iter()
                    .map(|&index| match index {
                        0 => Arc::new(UInt32Array::from(vec![run.id.table_id; count])) as _,
                        1 => Arc::new(UInt64Array::from(vec![run.id.tsid; count])) as _,
                        index => batch.column(index - 2).slice(offset, count),
                    })
                    .collect();
                let output_batch = RecordBatch::try_new_with_options(
                    schema.clone(),
                    arrays,
                    &RecordBatchOptions::new().with_row_count(Some(count)),
                )
                .map_err(failure)?;
                output.push(SamplesBatch {
                    batch: output_batch,
                    key,
                });
            }
            metrics.add_elapsed("columnar_ipc_key_and_batch", output_started.elapsed());
            position = next;
        }
        require(position == selected.len(), "missing IPC key chunk")?;
        Ok(output)
    }
}

pub(super) fn decode_batch(bytes: Bytes, schema: SchemaRef) -> Result<RecordBatch> {
    let length = u64::from_le_bytes(number(&bytes, 0)?) as usize;
    require(
        length <= bytes.len().saturating_sub(8),
        "invalid IPC metadata length",
    )?;
    let offset = 8 + length.next_multiple_of(8);
    require(offset <= bytes.len(), "invalid IPC body offset")?;
    let data = Buffer::from(bytes);
    let message = ipc::root_as_message(&data[8..8 + length]).map_err(failure)?;
    let batch = message
        .header_as_record_batch()
        .ok_or_else(|| invalid("invalid IPC sample message"))?;
    read_record_batch(
        &data.slice(offset),
        batch,
        schema,
        &HashMap::new(),
        None,
        &message.version(),
    )
    .map_err(failure)
}

pub(super) fn disk_schema(manifest: &Manifest) -> SchemaRef {
    Arc::new(Schema::new(
        manifest
            .schema()
            .fields()
            .iter()
            .skip(2)
            .take(3 + manifest.fields.len())
            .cloned()
            .collect::<Vec<_>>(),
    ))
}
