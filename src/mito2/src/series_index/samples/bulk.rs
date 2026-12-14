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

//! Immutable samples objects resident in the bulk memtable.

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use datatypes::arrow::array::{Array, UInt8Array, UInt64Array};
use datatypes::arrow::buffer::Buffer;
use datatypes::arrow::datatypes::SchemaRef;
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::timestamp::timestamp_array_to_primitive;
use object_store::ObjectStore;
use snafu::ResultExt;
use store_api::storage::{FileId, RegionId};

use crate::access_layer::OperationType;
use crate::cache::file_cache::{FileType, IndexKey};
use crate::cache::write_cache::{UploadOptions, WriteCache};
use crate::error::{OpenDalSnafu, Result};
use crate::series_index::columnar::writer::PreparedSeries;
use crate::series_index::samples::metadata::{Block, Column, KeyRef};
use crate::series_index::samples::{
    MemoryArtifact, MemorySamplePart, ValueColumn, invalid, ipc_pages, require,
};
use crate::sst::location::narthex_part_path;
use crate::sst::{DEFAULT_WRITE_BUFFER_SIZE, DEFAULT_WRITE_CONCURRENCY};

/// Index into the already encoded IPC payload. Keep only the key runs and
/// byte ranges needed for synchronous memtable reads and series publication.
#[derive(Debug, Default)]
pub(super) struct MemoryIpc {
    pub(super) pages: Vec<MemoryPage>,
    pub(super) runs: Vec<(Bytes, u16)>,
    key_bytes: usize,
    series: u64,
    last: Option<(i64, u64)>,
}

#[derive(Debug)]
pub(super) struct MemoryPage {
    pub(super) part: usize,
    pub(super) payload: Range<usize>,
    pub(super) runs: Range<usize>,
    pub(super) schema: SchemaRef,
}

pub(super) struct KeyBuffer(pub(super) Buffer);

impl AsRef<[u8]> for KeyBuffer {
    fn as_ref(&self) -> &[u8] {
        self.0.as_slice()
    }
}

impl MemoryIpc {
    /// Keep the input buffer when it is reasonably dense. Sliced batches,
    /// repeated binary keys and dictionaries with unused entries may otherwise
    /// pin a much larger allocation than the runs actually need.
    pub(super) fn finish_batch(&mut self, first: usize, capacity: usize) {
        let runs = &mut self.runs[first..];
        let used = runs.iter().map(|(key, _)| key.len()).sum::<usize>();
        if capacity >= used && capacity <= used.saturating_mul(2) {
            self.key_bytes += capacity;
            return;
        }
        let mut compact = Vec::with_capacity(used);
        for (key, _) in runs.iter() {
            compact.extend_from_slice(key);
        }
        let mut compact = Bytes::from(compact);
        for (key, _) in runs {
            *key = compact.split_to(key.len());
        }
        self.key_bytes += used;
    }

    pub(super) fn append(
        &mut self,
        part: usize,
        keys: &Bytes,
        page: &ipc_pages::EncodedPage<'_>,
        samples: &RecordBatch,
    ) -> Result<()> {
        let (times, _) = timestamp_array_to_primitive(samples.column(0))
            .ok_or_else(|| invalid("invalid sample timestamp array"))?;
        let seq = samples
            .column(1)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or_else(|| invalid("invalid sample sequence type"))?;
        let op = samples
            .column(2)
            .as_any()
            .downcast_ref::<UInt8Array>()
            .ok_or_else(|| invalid("invalid sample operation type"))?;
        require(
            times.null_count() == 0 && seq.null_count() == 0 && op.null_count() == 0,
            "null sample timestamp/sequence/operation",
        )?;
        let first = self.runs.len();
        let mut start = 0;
        for &(key, end) in &page.key_runs {
            // Only the first run can continue a series from the previous page.
            if start != 0
                || self
                    .runs
                    .last()
                    .is_none_or(|(last, _)| last.as_ref() != key)
            {
                self.last = None;
                self.series += 1;
            }
            for row in start..end {
                let i = usize::from(row);
                let time = times.value(i);
                let sequence = seq.value(i);
                require(op.value(i) <= 1, "unknown sample operation")?;
                if let Some((prev, prev_seq)) = self.last {
                    require(
                        time > prev || (time == prev && sequence <= prev_seq),
                        "sample input is not sorted",
                    )?;
                }
                self.last = Some((time, sequence));
            }
            self.runs.push((keys.slice_ref(key), end - start));
            start = end;
        }
        self.pages.push(MemoryPage {
            part,
            payload: page.group.start as usize..page.group.payload_end as usize,
            runs: first..self.runs.len(),
            schema: self
                .pages
                .first()
                .map_or_else(|| samples.schema(), |page| page.schema.clone()),
        });
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub(crate) struct NarthexBulkPart(
    pub(super) Arc<MemoryArtifact>,
    usize,
    Option<Arc<PreparedSeries>>,
);

impl NarthexBulkPart {
    pub(super) fn new(artifact: MemoryArtifact) -> Self {
        let retained_bytes = size_of::<MemoryArtifact>()
            + artifact.keys.len()
            + artifact.ipc.pages.capacity() * size_of::<MemoryPage>()
            + artifact.ipc.key_bytes
            + artifact.ipc.runs.capacity() * size_of::<(Bytes, u16)>()
            + artifact.parts.capacity() * size_of::<MemorySamplePart>()
            + artifact
                .parts
                .iter()
                .map(|part| part.bytes.len())
                .sum::<usize>()
            + artifact.blocks.capacity() * size_of::<(usize, Block)>()
            + artifact
                .blocks
                .iter()
                .map(|(_, b)| b.columns.capacity() * size_of::<Column>())
                .sum::<usize>()
            + artifact.fields.capacity() * size_of::<ValueColumn>()
            + artifact
                .fields
                .iter()
                .map(|f| f.name.capacity() + f.data_type.capacity())
                .sum::<usize>();
        Self(Arc::new(artifact), retained_bytes, None)
    }

    pub(crate) fn with_series(mut self, series: PreparedSeries) -> Self {
        self.1 += series.size_bytes();
        self.2 = Some(Arc::new(series));
        self
    }

    pub(crate) fn prepared_series(&self) -> Option<&PreparedSeries> {
        self.2.as_deref()
    }

    pub(crate) async fn upload(
        &self,
        store: &ObjectStore,
        prefix: &str,
        region_id: RegionId,
        cache: Option<&WriteCache>,
        preserve_existing: bool,
    ) -> Result<()> {
        for (index, sample_part) in self.parts().iter().enumerate() {
            let bytes = &sample_part.bytes;
            let path = narthex_part_path(prefix, index, "samples");
            let part = index as u32;
            if let Some(cache) = cache {
                let key = IndexKey::new(region_id, self.file_id(), FileType::Samples(part));
                let files = cache.file_cache();
                write_object(
                    &files.local_store(),
                    &files.cache_file_path(key),
                    bytes.clone(),
                )
                .await
                .context(OpenDalSnafu)?;
                cache
                    .upload(
                        key,
                        &path,
                        store,
                        UploadOptions {
                            op_type: OperationType::Flush,
                            write_buffer_size: DEFAULT_WRITE_BUFFER_SIZE,
                        },
                    )
                    .await?;
            } else if let Err(error) = write_object(store, &path, bytes.clone()).await {
                if !preserve_existing
                    && let Err(err) = store.delete_with(prefix).recursive(true).await
                {
                    common_telemetry::warn!(err; "Cleaning failed Narthex upload {prefix}");
                }
                return Err(error).context(OpenDalSnafu);
            }
        }
        Ok(())
    }

    pub(crate) fn batch_series_count(&self, index: usize) -> usize {
        self.0
            .ipc
            .pages
            .get(index)
            .map_or(1, |page| page.runs.len())
    }

    pub(crate) fn series_count(&self) -> u64 {
        if !self.0.ipc.pages.is_empty() {
            return self.0.ipc.series;
        }
        self.0
            .blocks
            .iter()
            .filter(|(_, block)| block.ordinal == 0)
            .count() as u64
    }

    pub(crate) fn file_id(&self) -> FileId {
        self.0.file_id
    }

    pub(crate) fn parts(&self) -> &[MemorySamplePart] {
        &self.0.parts
    }
    pub(crate) fn size_bytes(&self) -> usize {
        self.1
    }

    pub(super) fn key(&self, key: KeyRef) -> Bytes {
        let start = key.offset as usize;
        self.0.keys.slice(start..start + key.length as usize)
    }

    fn key_runs(&self) -> usize {
        self.0.blocks.len() + self.0.ipc.runs.len()
    }

    fn run(&self, index: usize) -> (Bytes, u64) {
        if let Some((_, block)) = self.0.blocks.get(index) {
            (self.key(block.key), u64::from(block.rows))
        } else {
            let (key, rows) = &self.0.ipc.runs[index];
            (key.clone(), u64::from(*rows))
        }
    }

    /// Streams encoded keys and row counts without decoding the samples payload.
    pub(crate) fn series_keys(&self) -> impl Iterator<Item = (Bytes, u64)> + '_ {
        (0..self.key_runs()).map(|index| self.run(index))
    }

    pub(crate) fn primary_keys(&self) -> crate::memtable::BoxedPrimaryKeyIterator {
        let part = self.clone();
        Box::new((0..part.key_runs()).map(move |index| part.run(index).0))
    }
}

async fn write_object(store: &ObjectStore, path: &str, bytes: Bytes) -> object_store::Result<()> {
    let mut writer = store
        .writer_with(path)
        .chunk(DEFAULT_WRITE_BUFFER_SIZE.as_bytes() as usize)
        .concurrent(DEFAULT_WRITE_CONCURRENCY)
        .await?;
    let result = match writer.write(bytes).await {
        Ok(()) => writer.close().await.map(|_| ()),
        Err(error) => Err(error),
    };
    if result.is_err()
        && let Err(err) = writer.abort().await
    {
        common_telemetry::warn!(err; "Aborting failed Narthex upload {path}");
    }
    result
}
