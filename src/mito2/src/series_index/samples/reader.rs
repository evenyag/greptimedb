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

//! Lazy, selective sample reads with independent traversal and pinned lifetimes.

use std::cell::Cell;
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datatypes::arrow::array::{
    ArrayRef, BinaryArray, Float64Array, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt32Array, UInt64Array,
};
use datatypes::arrow::buffer::{Buffer, ScalarBuffer};
use datatypes::arrow::datatypes::SchemaRef;
use datatypes::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::ObjectStore;
use snafu::ResultExt;
use tokio::sync::OnceCell;

use crate::cache::columnar::{
    self as metadata_cache, MetadataCache, MetadataIdentity, MetadataPart, ObjectReader, PartArea,
};
use crate::error::{NewRecordBatchSnafu, OpenDalSnafu, Result};
use crate::metrics::ColumnarReadMetrics;
use crate::series_index::artifact::ArtifactFormat;
use crate::series_index::format::{
    ExactSeriesSelection, MergeSamples, SamplesBatch, SamplesFormatReader, SamplesReadRequest,
    ScalarPutBlock,
};
use crate::series_index::identity::{ExactSeriesKey, IdentityEncoding};
use crate::series_index::samples::metadata::{
    self, Areas, Block, BlockOrder, Bounds, Column, Page, PageReference,
};
use crate::series_index::samples::{
    KEY_PAGES_VERSION, MANIFEST_LIMIT, Manifest, MetricSeriesId, PAGED_RAW_KEYS_VERSION,
    RAW_KEYS_VERSION, TimestampUnit, VERSION, checksummed_keys, codec, histogram, invalid,
    ipc_pages, key_pages, paged_keys, require, unsupported,
};
use crate::sst::file::{FileFormat, FileHandle};
use crate::sst::location;

pub(crate) struct SamplesReader {
    store: ObjectStore,
    manifest: Arc<Manifest>,
    schema: SchemaRef,
    cache: Option<MetadataCache>,
    handle: FileHandle,
    parts: Arc<Vec<OnceCell<ObjectReader>>>,
    tail_groups: Option<Arc<Vec<Arc<metadata::PartTailIndex>>>>,
}
impl SamplesReader {
    /// Page-oriented sample replay for queries that don't need series identity.
    #[cfg(feature = "test")]
    pub(crate) fn read_ipc_sample_pages(
        &self,
        names: &[String],
    ) -> Result<Option<BoxStream<'static, Result<RecordBatch>>>> {
        if !matches!(
            self.manifest.version,
            super::IPC_PAGES_VERSION | super::IPC_TAIL_VERSION
        ) {
            return Ok(None);
        }
        let schema = ipc_pages::disk_schema(&self.schema);
        let indices = names
            .iter()
            .map(|name| schema.index_of(name).map_err(|e| invalid(e.to_string())))
            .collect::<Result<Vec<_>>>()?;
        let parts = self.parts.clone();
        let tail_groups = self.tail_groups.clone();
        let cache = self.cache.clone();
        let manifest = self.manifest.clone();
        let store = self.store.clone();
        let handle = self.handle.clone();
        Ok(Some(Box::pin(async_stream::try_stream! {
            let mut metrics = ColumnarReadMetrics::default();
            for part in &manifest.files {
                let path = manifest.part_path(part.part_id);
                let reader = parts[part.part_id as usize].get_or_try_init(|| async {
                    ObjectReader::open(cache.as_ref(), Some(&handle), crate::cache::file_cache::FileType::Samples(Some(part.part_id)), &store, &path, part.file_size).await
                }).await?;
                let object = MetadataPart { generation: manifest.generation, part_id: part.part_id };
                let framing = reader.clone();
                let descriptor = part.clone();
                let groups = if let Some(groups) = &tail_groups {
                    Arc::new(groups[part.part_id as usize].all(part)?)
                } else {
                    metadata_cache::load(
                        cache.as_ref(), MetadataIdentity::SamplesDirectory(object),
                        |groups: &Vec<metadata::Group>| groups.capacity() * std::mem::size_of::<metadata::Group>(),
                        move || async move { load_groups(&framing, &descriptor, super::IPC_PAGES_VERSION).await },
                    ).await?
                };
                let separate = ipc_pages::separate_ranges();
                let mut start = 0;
                while start < groups.len() {
                    let mut ranges = Vec::new();
                    let mut size = 0;
                    for group in groups[start..].iter().take(if separate { 1 } else { 16 }) {
                        let length = group.payload_end - group.start;
                        if !ranges.is_empty() && size + length > 2 * 1024 * 1024 {
                            break;
                        }
                        size += length;
                        ranges.push(group.start..group.payload_end);
                    }
                    let started = Instant::now();
                    let count = ranges.len();
                    let pages = if count == 1 {
                        let page = reader.read(ranges.pop().unwrap()).await.context(OpenDalSnafu)?;
                        vec![page]
                    } else {
                        reader.fetch(ranges).await.context(OpenDalSnafu)?
                    };
                    require(pages.len() == count, "IPC sample range count mismatch")?;
                    ipc_pages::record_group_io(&mut metrics, pages.iter().map(bytes::Bytes::len).sum(), started);
                    *metrics.counts.entry("ipc_group_read").or_default() += count as u64 - 1;
                    *metrics.bytes.entry("fetched").or_default() += size;
                    *metrics.counts.entry("payload_reads").or_default() += count as u64;
                    for (group, bytes) in groups[start..start + count].iter().zip(pages) {
                        let decode_started = Instant::now();
                        let batch = ipc_pages::decode_batch(bytes, schema.clone())?;
                        require(batch.num_rows() as u64 == group.rows, "IPC page row count mismatch")?;
                        let batch = batch.project(&indices).map_err(|e| invalid(e.to_string()))?;
                        metrics.add_elapsed("columnar_decode", decode_started.elapsed());
                        yield batch;
                    }
                    start += count;
                }
            }
        })))
    }

    pub(crate) async fn open_cached(
        store: ObjectStore,
        handle: FileHandle,
        region_dir: &str,
        cache: Option<MetadataCache>,
    ) -> Result<Self> {
        if cache.is_none() {
            return Self::open_descriptor(store, handle, region_dir, None).await;
        }

        // Keep the readers opened by a V6 cache miss for this scan. The shared
        // metadata cache keeps only data, so readers cannot pin an SST there.
        let opened_parts = matches!(&handle.meta_ref().format, FileFormat::NarthexSamples(meta) if meta.part_tail_sizes.is_some())
            .then(|| Arc::new(OnceLock::new()));
        let loader_parts = opened_parts.clone();
        let identity = MetadataIdentity::SamplesManifest(handle.meta_ref().file_id);
        let loader_store = store.clone();
        let loader_handle = handle.clone();
        let loader_cache = cache.clone();
        let region_dir = region_dir.to_owned();
        let descriptor = metadata_cache::load(
            cache.as_ref(),
            identity,
            |(manifest, schema, tail_groups): &(
                Arc<Manifest>,
                SchemaRef,
                Option<Arc<Vec<Arc<metadata::PartTailIndex>>>>,
            )| {
                manifest.retained_size()
                    + tail_groups.as_ref().map_or(0, |parts| {
                        parts.capacity() * std::mem::size_of::<Arc<metadata::PartTailIndex>>()
                            + parts
                                .iter()
                                .map(|groups| groups.retained_size())
                                .sum::<usize>()
                    })
                    + 8 * std::mem::size_of::<usize>()
                    + std::mem::size_of::<datatypes::arrow::datatypes::Schema>()
                    + schema
                        .fields()
                        .iter()
                        .map(|field| field.size() + std::mem::size_of::<usize>())
                        .sum::<usize>()
            },
            move || async move {
                let reader = Self::open_descriptor(
                    loader_store,
                    loader_handle,
                    &region_dir,
                    loader_cache.as_ref(),
                )
                .await?;
                if let Some(parts) = loader_parts {
                    let _ = parts.set(reader.parts);
                }
                Ok((reader.manifest, reader.schema, reader.tail_groups))
            },
        )
        .await?;
        let parts = opened_parts
            .and_then(|parts| parts.get().cloned())
            .unwrap_or_else(|| {
                Arc::new(
                    (0..descriptor.0.files.len())
                        .map(|_| OnceCell::new())
                        .collect(),
                )
            });
        Ok(Self {
            store,
            handle,
            parts,
            manifest: descriptor.0.clone(),
            schema: descriptor.1.clone(),
            tail_groups: descriptor.2.clone(),
            cache,
        })
    }

    pub(crate) async fn open(
        store: ObjectStore,
        handle: FileHandle,
        region_dir: &str,
    ) -> Result<Self> {
        Self::open_descriptor(store, handle, region_dir, None).await
    }

    async fn open_tail_descriptor(
        store: ObjectStore,
        handle: FileHandle,
        region_dir: &str,
        cache: Option<&MetadataCache>,
    ) -> Result<Self> {
        let file = handle.meta_ref();
        require(file.valid_inventory(), "invalid sample tail inventory")?;
        let FileFormat::NarthexSamples(samples) = &file.format else {
            return Err(invalid("expected Narthex samples file"));
        };
        let tail_sizes = samples
            .part_tail_sizes
            .as_ref()
            .ok_or_else(|| invalid("missing sample tail sizes"))?;
        let prefix = location::narthex_file_dir(region_dir, file.file_id);
        let mut manifest: Option<Manifest> = None;
        let mut directories = Vec::with_capacity(samples.parts.len());
        let mut readers = Vec::with_capacity(samples.parts.len());
        let mut metrics = ColumnarReadMetrics::default();
        for (index, (part, &tail_size)) in samples.parts.iter().zip(tail_sizes).enumerate() {
            let part_id = u32::try_from(index).map_err(|_| invalid("too many sample parts"))?;
            let start = part
                .file_size
                .checked_sub(tail_size)
                .filter(|&start| start >= metadata::HEADER_SIZE)
                .ok_or_else(|| invalid("sample metadata tail outside part"))?;
            require(
                tail_size
                    <= (super::MANIFEST_LIMIT
                        + metadata::MAX_GROUPS * metadata::GROUP_BYTES
                        + metadata::TAIL_TRAILER_SIZE) as u64,
                "sample metadata tail exceeds limit",
            )?;
            let path = format!("{prefix}part-{part_id}.samples");
            let started = Instant::now();
            let reader = ObjectReader::open(
                cache,
                Some(&handle),
                crate::cache::file_cache::FileType::Samples(Some(part_id)),
                &store,
                &path,
                part.file_size,
            )
            .await?;
            metrics.add_elapsed("samples_part_reader", started.elapsed());
            let started = Instant::now();
            let tail = reader
                .read(start..part.file_size)
                .await
                .context(OpenDalSnafu)?;
            metrics.add_elapsed("samples_part_footer_read", started.elapsed());
            require(
                tail.len() as u64 == tail_size,
                "truncated sample metadata tail",
            )?;
            let started = Instant::now();
            let (directory, descriptor) = metadata::decode_part_tail(&tail)?;
            let mut descriptor: Manifest = serde_json::from_slice(descriptor)
                .map_err(|error| invalid(format!("invalid sample tail descriptor: {error}")))?;
            descriptor.validate_schema()?;
            // Copies retain the immutable file ID and may change the owning region.
            require(
                descriptor.version == super::IPC_TAIL_VERSION
                    && descriptor.format == ArtifactFormat::ColumnarSamples
                    && descriptor.identity_encoding == IdentityEncoding::CURRENT_SAMPLES
                    && descriptor.source_file_id == file.file_id
                    && descriptor.generation == file.file_id,
                "sample tail descriptor identity mismatch",
            )?;
            require(
                descriptor.files.len() == 1
                    && descriptor.files[0].part_id == part_id
                    && descriptor.files[0].file_size == 0
                    && descriptor.files[0].num_rows >= descriptor.files[0].num_blocks
                    && descriptor.files[0].num_blocks > 0
                    && descriptor.files[0].min_timestamp <= descriptor.files[0].max_timestamp,
                "sample tail part inventory mismatch",
            )?;
            let expected = &mut descriptor.files[0];
            let directory =
                metadata::PartTailIndex::new(tail.slice(..directory.len()), start, expected)?;
            expected.file_size = part.file_size;
            let first = expected.first;
            if let Some(manifest) = &mut manifest {
                require(
                    manifest.schema() == descriptor.schema()
                        && manifest
                            .files
                            .last()
                            .is_some_and(|previous| previous.last <= first),
                    "inconsistent sample part tails",
                )?;
                manifest.files.append(&mut descriptor.files);
            } else {
                descriptor.prefix = prefix.clone();
                descriptor.region_id = file.region_id.as_u64();
                manifest = Some(descriptor);
            }
            directories.push(Arc::new(directory));
            readers.push(OnceCell::new_with(Some(reader)));
            metrics.add_elapsed("samples_part_index_decode", started.elapsed());
        }
        let manifest = manifest.ok_or_else(|| invalid("missing sample part tail"))?;
        Ok(Self {
            store,
            schema: manifest.schema(),
            manifest: Arc::new(manifest),
            cache: cache.cloned(),
            handle,
            parts: Arc::new(readers),
            tail_groups: Some(Arc::new(directories)),
        })
    }

    async fn open_descriptor(
        store: ObjectStore,
        handle: FileHandle,
        region_dir: &str,
        cache: Option<&MetadataCache>,
    ) -> Result<Self> {
        let file = handle.meta_ref();
        let FileFormat::NarthexSamples(samples) = &file.format else {
            return Err(invalid("expected Narthex samples file"));
        };
        if samples.part_tail_sizes.is_some() {
            return Self::open_tail_descriptor(store, handle, region_dir, cache).await;
        }
        let prefix = location::narthex_file_dir(region_dir, file.file_id);
        let path = location::narthex_manifest_path(&prefix);
        let length = samples.manifest_size;
        require(
            length > 0 && length <= MANIFEST_LIMIT as u64,
            "samples manifest exceeds limit",
        )?;
        let mut open_metrics = ColumnarReadMetrics::default();
        let open_started = Instant::now();
        let object = ObjectReader::open(
            cache,
            Some(&handle),
            crate::cache::file_cache::FileType::Samples(None),
            &store,
            &path,
            length,
        )
        .await?;
        open_metrics.add_elapsed("samples_manifest_reader", open_started.elapsed());
        let read_started = Instant::now();
        let bytes = object.read(0..length).await.context(OpenDalSnafu)?;
        open_metrics.add_elapsed("samples_manifest_read", read_started.elapsed());
        let decode_started = Instant::now();
        // A manifest that the current format cannot read predates exact identity or is
        // corrupt; either way it must never be reused.
        let mut manifest: Manifest = serde_json::from_slice(&bytes).map_err(|error| {
            invalid(format!(
                "samples manifest is not readable; rebuild the artifact: {error}"
            ))
        })?;
        manifest.prefix = prefix;
        if !matches!(
            manifest.version,
            VERSION
                | KEY_PAGES_VERSION
                | RAW_KEYS_VERSION
                | PAGED_RAW_KEYS_VERSION
                | super::IPC_PAGES_VERSION
        ) {
            return Err(unsupported("samples manifest version"));
        }
        // Old artifacts can be structurally valid and perfectly ordered, so identity
        // encoding is the only thing that keeps their lost labels out of reads.
        let expected_identity = if paged_keys(manifest.version) {
            IdentityEncoding::ExactSparseKeyPages
        } else {
            IdentityEncoding::CURRENT_SAMPLES
        };
        if manifest.identity_encoding != expected_identity {
            return Err(unsupported(
                "samples manifest identity encoding; rebuild the samples artifact",
            ));
        }
        require(
            manifest.format == ArtifactFormat::ColumnarSamples
                && manifest.region_id == file.region_id.as_u64()
                && manifest.source_file_id == file.file_id
                && manifest.generation == file.file_id,
            "samples manifest identity mismatch",
        )?;
        manifest.validate_schema()?;
        require(
            manifest.files.len() == samples.parts.len(),
            "sample part count mismatch",
        )?;
        let mut total = length;
        let mut previous = None;
        for (index, part) in manifest.files.iter().enumerate() {
            require(
                index as u64 == u64::from(part.part_id)
                    && part.num_rows > 0
                    && part.num_blocks > 0
                    && part.num_blocks <= part.num_rows
                    && part.first <= part.last
                    && part.min_timestamp <= part.max_timestamp
                    && part.file_size
                        >= metadata::HEADER_SIZE
                            + metadata::FOOTER_SIZE
                            + metadata::GROUP_BYTES as u64,
                "invalid sample part descriptor",
            )?;
            if let Some(last) = previous {
                require(last <= part.first, "unordered sample parts")?;
            }
            previous = Some(part.last);
            require(
                samples.parts[index].file_size == part.file_size,
                "sample part size mismatch",
            )?;
            total = total
                .checked_add(part.file_size)
                .ok_or_else(|| invalid("sample artifact size overflow"))?;
        }
        require(total == file.file_size, "sample artifact size mismatch")?;
        let schema = manifest.schema();
        open_metrics.add_elapsed("samples_manifest_decode", decode_started.elapsed());
        Ok(Self {
            store,
            parts: Arc::new((0..manifest.files.len()).map(|_| OnceCell::new()).collect()),
            schema,
            cache: None,
            tail_groups: None,
            manifest: Arc::new(manifest),
            handle,
        })
    }
}
impl SamplesFormatReader for SamplesReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn read(
        &self,
        request: SamplesReadRequest,
    ) -> Result<BoxStream<'static, Result<SamplesBatch>>> {
        let batches = self.read_for_merge(request, false)?;
        Ok(Box::pin(batches.map(|samples| match samples? {
            MergeSamples::Batch(batch) => Ok(batch),
            MergeSamples::ScalarPut { .. } => Err(invalid("unexpected scalar sample output")),
        })))
    }

    fn read_for_merge(
        &self,
        request: SamplesReadRequest,
        allow_scalar_put: bool,
    ) -> Result<BoxStream<'static, Result<MergeSamples>>> {
        let schema = self.schema();
        let mut projection = Vec::new();
        let mut seen = HashSet::new();
        for name in &request.projection {
            require(seen.insert(name), "duplicate sample projection")?;
            projection.push(
                schema
                    .index_of(name)
                    .map_err(|_| invalid(format!("unknown sample projection {name}")))?,
            );
        }
        require(
            !projection.contains(&self.manifest.primary_key_index()),
            "the exact series key is returned once per batch, not projected as a column",
        )?;
        require(
            request
                .start
                .zip(request.end)
                .is_none_or(|(start, end)| start <= end),
            "reversed sample time range",
        )?;
        let ids = match (&request.keys, &request.ids) {
            (Some(selection), Some(ids)) => {
                Some(Arc::new(selection.ids.intersection(ids).copied().collect()))
            }
            (Some(selection), None) => Some(selection.ids.clone()),
            (None, ids) => ids.clone().map(Arc::new),
        };
        let empty = ids.as_deref().is_some_and(BTreeSet::is_empty)
            || request.start.zip(request.end).is_some_and(|(a, b)| a == b);
        let complete = ids.is_none()
            && request.table_id.is_none()
            && request.start.is_none()
            && request.end.is_none();
        let projected = Arc::new(
            schema
                .project(&projection)
                .map_err(|e| invalid(format!("sample projection: {e}")))?,
        );
        let field_ids: HashSet<_> = projection
            .iter()
            .filter(|&&index| index >= 5)
            // The exact series key column is appended after the data fields and has no
            // column id of its own.
            .filter_map(|&index| self.manifest.fields.get(index - 5))
            .map(|field| field.column_id)
            .collect();
        let cache = self.cache.clone();
        let manifest = self.manifest.clone();
        let store = self.store.clone();
        let handle = self.handle.clone();
        let parts = self.parts.clone();
        let tail_groups = self.tail_groups.clone();
        if matches!(
            manifest.version,
            super::IPC_PAGES_VERSION | super::IPC_TAIL_VERSION
        ) {
            let disk_schema = ipc_pages::disk_schema(&schema);
            let page_schema = request
                .page_batches
                .then(|| ipc_pages::flat_page_schema(&projected));
            return Ok(Box::pin(async_stream::try_stream! {
                if empty { return; }
                let mut decoder = ipc_pages::Decoder::new(manifest.version != super::IPC_TAIL_VERSION);
                let cache_ipc = cfg!(feature = "test")
                    && manifest.version == super::IPC_TAIL_VERSION
                    && std::env::var_os("MITO_BENCH_IPC_PAGE_CACHE").is_some();
                let prefetch_sparse = cfg!(feature = "test")
                    && manifest.version == super::IPC_TAIL_VERSION
                    && std::env::var_os("MITO_BENCH_IPC_SPARSE_GROUPS").is_some();
                let mut metrics = ColumnarReadMetrics::default();
                for part in &manifest.files {
                    let bounds = Bounds { first: part.first, last: part.last, min: part.min_timestamp, max: part.max_timestamp };
                    if !matches(bounds, &request, ids.as_deref()) { continue; }
                    let path = manifest.part_path(part.part_id);
                    let reader = parts[part.part_id as usize].get_or_try_init(|| async {
                        let part_open_started = Instant::now();
                        let result =
                        ObjectReader::open(cache.as_ref(), Some(&handle), crate::cache::file_cache::FileType::Samples(Some(part.part_id)), &store, &path, part.file_size).await;
                        metrics.add_elapsed("samples_part_reader", part_open_started.elapsed());
                        result
                    }).await?;
                    let ipc_cache = cache_ipc.then(|| PartArea::new(
                        reader.clone(), cache.clone(), manifest.generation, part.part_id, 0..part.file_size,
                    ));
                    let object = MetadataPart { generation: manifest.generation, part_id: part.part_id };
                    let framing = reader.clone();
                    let descriptor = part.clone();
                    let point = ids.as_deref().filter(|ids| ids.len() == 1).and_then(|ids| ids.first()).copied();
                    let groups = if let Some(groups) = &tail_groups {
                        if let Some(id) = point {
                            Arc::new(groups[part.part_id as usize].point(id)?)
                        } else {
                            let index = groups[part.part_id as usize].clone();
                            metadata_cache::load(
                                cache.as_ref(), MetadataIdentity::SamplesDirectory(object),
                                |groups: &Vec<metadata::Group>| groups.capacity() * std::mem::size_of::<metadata::Group>(),
                                move || async move { index.all(&descriptor) },
                            ).await?
                        }
                    } else {
                        metadata_cache::load(
                            cache.as_ref(), MetadataIdentity::SamplesDirectory(object),
                            |groups: &Vec<metadata::Group>| groups.capacity() * std::mem::size_of::<metadata::Group>(),
                            move || async move { load_groups(&framing, &descriptor, super::IPC_PAGES_VERSION).await },
                        ).await?
                    };
                    // A full sample scan can stream adjacent groups with one bounded read.
                    // Keys-only discovery leaves samples on disk and uses group-local ranges.
                    let filtered_read_ahead = cfg!(feature = "test")
                        && manifest.version == super::IPC_TAIL_VERSION
                        && std::env::var_os("MITO_BENCH_IPC_FILTERED_COALESCE").is_some();
                    let bridge_gaps = filtered_read_ahead
                        && std::env::var_os("MITO_BENCH_IPC_BRIDGE_GAPS").is_some();
                    let read_ahead = (complete || filtered_read_ahead) && !ipc_pages::separate_ranges()
                        && projection.iter().any(|&column| column >= 2);
                    let selected_for_read_ahead = |group: &metadata::Group| {
                        complete || (matches(group.root.bounds, &request, ids.as_deref())
                            && ids.as_deref().is_none_or(|ids| {
                                ids.range(group.root.bounds.first..=group.root.bounds.last)
                                    .nth(3)
                                    .is_some()
                            }))
                    };
                    let mut window = None;
                    let mut window_offset = 0;
                    let mut window_limit = 0;
                    // Adjacent groups can share an exact-key boundary. Keep both
                    // ends inclusive so we retain every fragment of a selected series.
                    let candidates = match point {
                        Some(id) if !ipc_pages::separate_ranges() => {
                            let start = groups.partition_point(|g| g.root.bounds.last < id);
                            let end = groups.partition_point(|g| g.root.bounds.first <= id);
                            start..end
                        }
                        _ => 0..groups.len(),
                    };
                    let (mut sparse_groups, _sparse_reservation) = if prefetch_sparse
                        && !cache_ipc && !ipc_pages::separate_ranges()
                        && projection.iter().any(|column| *column >= 2)
                        && ids.as_deref().is_some_and(|set| set.len() <= 32)
                    {
                        prefetch_sparse_ipc_groups(reader, &groups, candidates.clone(), &request,
                            ids.as_deref(), &mut metrics).await?
                    } else {
                        (VecDeque::new(), None)
                    };
                    for index in candidates {
                        let group = &groups[index];
                        if !matches(group.root.bounds, &request, ids.as_deref()) { continue; }
                        if sparse_groups.is_empty() && index >= window_limit {
                            window = None;
                            if read_ahead && selected_for_read_ahead(group) {
                                let start = group.start;
                                let max_window = if bridge_gaps { 1024 * 1024 } else { ipc_pages::MAX_COALESCED_GROUP };
                                let cap = start.saturating_add(max_window);
                                let mut limit = index;
                                let mut end = start;
                                let mut gap_bytes = 0;
                                for (offset, next) in groups[index..].iter().enumerate() {
                                    let next_end = next.root.payload.end()?;
                                    if next_end > cap { break; }
                                    if selected_for_read_ahead(next) {
                                        limit = index + offset + 1;
                                        end = next_end;
                                    } else if bridge_gaps && !matches(next.root.bounds, &request, ids.as_deref()) {
                                        // Leave unmatched groups undecoded. Charge their physical
                                        // bytes against a per-window budget, even across several gaps.
                                        gap_bytes += next_end - next.start;
                                        if gap_bytes > 16 * 1024 { break; }
                                    } else {
                                        break;
                                    }
                                }
                                if limit > index + 1 {
                                    let started = Instant::now();
                                    let bytes = ipc_pages::read_range(reader, ipc_cache.as_ref(), start..end, &mut metrics).await?;
                                    require(bytes.len() as u64 == end - start, "truncated IPC group window")?;
                                    ipc_pages::record_group_io(&mut metrics, bytes.len(), started);
                                    *metrics.counts.entry("payload_reads").or_default() += 1;
                                    window = Some(bytes);
                                    window_offset = start;
                                    window_limit = limit;
                                }
                            }
                        }
                        let prefetched = if sparse_groups.front().is_some_and(|(next, _)| *next == index) {
                            sparse_groups.pop_front().map(|(_, bytes)| bytes)
                        } else if let Some(bytes) = &window {
                            Some(bytes.slice((group.start - window_offset) as usize
                                ..(group.root.payload.end()? - window_offset) as usize))
                        } else {
                            None
                        };
                        for batch in decoder.read_group(reader, ipc_cache.as_ref(), group, prefetched, &request, ids.as_deref(), &projection, projected.clone(), disk_schema.clone(), page_schema.as_ref(), &mut metrics).await? {
                            yield MergeSamples::Batch(batch);
                        }
                    }
                }
            }));
        }
        let scalar_put_field = if allow_scalar_put
            && matches!(manifest.timestamp.unit, TimestampUnit::Millisecond)
            && projection.contains(&2)
            && projection.contains(&3)
            && projection.contains(&4)
            && field_ids.len() == 1
        {
            manifest
                .fields
                .iter()
                .find(|field| field_ids.contains(&field.column_id) && !field.is_histogram())
                .map(|field| field.column_id)
        } else {
            None
        };

        Ok(Box::pin(async_stream::try_stream! {
            let mut metrics = ColumnarReadMetrics::default();
            if empty { return; }
            // One decoder and one scratch per stream, reused by every block. The decoder holds
            // the only zstd context this stream builds, and the scratch keeps its containers
            // instead of rebuilding them per block. Neither is shared with another stream.
            //
            // What the stream keeps between blocks is one decompression context (bounded by a
            // frame's window, which the writer caps at the block's chunk limit) plus the output
            // scratch its release keeps. It is deliberately not charged to the pool: the native
            // prepared-samples path supplies an unbounded pool today (TODO: forward
            // `QueryScanContext`), so a charge here would report rather than enforce.
            let mut decoder = codec::PayloadDecoder::default();
            let mut scratch = ReadScratch::for_stream();
            let mut selected_blocks = Vec::new();
            let canonical_keys = cfg!(feature = "test")
                && std::env::var_os("MITO_BENCH_CANONICAL_SAMPLE_KEYS").is_some();
            let canonical_selection = request.keys.as_deref().filter(|_| canonical_keys);
            let borrow_pages = cfg!(feature = "test")
                && std::env::var_os("MITO_BENCH_DENSE_BORROW_PAGES").is_some();
            // Only the consumer identity is hoisted: a reservation still belongs to one block's
            // batch, so it is registered per block and released with that batch.
            let buffers_consumer = request.memory_pool.as_ref()
                .map(|_| MemoryConsumer::new("ColumnarSamplesBuffers"));
            // Traversal state: the last block this stream visited, whatever it selected, and
            // whether it is the block immediately before the next one in the artifact.
            let mut previous: Option<BlockOrder> = None;
            let mut adjacent = true;
            // Content state: the last block whose exact key this stream loaded. Selection can
            // skip a block inside a page, a whole page, or a whole part, so this state is not
            // advanced by a block whose key was pruned: the two loaded keys on either side of a
            // gap are still compared with each other.
            let mut loaded_key: Option<BlockOrder> = None;
            // The last loaded key of the previous group, with the pool bytes it is charged. A
            // reference is a location inside one part, so the exact bytes are what decides
            // whether a series continues into another; this copy outlives every per-part
            // reservation, so it has a consumer of its own.
            let boundary_reservation = request.memory_pool.as_ref()
                .map(|pool| MemoryConsumer::new("ColumnarSamplesBoundaryKey").register(pool));
            let mut spanning_key: Option<ExactSeriesKey> = None;
            let mut spanning_bytes = 0usize;
            let mut group_id = 0u64;
            let keys_only = projection.is_empty() && request.start.is_none() && request.end.is_none();
            for part in &manifest.files {
                let bounds = Bounds { first: part.first, last: part.last, min: part.min_timestamp, max: part.max_timestamp };
                if !matches(bounds, &request, ids.as_deref()) { adjacent = false; continue; }
                let path = manifest.part_path(part.part_id);
                // One lazy reader per accessed part, shared across this query's streams.
                let reader = parts[part.part_id as usize].get_or_try_init(|| async {
                    ObjectReader::open(cache.as_ref(), Some(&handle), crate::cache::file_cache::FileType::Samples(Some(part.part_id)), &store, &path, part.file_size).await
                }).await?;
                let object = MetadataPart { generation: manifest.generation, part_id: part.part_id };
                let metadata_started = Instant::now();
                let framing = reader.clone();
                let descriptor = part.clone();
                let version = manifest.version;
                let groups = metadata_cache::load(
                    cache.as_ref(), MetadataIdentity::SamplesDirectory(object),
                    |groups: &Vec<metadata::Group>| groups.capacity() * std::mem::size_of::<metadata::Group>(),
                    move || async move { load_groups(&framing, &descriptor, version).await },
                ).await?;
                metrics.add_elapsed("columnar_metadata_wall", metadata_started.elapsed());
                for (index, group) in groups.iter().enumerate() {
                    group_id = group_id.checked_add(1).ok_or_else(|| invalid("too many sample groups"))?;
                    if !matches(group.root.bounds, &request, ids.as_deref()) { adjacent = false; continue; }
                    let metadata_started = Instant::now();
                    let mut areas = group.areas();
                    areas.keys.checksummed = checksummed_keys(version);
                    let payload = PartArea::new(reader.clone(), cache.clone(), manifest.generation, part.part_id, group.start..group.payload_end);
                    let keys = PartArea::new(reader.clone(), cache.clone(), manifest.generation, part.part_id, areas.keys.start..areas.keys.end);
                    let mut paged_keys = if paged_keys(version) {
                        let mut paged = PagedKeys::new(&request);
                        paged.open(&keys, areas.keys.start..areas.keys.end, &mut metrics).await?;
                        areas.keys.end = areas.keys.start.checked_add(paged.directory.as_ref().unwrap().logical_bytes)
                            .ok_or_else(|| invalid("sample key logical range overflow"))?;
                        Some(paged)
                    } else {
                        None
                    };
                    let root = load_metadata_page(cache.as_ref(), reader, object, &group.root, group.depth, areas, &manifest).await?;
                    metrics.add_elapsed("columnar_metadata_wall", metadata_started.elapsed());
                    let (mut active, children) = match root.as_ref() { Page::Leaf(_) => (Some(root.clone()), Vec::new()), Page::Internal(children) => (None, children.clone()) };
                    let mut children = children.into_iter(); let mut row_count = 0u64; let mut block_count = 0u64;
                    let mut payload_position = group.start;
                    // Exact keys live in the group's key area, outside every metadata page. Every
                    // block of one series references the same copy, so one load serves them all.
                    let keys_reservation = request.memory_pool.as_ref()
                        .map(|pool| MemoryConsumer::new("ColumnarSamplesKeys").register(pool));
                    // `KeyRef` is the cache key; its fields are readable, so the map needs no
                    // ordering or hashing of the reference type itself.
                    let mut group_keys = HashMap::<(u64, u32), ExactSeriesKey>::new();
                    let mut key_offsets = mito_codec::row_converter::SparseOffsetsCache::new();
                    loop {
                        let page = if let Some(page) = active.take() { page } else {
                            let Some(child) = children.next() else { break; };
                            if !matches(child.bounds, &request, ids.as_deref()) { adjacent = false; continue; }
                            let started = Instant::now();
                            let page = load_metadata_page(cache.as_ref(), reader, object, &child, 1, areas, &manifest).await?;
                            metrics.add_elapsed("columnar_metadata_wall", started.elapsed());
                            page
                        };
                        let blocks = match page.as_ref() { Page::Leaf(blocks) => blocks, Page::Internal(_) => Err(unsupported("internal child in sample depth-two tree"))? };
                        // A decoded leaf already validates each payload and ascending ranges.
                        // Check its final offset against this group before prefetching.
                        let leaf_end = blocks.last().unwrap().columns.last().unwrap().payload.end()?;
                        require(leaf_end <= group.payload_end, "sample leaf payload outside its group")?;
                        select_leaf_blocks(blocks, &request, ids.as_deref(), &mut selected_blocks);
                        // One merged read for the keys of this page's selected blocks: a page can
                        // hold hundreds of short series, and one read per series would multiply
                        // this scan's I/O by the number of series it touches.
                        if paged_keys.is_none() {
                            load_page_keys(
                                &keys,
                                areas,
                                blocks,
                                &selected_blocks,
                                &mut group_keys,
                                keys_reservation.as_ref(),
                                &mut key_offsets,
                                canonical_selection,
                                &mut metrics,
                            )
                            .await?;
                        }
                        let mut prefetched = PrefetchedBlocks::default();
                        for (block_index, block) in blocks.iter().enumerate() {
                            row_count = row_count.checked_add(u64::from(block.rows)).ok_or_else(|| invalid("samples row count overflow"))?;
                            block_count += 1;
                            let order = block.order(group_id);
                            // The decoder checks the order and payload ranges within each leaf.
                            // Check only the boundary with the previous leaf here.
                            if block_index == 0 {
                                if let Some(prior) = &previous {
                                    if prior.group() == order.group() {
                                        prior.precedes(&order, adjacent, areas.keys.checksummed)?;
                                    } else {
                                        require(prior.id() <= order.id(), "unordered sample series keys")?;
                                    }
                                } else if complete {
                                    require(block.ordinal == 0, "initial sample ordinal is not zero")?;
                                }
                                block.columns[0].payload.validate(payload_position, group.payload_end, false)?;
                            }
                            // Ownership is exact, so it needs the block's key rather than its
                            // coarse identifier. Pruned blocks never load one, and every key this
                            // page selects was already fetched in one merged read.
                            let key_id = (block.key.offset, block.key.length);
                            let mut owner = None;
                            if selected_blocks[block_index] {
                                if let std::collections::hash_map::Entry::Vacant(slot) =
                                    group_keys.entry(key_id)
                                {
                                    // The page-level prefetch was refused by the memory pool, or
                                    // this series has no copy cached for the group yet. This path
                                    // reserves its own read before issuing it.
                                    let key = if let Some(paged) = &mut paged_keys {
                                        paged.load_key(
                                            &keys, areas, block, keys_reservation.as_ref(),
                                            &mut key_offsets, canonical_selection, &mut metrics,
                                        ).await?
                                    } else {
                                        load_block_key(
                                            &keys,
                                            areas,
                                            block,
                                            keys_reservation.as_ref(),
                                            &mut key_offsets,
                                            canonical_selection,
                                            &mut metrics,
                                        )
                                        .await?
                                    };
                                    slot.insert(key);
                                }
                                let key = group_keys
                                    .get(&key_id)
                                    .ok_or_else(|| invalid("missing sample key"))?;
                                // A key that parses but claims another identifier is a malformed
                                // reference: ownership would silently point at the wrong series.
                                require(
                                    key.id() == block.id,
                                    "sample block series key disagrees with its identifier",
                                )?;
                                // Only the keys this stream loaded can be checked here: a reference
                                // is a location, and selection prunes blocks without reading theirs,
                                // so unvisited ranges are validated structurally only. The check is
                                // chained across such gaps - it compares the last *loaded* key, not
                                // the last visited block - so skipping a block cannot hide the keys
                                // on either side of it. Loaded keys must be nondecreasing, and a
                                // repeated key must continue its series instead of restarting it.
                                // That is also the only way a series that spans a group boundary is
                                // recognised: its two references name unrelated key areas.
                                if let Some(prior) = &loaded_key {
                                    let prior_key = if prior.group() == order.group() {
                                        let reference = prior.key();
                                        group_keys.get(&(reference.offset, reference.length))
                                    } else {
                                        spanning_key.as_ref()
                                    };
                                    if let Some(prior_key) = prior_key {
                                        // The exact-next-block rules only hold when nothing was
                                        // traversed in between; a gap still requires the order and
                                        // the ordinal to keep increasing.
                                        let consecutive =
                                            adjacent && previous.as_ref() == Some(prior);
                                        require(key >= prior_key, "unordered sample exact series keys")?;
                                        if key == prior_key {
                                            prior.continues(&order, consecutive)?;
                                        } else if consecutive {
                                            // A new series starts at ordinal zero, which the
                                            // structural check above only covers inside one group.
                                            require(block.ordinal == 0, "first sample block has nonzero ordinal")?;
                                        }
                                    }
                                }
                                loaded_key = Some(order);
                                owner = selected_key(key, &request, canonical_keys);
                            }
                            let batch = if let Some(key) = owner {
                                if !keys_only && block_index >= prefetched.end {
                                    // Release the previous window before reserving the next one.
                                    drop(std::mem::take(&mut prefetched));
                                    prefetched = prefetch_blocks(&payload, blocks, &selected_blocks, block_index, &field_ids, &request, &projection, borrow_pages, scratch.prefetch_boundary_columns, &mut metrics).await?;
                                }
                                metrics.dense_blocks.blocks += 1;
                                let key_only_block = projection.is_empty()
                                    && request.start.is_none_or(|start| start <= block.min)
                                    && request.end.is_none_or(|end| end > block.max);
                                if key_only_block {
                                    metrics.dense_blocks.key_only_blocks += 1;
                                    metrics.dense_blocks.key_only_rows += u64::from(block.rows);
                                } else {
                                    metrics.dense_blocks.sample_payload_rows += u64::from(block.rows);
                                }
                                metrics.dense_blocks.decoded_rows += u64::from(block.rows);
                                read_block(&payload, block, &manifest, &request, scalar_put_field, buffers_consumer.as_ref(), &projection, &field_ids, projected.clone(), &mut prefetched, &mut scratch, &mut decoder, &mut metrics).await?
                                    .map(|(batch, reservation)| (batch, reservation, key))
                            } else { None };
                            // Release scratch buffers before yielding the block. The selected
                            // canonical key remains pinned by the request's exact key set.
                            scratch.release();
                            if let Some((batch, _reservation, key)) = batch {
                                let key = key.clone();
                                metrics.dense_blocks.batches += 1;
                                let (samples, rows) = match batch {
                                    DecodedBlock::Arrow(batch) => {
                                        let rows = batch.num_rows();
                                        (MergeSamples::Batch(SamplesBatch::Series { batch, key }), rows)
                                    }
                                    DecodedBlock::ScalarPut(block) => {
                                        let rows = block.time.len();
                                        (MergeSamples::ScalarPut { key, block }, rows)
                                    }
                                };
                                metrics.dense_blocks.output_rows += rows as u64;
                                yield samples;
                            }
                            previous = Some(order); adjacent = true;
                        }
                        // A validated leaf and every block in it contain payloads.
                        payload_position = leaf_end;
                    }
                    // The next group's references name its own key area, so the last loaded block's
                    // exact key is the only thing that can prove a series continues there. It is
                    // kept, with its own pool charge, only while another group remains to be read. A
                    // group that loaded nothing leaves the carried key alone: it is still the last
                    // key this stream read.
                    if let Some(loaded) = loaded_key.filter(|loaded| loaded.group() == group_id) {
                        let reference = loaded.key();
                        let more_groups = index + 1 < groups.len() || part.part_id as usize + 1 < manifest.files.len();
                        let retain = group_keys.get(&(reference.offset, reference.length)).filter(|_| more_groups);
                        retain_boundary_key(
                            boundary_reservation.as_ref(),
                            &mut spanning_bytes,
                            &mut spanning_key,
                            retain,
                        )?;
                    }
                    if complete { require(row_count == group.rows && block_count == group.blocks, "sample group totals mismatch")?; }
                }
            }
        }))
    }
}
/// Read one part directory. Authenticate its ranges and reconcile the aggregate
/// bounds and counts with the manifest before pruning individual groups.
async fn load_groups(
    reader: &ObjectReader,
    part: &super::Part,
    version: u32,
) -> Result<Vec<metadata::Group>> {
    let mut metrics = ColumnarReadMetrics::default();
    let started = Instant::now();
    let header = reader
        .read(0..metadata::HEADER_SIZE)
        .await
        .context(OpenDalSnafu)?;
    metrics.add_elapsed("samples_part_header_read", started.elapsed());
    metadata::validate_header(&header, version)?;

    let footer_start = part.file_size - metadata::FOOTER_SIZE;
    // V5 pages hold up to PAGE_ROWS rows. Prefetch the minimum directory size with the
    // footer and read any missing prefix for wide pages or short input batches.
    let tail_bytes = if version == super::IPC_PAGES_VERSION && !ipc_pages::separate_ranges() {
        part.num_rows
            .div_ceil(ipc_pages::PAGE_ROWS as u64)
            .saturating_mul(metadata::GROUP_BYTES as u64)
            .min(128 * 1024)
            .min(footer_start.saturating_sub(metadata::HEADER_SIZE))
    } else {
        0
    };
    let tail_start = footer_start - tail_bytes;
    let started = Instant::now();
    let bytes = reader
        .read(tail_start..part.file_size)
        .await
        .context(OpenDalSnafu)?;
    metrics.add_elapsed("samples_part_footer_read", started.elapsed());
    require(
        bytes.len() as u64 == tail_bytes + metadata::FOOTER_SIZE,
        "truncated sample part footer",
    )?;
    let footer = metadata::DirectoryFooter::decode(&bytes[tail_bytes as usize..])?;
    let start = footer_start
        .checked_sub(footer.length)
        .filter(|&n| n >= metadata::HEADER_SIZE)
        .ok_or_else(|| invalid("sample directory offset outside part"))?;

    let started = Instant::now();
    let index = if start >= tail_start {
        bytes.slice((start - tail_start) as usize..tail_bytes as usize)
    } else {
        let prefix = reader.read(start..tail_start).await.context(OpenDalSnafu)?;
        if tail_bytes == 0 {
            prefix
        } else {
            let mut index = Vec::with_capacity(footer.length as usize);
            index.extend_from_slice(&prefix);
            index.extend_from_slice(&bytes[..tail_bytes as usize]);
            index.into()
        }
    };
    metrics.add_elapsed("samples_part_index_read", started.elapsed());
    let started = Instant::now();
    footer.validate_index(&index)?;
    metrics.add_elapsed("samples_part_index_checksum", started.elapsed());
    let entries_started = Instant::now();
    let groups = metadata::decode_groups(&index, start)?;
    metrics.add_elapsed("samples_part_index_entries", entries_started.elapsed());
    let inventory_started = Instant::now();
    require(
        &super::Part::from_groups(part.part_id, part.file_size, &groups)? == part,
        "sample directory/part inventory mismatch",
    )?;
    metrics.add_elapsed("samples_part_index_inventory", inventory_started.elapsed());
    metrics.add_elapsed("samples_part_index_decode", started.elapsed());
    Ok(groups)
}

/// Every block records the exact series key that owns its rows. A coarse identifier
/// match is not ownership: a colliding partner shares the identifier.
fn selected_key<'a>(
    key: &'a ExactSeriesKey,
    request: &'a SamplesReadRequest,
    canonical: bool,
) -> Option<&'a ExactSeriesKey> {
    match &request.keys {
        None => Some(key),
        Some(selection) => selection
            .keys
            .get(key.bytes())
            .map(|selected| if canonical { selected } else { key }),
    }
}

/// Retained bytes per cached key beyond the key bytes themselves: the key wrapper and the
/// allocator's rounding of the key's own allocation. The map entry is not charged, matching the
/// per-block identity allowance, so a page of short keys still fits a small scan pool.
const KEY_ENTRY_BYTES: usize = std::mem::size_of::<ExactSeriesKey>() + BUFFER_ALIGNMENT;

/// Bytes of the checksum stored after each key in the key area.
const KEY_CHECKSUM_BYTES: usize = metadata::KEY_CHECKSUM_BYTES as usize;

/// Retained bytes of one cached key: its bytes, the key wrapper, and the allocator's rounding.
fn retained_key_bytes(length: u32) -> usize {
    length as usize + KEY_ENTRY_BYTES
}

/// Replaces the exact key that carries one series across a group boundary.
///
/// Unlike the keys of a group's blocks, this copy outlives every per-group reservation, so it has a
/// consumer of its own: a replacement is charged before it is made, and the previous charge goes
/// back as soon as it is replaced or no longer needed.
fn retain_boundary_key(
    reservation: Option<&MemoryReservation>,
    charged: &mut usize,
    slot: &mut Option<ExactSeriesKey>,
    key: Option<&ExactSeriesKey>,
) -> Result<()> {
    *slot = None;
    if let Some(reservation) = reservation {
        let _ = reservation.try_shrink(*charged);
    }
    *charged = 0;
    if let Some(key) = key {
        let bytes = retained_key_bytes(key.bytes().len() as u32);
        reserve_keys(reservation, bytes)?;
        *slot = Some(key.clone());
        *charged = bytes;
    }
    Ok(())
}

/// Reserves `bytes` for a key fetch, or reports scan-memory exhaustion.
///
/// The reservation is taken before the read, so a pool that cannot hold the fetched key entry and
/// the owned key it becomes fails without issuing I/O.
fn reserve_keys(reservation: Option<&MemoryReservation>, bytes: usize) -> Result<()> {
    if let Some(reservation) = reservation {
        reservation
            .try_grow(bytes)
            .context(crate::error::ScanMemoryExhaustedSnafu)?;
    }
    Ok(())
}

/// Reserves `bytes` for a key fetch if the pool can pay for it.
///
/// A prefetch is optional: refusing it leaves the keys to [`load_block_key`], which is where an
/// unpayable key reports exhaustion.
fn try_reserve_keys(reservation: Option<&MemoryReservation>, bytes: usize) -> bool {
    reservation.is_none_or(|reservation| reservation.try_grow(bytes).is_ok())
}

/// Releases the transient part of a key-fetch reservation.
///
/// The fetched bytes and the owned keys decoded from them coexist, so the pool is charged the
/// peak up front. Once the buffers are dropped only the owned keys remain, and the difference
/// goes back to the pool.
struct KeyPeak<'a> {
    reservation: Option<&'a MemoryReservation>,
    transient: usize,
}
impl Drop for KeyPeak<'_> {
    fn drop(&mut self) {
        if let Some(reservation) = self.reservation
            && self.transient > 0
        {
            let _ = reservation.try_shrink(self.transient);
        }
    }
}

/// Splits one stored key entry into its key bytes after verifying the stored checksum.
///
/// The reference's length covers the key only, so the entry is exactly one key followed by
/// [`KEY_CHECKSUM_BYTES`]. A flipped label byte keeps the key's framing and identifier valid, so
/// this is the only place that notices it before the bytes attribute rows to a series.
fn verified_key(entry: &[u8], length: u32) -> Result<&[u8]> {
    let length = length as usize;
    require(
        entry.len() == length + KEY_CHECKSUM_BYTES,
        "sample key entry length mismatch",
    )?;
    let (key, stored) = entry.split_at(length);
    let stored: [u8; KEY_CHECKSUM_BYTES] = stored
        .try_into()
        .map_err(|_| invalid("sample key checksum framing"))?;
    require(
        codec::checksum(key) == u64::from_le_bytes(stored),
        "sample key checksum mismatch",
    )?;
    Ok(key)
}

/// Reads one block's exact key from the group's key area.
///
/// The page-level prefetch serves a whole page in one read, but it is charged up front. When the
/// scan pool cannot take that, this path reads one key at a time, so a block that fits the pool
/// stays readable. Either way the pool is charged the same coexisting peak before any I/O: the
/// fetched entry, whatever alignment or assembly that fetch costs, and the owned key built from
/// it. Reading first and refusing the key afterwards would leave the bytes already fetched.
async fn load_block_key(
    reader: &PartArea,
    areas: Areas,
    block: &Block,
    reservation: Option<&MemoryReservation>,
    offsets: &mut mito_codec::row_converter::SparseOffsetsCache,
    canonical_selection: Option<&ExactSeriesSelection>,
    metrics: &mut ColumnarReadMetrics,
) -> Result<ExactSeriesKey> {
    block.key.validate(areas.keys)?;
    let retained = retained_key_bytes(block.key.length);
    let range = block.key.offset..block.key.stored_end(areas.keys.checksummed)?;
    let ranges = std::slice::from_ref(&range);
    let peak = fetch_peak(ranges) + retained;
    reserve_keys(reservation, peak)?;
    let _peak = KeyPeak {
        reservation,
        transient: peak - retained,
    };
    let mut fetched = fetch_ranges(reader, ranges, reservation, None, metrics).await?;
    let entry = fetched
        .pop()
        .ok_or_else(|| invalid("missing sample key response"))?;
    decode_block_key(
        block,
        &entry,
        offsets,
        areas.keys.checksummed,
        canonical_selection,
    )
}

/// Holds the directory and at most one decoded page for a selected group.
struct PagedKeys {
    directory: Option<key_pages::KeyPages>,
    cached: Option<(usize, Vec<u8>)>,
    directory_memory: Option<MemoryReservation>,
    page_memory: Option<MemoryReservation>,
}

impl PagedKeys {
    fn new(request: &SamplesReadRequest) -> Self {
        let reservation = |name| {
            request
                .memory_pool
                .as_ref()
                .map(|pool| MemoryConsumer::new(name).register(pool))
        };
        Self {
            directory: None,
            cached: None,
            directory_memory: reservation("ColumnarSamplesKeyDirectory"),
            page_memory: reservation("ColumnarSamplesKeyPage"),
        }
    }

    async fn open(
        &mut self,
        reader: &PartArea,
        physical: std::ops::Range<u64>,
        metrics: &mut ColumnarReadMetrics,
    ) -> Result<()> {
        let memory = self.directory_memory.as_ref();
        let header_end = physical
            .start
            .checked_add(key_pages::HEADER_BYTES)
            .filter(|end| *end <= physical.end)
            .ok_or_else(|| invalid("sample key page header exceeds its area"))?;
        reserve_keys(memory, key_pages::HEADER_BYTES as usize)?;
        let header =
            fetch_ranges(reader, &[physical.start..header_end], memory, None, metrics).await?;
        let (logical, directory_bytes, checksum) =
            key_pages::KeyPages::read_header(&header[0], physical.end - physical.start)?;
        // Charge both the fetched directory and the expanded entry array.
        reserve_keys(memory, directory_bytes * 5)?;
        let directory_end = header_end + directory_bytes as u64;
        let buffers =
            fetch_ranges(reader, &[header_end..directory_end], memory, None, metrics).await?;
        self.directory = Some(key_pages::KeyPages::decode_directory(
            logical,
            checksum,
            &buffers[0],
            physical,
        )?);
        Ok(())
    }

    async fn page(
        &mut self,
        reader: &PartArea,
        index: usize,
        metrics: &mut ColumnarReadMetrics,
    ) -> Result<&[u8]> {
        if !self
            .cached
            .as_ref()
            .is_some_and(|(cached, _)| *cached == index)
        {
            let memory = self.page_memory.as_ref();
            if let Some((_, previous)) = self.cached.take()
                && let Some(reservation) = memory
            {
                let _ = reservation.try_shrink(previous.len());
            }
            let page = self.directory.as_ref().unwrap().page(index)?;
            let physical = page.physical.clone();
            let stored = (physical.end - physical.start) as usize;
            reserve_keys(memory, stored + page.decoded_bytes)?;
            let _transient = KeyPeak {
                reservation: memory,
                transient: stored,
            };
            let buffers = fetch_ranges(reader, &[physical], memory, None, metrics).await?;
            let started = Instant::now();
            let decoded = page.decode(&buffers[0])?;
            metrics.add_elapsed("columnar_key_page_decode", started.elapsed());
            self.cached = Some((index, decoded));
        }
        Ok(&self.cached.as_ref().unwrap().1)
    }

    async fn load_key(
        &mut self,
        reader: &PartArea,
        areas: Areas,
        block: &Block,
        reservation: Option<&MemoryReservation>,
        offsets: &mut mito_codec::row_converter::SparseOffsetsCache,
        canonical_selection: Option<&ExactSeriesSelection>,
        metrics: &mut ColumnarReadMetrics,
    ) -> Result<ExactSeriesKey> {
        block.key.validate(areas.keys)?;
        let mut offset = block.key.offset - areas.keys.start;
        let length = block.key.length as usize
            + if areas.keys.checksummed {
                KEY_CHECKSUM_BYTES
            } else {
                0
            };
        let retained = retained_key_bytes(block.key.length);
        let (index, start) = key_pages::KeyPages::page_position(offset);
        let page = self.page(reader, index, metrics).await?;
        if length <= page.len() - start {
            reserve_keys(reservation, retained)?;
            return decode_block_key(
                block,
                &page[start..start + length],
                offsets,
                areas.keys.checksummed,
                canonical_selection,
            );
        }
        reserve_keys(reservation, retained + length)?;
        let _peak = KeyPeak {
            reservation,
            transient: length,
        };
        let mut entry = Vec::with_capacity(length);
        while entry.len() < length {
            let (index, start) = key_pages::KeyPages::page_position(offset);
            let page = self.page(reader, index, metrics).await?;
            let take = (length - entry.len()).min(page.len() - start);
            entry.extend_from_slice(&page[start..start + take]);
            offset += take as u64;
        }
        decode_block_key(
            block,
            &entry,
            offsets,
            areas.keys.checksummed,
            canonical_selection,
        )
    }
}

fn decode_block_key(
    block: &Block,
    entry: &[u8],
    offsets: &mut mito_codec::row_converter::SparseOffsetsCache,
    checksummed: bool,
    canonical_selection: Option<&ExactSeriesSelection>,
) -> Result<ExactSeriesKey> {
    let key_bytes = if checksummed {
        verified_key(entry, block.key.length)?
    } else {
        require(
            entry.len() == block.key.length as usize,
            "sample key entry length mismatch",
        )?;
        entry
    };
    // An exact byte match reuses the identity already established by discovery.
    let key = match canonical_selection.and_then(|selection| selection.keys.get(key_bytes)) {
        Some(key) => key.clone(),
        None => ExactSeriesKey::from_sparse_key(key_bytes, offsets)?,
    };
    require(
        key.id() == block.id,
        "sample block series key disagrees with its identifier",
    )?;
    Ok(key)
}

/// Peak bytes [`fetch_ranges`] can hold at once while serving `ranges`.
///
/// The merge rule bounds one read, not a whole fetch: every merged range comes back as its own
/// buffer and all of them are live together. With the aligned cache, the aligned copies and any
/// range assembled from several of them coexist as well.
fn fetch_peak(ranges: &[std::ops::Range<u64>]) -> usize {
    merge_read_ranges(ranges)
        .iter()
        .map(|r| (r.end - r.start) as usize)
        .sum()
}

/// Fetches the exact keys of the blocks of one metadata page that survive coarse selection.
///
/// A descriptor only references its key, so identity never costs a copy per row or per block
/// descriptor. Keys are read only for selected blocks and at most once per series, and the
/// selected blocks of a page are merged into runs bounded by [`MAX_READ_BYTES`], so a page of
/// many short series costs one read rather than one per series.
///
/// The pool is charged the coexisting peak before the read - the fetched or aligned and assembled
/// bytes plus the owned keys decoded from them - and shrunk back to the retained keys afterwards.
/// A pool that cannot pay the aligned peak is asked for the unbuffered one, then for a narrower
/// window; the keys left out are read one at a time, which is where a key that does not fit at all
/// reports exhaustion. Reading first and refusing the key afterwards would leave the bytes already
/// fetched.
#[allow(clippy::too_many_arguments)]
async fn load_page_keys(
    reader: &PartArea,
    areas: Areas,
    blocks: &[Block],
    selected: &[bool],
    keys: &mut HashMap<(u64, u32), ExactSeriesKey>,
    reservation: Option<&MemoryReservation>,
    offsets: &mut mito_codec::row_converter::SparseOffsetsCache,
    canonical_selection: Option<&ExactSeriesSelection>,
    metrics: &mut ColumnarReadMetrics,
) -> Result<()> {
    // Selected blocks whose key is not cached yet, one per reference: blocks of one series
    // share a copy, and blocks are ordered by series, so the references increase.
    let mut wanted: Vec<&Block> = Vec::new();
    for (block, selected) in blocks.iter().zip(selected) {
        if !selected || keys.contains_key(&(block.key.offset, block.key.length)) {
            continue;
        }
        block.key.validate(areas.keys)?;
        if wanted.last().is_some_and(|last| last.key == block.key) {
            continue;
        }
        wanted.push(block);
    }
    if wanted.is_empty() {
        return Ok(());
    }
    let mut window = wanted.len();
    let mut attempt = None;
    while window > 0 {
        let selected = &wanted[..window];
        let ranges = selected
            .iter()
            .map(|block| Ok(block.key.offset..block.key.stored_end(areas.keys.checksummed)?))
            .collect::<Result<Vec<_>>>()?;
        let retained = selected
            .iter()
            .map(|block| retained_key_bytes(block.key.length))
            .sum::<usize>();
        let peak = fetch_peak(&ranges) + retained;
        if try_reserve_keys(reservation, peak) {
            attempt = Some((peak, retained, ranges));
            break;
        }
        // Halve the window rather than give up: the keys left out keep their own, smaller,
        // on-demand reservation.
        window /= 2;
    }
    let Some((peak, retained, ranges)) = attempt else {
        return Ok(());
    };
    let _peak = KeyPeak {
        reservation,
        transient: peak - retained,
    };
    let fetched = fetch_ranges(reader, &ranges, reservation, None, metrics).await?;
    for (block, entry) in wanted.iter().take(window).zip(fetched) {
        let key = decode_block_key(
            block,
            &entry,
            offsets,
            areas.keys.checksummed,
            canonical_selection,
        )?;
        keys.insert((block.key.offset, block.key.length), key);
    }
    Ok(())
}

/// Compute coarse selection once for key fetch, payload prefetch, and scan.
fn select_leaf_blocks(
    blocks: &[Block],
    request: &SamplesReadRequest,
    ids: Option<&BTreeSet<MetricSeriesId>>,
    selected: &mut Vec<bool>,
) {
    selected.clear();
    let Some((first, last)) = blocks.first().zip(blocks.last()) else {
        return;
    };
    // Leaf descriptors are sorted by coarse ID. One seek to the first ID is
    // enough, and repeated IDs keep matching until the next series starts.
    let mut ids = ids.map(|ids| ids.range(first.id..=last.id).peekable());
    selected.extend(blocks.iter().map(|block| {
        if request
            .table_id
            .is_some_and(|table| block.id.table_id != table)
            || !matches_time(block.min, block.max, request)
        {
            return false;
        }
        ids.as_mut().is_none_or(|ids| {
            while ids.peek().is_some_and(|next| **next < block.id) {
                ids.next();
            }
            ids.peek().is_some_and(|next| **next == block.id)
        })
    }));
}

fn matches_time(min: i64, max: i64, request: &SamplesReadRequest) -> bool {
    request.start.is_none_or(|start| max >= start) && request.end.is_none_or(|end| min < end)
}

/// Bounds-only pruning. Selection itself is exact and decided by [`owns`].
fn matches(
    bounds: Bounds,
    request: &SamplesReadRequest,
    ids: Option<&BTreeSet<MetricSeriesId>>,
) -> bool {
    if !matches_time(bounds.min, bounds.max, request) {
        return false;
    }
    let mut first = bounds.first;
    let mut last = bounds.last;
    if let Some(table_id) = request.table_id {
        first = first.max(MetricSeriesId { table_id, tsid: 0 });
        last = last.min(MetricSeriesId {
            table_id,
            tsid: u64::MAX,
        });
    }
    first <= last
        && ids.is_none_or(|ids| {
            // A block belongs to one series. Only directory and page bounds can span IDs.
            if first == last {
                ids.contains(&first)
            } else {
                ids.range(first..=last).next().is_some()
            }
        })
}
/// Reuses validated immutable metadata; traversal remains local to each stream.
async fn load_metadata_page(
    cache: Option<&MetadataCache>,
    reader: &ObjectReader,
    part: MetadataPart,
    reference: &PageReference,
    depth: u32,
    areas: Areas,
    manifest: &Arc<Manifest>,
) -> Result<Arc<Page>> {
    let reader = reader.clone();
    let reference = *reference;
    let manifest = manifest.clone();
    metadata_cache::load(
        cache,
        MetadataIdentity::SamplesPage {
            part,
            reference,
            depth,
        },
        Page::retained_size,
        move || async move {
            if reference.payload.encoding != 1 {
                return Err(unsupported("sample metadata codec"));
            }
            let bytes = reader
                .read(reference.payload.offset..reference.payload.end()?)
                .await
                .context(OpenDalSnafu)?;
            Page::decode(
                &reference.payload.unpack(&bytes)?,
                &reference,
                depth,
                areas,
                &manifest,
            )
        },
    )
    .await
}
/// Reads a bounded number of small IPC group ranges together for sparse selections.
async fn prefetch_sparse_ipc_groups(
    reader: &ObjectReader,
    groups: &[metadata::Group],
    candidates: std::ops::Range<usize>,
    request: &SamplesReadRequest,
    ids: Option<&BTreeSet<MetricSeriesId>>,
    metrics: &mut ColumnarReadMetrics,
) -> Result<(VecDeque<(usize, bytes::Bytes)>, Option<MemoryReservation>)> {
    const MAX_GROUPS: usize = 16;
    const MAX_GROUP_BYTES: u64 = 32 * 1024;
    const MAX_TOTAL_BYTES: u64 = 256 * 1024;
    let mut selected = Vec::new();
    let mut ranges = Vec::new();
    let mut total = 0;
    for index in candidates {
        let group = &groups[index];
        if !matches(group.root.bounds, request, ids) {
            continue;
        }
        let end = group.root.payload.end()?;
        let len = end - group.start;
        if len > MAX_GROUP_BYTES || total + len > MAX_TOTAL_BYTES || ranges.len() == MAX_GROUPS {
            return Ok((VecDeque::new(), None));
        }
        selected.push(index);
        ranges.push(group.start..end);
        total += len;
    }
    if ranges.is_empty() {
        return Ok((VecDeque::new(), None));
    }
    let reservation = request
        .memory_pool
        .as_ref()
        .map(|pool| MemoryConsumer::new("ColumnarSparseIpcRanges").register(pool));
    if let Some(reservation) = &reservation
        && reservation.try_grow(2 * total as usize).is_err()
    {
        return Ok((VecDeque::new(), None));
    }
    let started = Instant::now();
    let lengths = ranges
        .iter()
        .map(|range| range.end - range.start)
        .collect::<Vec<_>>();
    let buffers = reader.fetch(ranges).await.context(OpenDalSnafu)?;
    require(
        buffers.len() == lengths.len()
            && buffers
                .iter()
                .zip(lengths)
                .all(|(bytes, len)| bytes.len() as u64 == len),
        "truncated sparse IPC group ranges",
    )?;
    metrics.add_elapsed("ipc_group_range_wall", started.elapsed());
    *metrics.counts.entry("ipc_group_read").or_default() += buffers.len() as u64;
    *metrics.counts.entry("payload_reads").or_default() += 1;
    *metrics
        .counts
        .entry("ipc_sparse_prefetch_windows")
        .or_default() += 1;
    *metrics.bytes.entry("ipc_group_read").or_default() += total;
    *metrics.bytes.entry("ipc_storage_fetched").or_default() += total;
    Ok((selected.into_iter().zip(buffers).collect(), reservation))
}

/// Keep column loads separate from metadata for future Mito cache integration.
fn load_column_chunk<'a>(
    bytes: Option<&'a bytes::Bytes>,
    column: &Column,
    decoder: &'a mut codec::PayloadDecoder,
    metrics: &mut ColumnarReadMetrics,
) -> Result<&'a [u8]> {
    let allowed = match column.role {
        1 => matches!(column.payload.encoding, 1 | 2),
        2 => matches!(
            column.payload.encoding,
            3 | 4 | super::PACKED_SEQUENCE_ENCODING
        ),
        3 => matches!(column.payload.encoding, 6 | 7),
        4 => matches!(
            column.payload.encoding,
            5 | histogram::ENCODING
                | super::LINEAR_FLOAT64_ENCODING
                | super::SHUFFLED_FLOAT64_ENCODING
        ),
        _ => false,
    };
    if !allowed {
        return Err(unsupported("samples column encoding"));
    }
    let bytes = bytes.ok_or_else(|| invalid("missing prefetched sample column"))?;
    if crate::metrics::sample_substage_metrics() && column.payload.compression != 0 {
        *metrics
            .counts
            .entry("dense_compressed_payloads")
            .or_default() += 1;
        *metrics
            .bytes
            .entry("dense_decompressed_payload")
            .or_default() += column.payload.decoded as u64;
        let _timer = metrics.timer("dense_payload_decompress");
        column.payload.unpack_with_decoder(bytes, decoder)
    } else {
        column.payload.unpack_with_decoder(bytes, decoder)
    }
}
#[cfg(feature = "test")]
fn decoded_float_cache() -> Option<&'static DecodedFloatCache> {
    static CACHE: std::sync::LazyLock<Option<DecodedFloatCache>> = std::sync::LazyLock::new(|| {
        std::env::var_os("MITO_BENCH_DECODED_FLOAT_CACHE")?;
        Some(
            moka::sync::Cache::builder()
                .max_capacity(64 * 1024 * 1024)
                .weigher(|_, values: &ScalarBuffer<f64>| {
                    (values.len() * size_of::<f64>() + 128) as u32
                })
                .build(),
        )
    });
    CACHE.as_ref()
}

#[cfg(feature = "test")]
type DecodedFloatCache = moka::sync::Cache<(MetadataPart, u64), ScalarBuffer<f64>>;

/// Reuse whole decoded physical payloads before applying query-dependent row bounds.
fn decoded_float_values(
    reader: &PartArea,
    column: &Column,
    metrics: &mut ColumnarReadMetrics,
    decode: impl FnOnce(&mut ColumnarReadMetrics) -> Result<ScalarBuffer<f64>>,
) -> Result<ScalarBuffer<f64>> {
    #[cfg(feature = "test")]
    if column.payload.compression != 0
        && let Some(cache) = decoded_float_cache()
        && let Some(part) = reader.sample_payload_part()
    {
        let key = (part, column.payload.offset);
        if let Some(values) = cache.get(&key) {
            *metrics
                .counts
                .entry("dense_decoded_float_cache_hit")
                .or_default() += 1;
            return Ok(values);
        }
        *metrics
            .counts
            .entry("dense_decoded_float_cache_miss")
            .or_default() += 1;
        let values = decode(metrics)?;
        cache.insert(key, values.clone());
        return Ok(values);
    }
    let _ = (reader, column);
    decode(metrics)
}

/// Fixed per-column charge `arrow` reports beyond the column's own data.
///
/// `Array::get_array_memory_size` is `size_of::<Self>()` plus the buffer capacities, and
/// `RecordBatch::get_array_memory_size` sums those with no other term. `BinaryArray` is the
/// widest array type this reader can build, so its struct size bounds every projected column.
const ARRAY_HEADER_BYTES: usize = std::mem::size_of::<BinaryArray>();
/// Granularity `arrow_buffer` rounds every buffer allocation up to, so each column can retain up
/// to this much more than the bytes it holds.
const BUFFER_ALIGNMENT: usize = 64;

#[cfg(test)]
std::thread_local! {
    /// Scratch buffers this thread has built. A stream must build one and empty it between
    /// blocks, which nothing outside that stream reveals, so tests count the allocations
    /// directly. Thread-local for the same reason as the codec's context counter: a
    /// current-thread runtime polls a stream on one thread.
    static SCRATCHES_BUILT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Test-only: scratch buffers this thread has built so far.
#[cfg(test)]
pub(crate) fn scratches_built() -> usize {
    SCRATCHES_BUILT.with(std::cell::Cell::get)
}

/// Per-stream scratch for decoding one block.
///
/// A block needs a handful of small containers. They keep their allocations across blocks, so a
/// stream builds them once instead of once per block; [`ReadScratch::release`] empties them
/// without giving the allocations back.
#[derive(Default)]
struct ReadScratch {
    /// Stored ranges of the columns this block decodes.
    ranges: Vec<std::ops::Range<u64>>,
    /// [`Self::ranges`] after bounded gap coalescing.
    merged: Vec<std::ops::Range<u64>>,
    /// This block's payload slices, keyed by their stored offset.
    buffers: HashMap<u64, bytes::Bytes>,
    borrow_prefetched_columns: bool,
    prefetch_boundary_columns: bool,
}

impl ReadScratch {
    /// Builds the one scratch a stream empties and reuses for every block it decodes. Reuse
    /// leaves no other trace outside the stream, so a test counts the constructions.
    fn for_stream() -> Self {
        #[cfg(test)]
        SCRATCHES_BUILT.with(|built| built.set(built.get() + 1));
        Self {
            borrow_prefetched_columns: cfg!(feature = "test")
                && std::env::var_os("MITO_BENCH_BORROW_PREFETCHED_COLUMNS").is_some(),
            prefetch_boundary_columns: cfg!(feature = "test")
                && std::env::var_os("MITO_BENCH_PREFETCH_BOUNDARY_COLUMNS").is_some(),
            ..Self::default()
        }
    }

    /// Empties every container and keeps the allocations for the next block.
    ///
    /// The payload slices are handed out before the batch is yielded, so they are dropped here
    /// rather than carried across the yield.
    fn release(&mut self) {
        self.ranges.clear();
        self.merged.clear();
        self.buffers.clear();
    }
}

fn timestamp_array(values: ScalarBuffer<i64>, unit: TimestampUnit) -> ArrayRef {
    match unit {
        TimestampUnit::Second => Arc::new(TimestampSecondArray::new(values, None)),
        TimestampUnit::Millisecond => Arc::new(TimestampMillisecondArray::new(values, None)),
        TimestampUnit::Microsecond => Arc::new(TimestampMicrosecondArray::new(values, None)),
        TimestampUnit::Nanosecond => Arc::new(TimestampNanosecondArray::new(values, None)),
    }
}
enum DecodedBlock {
    Arrow(RecordBatch),
    ScalarPut(ScalarPutBlock),
}

#[allow(clippy::too_many_arguments)]
async fn read_block(
    reader: &PartArea,
    block: &Block,
    manifest: &Manifest,
    request: &SamplesReadRequest,
    scalar_put_field: Option<u32>,
    buffers_consumer: Option<&MemoryConsumer>,
    projection: &[usize],
    field_ids: &HashSet<u32>,
    schema: SchemaRef,
    prefetched: &mut PrefetchedBlocks,
    scratch: &mut ReadScratch,
    decoder: &mut codec::PayloadDecoder,
    metrics: &mut ColumnarReadMetrics,
) -> Result<Option<(DecodedBlock, Option<MemoryReservation>)>> {
    let boundary = request.start.is_some_and(|start| start > block.min)
        || request.end.is_some_and(|end| end <= block.max);
    let needs_time = boundary || projection.contains(&2);
    let reservation = buffers_consumer
        .zip(request.memory_pool.as_ref())
        .map(|(consumer, pool)| consumer.clone_with_new_id().register(pool));
    let key_bytes =
        std::mem::size_of::<ExactSeriesKey>() + block.key.length as usize + BUFFER_ALIGNMENT;
    if !needs_time && projection.is_empty() {
        if let Some(reservation) = &reservation {
            reservation
                .try_grow(key_bytes)
                .context(crate::error::ScanMemoryExhaustedSnafu)?;
        }
        let options = RecordBatchOptions::new().with_row_count(Some(block.rows as usize));
        let batch = RecordBatch::try_new_with_options(schema, Vec::new(), &options)
            .context(NewRecordBatchSnafu)?;
        return Ok(Some((DecodedBlock::Arrow(batch), reservation)));
    }
    let columns: smallvec::SmallVec<[&Column; 8]> = block
        .columns
        .iter()
        .filter(|column| match column.role {
            1 => needs_time,
            2 => projection.contains(&3),
            3 => projection.contains(&4),
            4 => field_ids.contains(&column.id),
            _ => false,
        })
        .collect();
    // Stored buffers, decompression, typed values, selection, and Arrow output coexist.
    // Reserve before any payload I/O/allocation. The reservation survives the yield.
    scratch.ranges.clear();
    for column in &columns {
        scratch
            .ranges
            .push(column.payload.offset..column.payload.end()?);
    }
    merge_read_ranges_into(&scratch.ranges, &mut scratch.merged);
    let gap_bytes = scratch.merged.iter().map(|r| r.end - r.start).sum::<u64>()
        - scratch.ranges.iter().map(|r| r.end - r.start).sum::<u64>();
    // The block's exact key is returned with the batch, once per block rather than once per
    // row, so it costs one key regardless of how many rows the block holds. Time pruning
    // cannot add output rows, so no per-row term is needed for identity at all.
    let bytes = 2 * gap_bytes as usize
        + columns
            .iter()
            .map(|column| column.payload.stored as usize + column.payload.decoded as usize)
            .sum::<usize>()
        + block.rows as usize * (32 * (projection.len() + 1) + std::mem::size_of::<usize>())
        + key_bytes
        // Each projected column also retains one array header and one allocation rounded up to
        // the allocator's granularity, which the per-row bytes above do not cover. A block with
        // one row and an empty projection selects no payload column at all, so this is the only
        // term that keeps its array accounted for.
        + projection.len() * (ARRAY_HEADER_BYTES + BUFFER_ALIGNMENT)
        + columns.len() * 128;
    if let Some(reservation) = &reservation {
        let mut result = reservation.try_grow(bytes);
        if result.is_err() && !prefetched.buffers.is_empty() {
            release_read_ahead(prefetched, &mut scratch.buffers);
            result = reservation.try_grow(bytes);
        }
        result.context(crate::error::ScanMemoryExhaustedSnafu)?;
    }
    // A complete float block can read directly from the charged read-ahead
    // window. Boundary blocks and histograms keep their existing fallback.
    let borrow_prefetched = scratch.borrow_prefetched_columns
        && !boundary
        && !manifest.fields.iter().any(|field| field.is_histogram())
        && columns
            .iter()
            .all(|column| prefetched.get(column.payload.offset).is_some());
    if !borrow_prefetched {
        // The map keeps its allocation; the previous block's slices were already released.
        scratch.buffers.clear();
        for column in &columns {
            if let Some(bytes) = prefetched.get(column.payload.offset) {
                scratch.buffers.insert(column.payload.offset, bytes.clone());
            }
        }
        if boundary {
            fetch_columns(
                reader,
                &[&block.columns[0]],
                &mut scratch.buffers,
                reservation.as_ref(),
                None,
                metrics,
            )
            .await?;
        } else {
            fetch_columns(
                reader,
                &columns,
                &mut scratch.buffers,
                reservation.as_ref(),
                None,
                metrics,
            )
            .await?;
        }
    }
    let decode_started = Instant::now();
    let mut selected = 0..block.rows as usize;
    let mut times = None;
    if needs_time {
        let column_bytes = |offset| {
            if borrow_prefetched {
                prefetched.get(offset)
            } else {
                scratch.buffers.get(&offset)
            }
        };
        let column = &block.columns[0];
        let payload = load_column_chunk(
            column_bytes(column.payload.offset),
            column,
            decoder,
            metrics,
        )?;
        let values = {
            let _timer = crate::metrics::sample_substage_metrics()
                .then(|| metrics.timer("dense_timestamp_numbers"));
            codec::decode_numbers(payload, column.payload.encoding, block.rows as usize)
        }?;
        require(
            values.first().map(|v| *v as i64) == Some(block.min)
                && values.last().map(|v| *v as i64) == Some(block.max),
            "sample timestamp bounds mismatch",
        )?;
        // The number decoder has already checked timestamp order. Clip a contiguous
        // slice so all projected arrays can share their decoded buffers.
        if boundary {
            selected.start = request.start.map_or(0, |start| {
                values.partition_point(|&value| (value as i64) < start)
            });
            selected.end = request.end.map_or(values.len(), |end| {
                values.partition_point(|&value| (value as i64) < end)
            });
        }
        if selected.is_empty() {
            metrics.add_elapsed("columnar_decode", decode_started.elapsed());
            return Ok(None);
        }
        // Timestamp decode uses the bit patterns of signed values in a u64 vector.
        // Arrow can own that allocation directly with the same width and alignment.
        let len = values.len();
        times = Some(ScalarBuffer::<i64>::new(Buffer::from_vec(values), 0, len));
    }
    metrics.add_elapsed("columnar_decode", decode_started.elapsed());
    if boundary {
        let remaining: smallvec::SmallVec<[&Column; 8]> = columns
            .into_iter()
            .filter(|column| column.role != 1)
            .collect();
        if !scratch.prefetch_boundary_columns
            || remaining
                .iter()
                .any(|column| !scratch.buffers.contains_key(&column.payload.offset))
        {
            // A boundary can wait for additional payloads after decoding timestamps.
            // Release the context and oversized scratch before that wait.
            decoder.release();
            fetch_columns(
                reader,
                &remaining,
                &mut scratch.buffers,
                reservation.as_ref(),
                None,
                metrics,
            )
            .await?;
        }
    }
    let decode_started = Instant::now();
    if let Some(field) = scalar_put_field
        && block.columns[0].payload.encoding == 1
        && (block.max > block.min || block.rows == 1)
        && block.columns[1].payload.encoding == 3
        && block.columns[2].payload.encoding == 6
        && let Some(value) = block
            .columns
            .iter()
            .find(|column| column.role == 4 && column.id == field && column.nulls == 0)
    {
        let column_bytes = |offset| {
            if borrow_prefetched {
                prefetched.get(offset)
            } else {
                scratch.buffers.get(&offset)
            }
        };
        let operation = &block.columns[2];
        let operation = load_column_chunk(
            column_bytes(operation.payload.offset),
            operation,
            decoder,
            metrics,
        )?;
        require(
            operation.len() == 1 && operation[0] <= 1,
            "invalid constant sample operation",
        )?;
        if operation[0] == api::v1::OpType::Put as u8 {
            let sequence = &block.columns[1];
            let sequence = load_column_chunk(
                column_bytes(sequence.payload.offset),
                sequence,
                decoder,
                metrics,
            )?;
            let sequence = u64::from_le_bytes(
                sequence
                    .try_into()
                    .map_err(|_| invalid("invalid constant sample sequence"))?,
            );
            let rows = block.rows as usize;
            let values = decode_nonnull_float_column(
                reader,
                value,
                column_bytes(value.payload.offset),
                decoder,
                metrics,
                rows,
            )?;
            let time = times
                .as_ref()
                .ok_or_else(|| invalid("missing decoded sample time"))?;
            let block = ScalarPutBlock {
                time: time.slice(selected.start, selected.len()),
                values: values.slice(selected.start, selected.len()),
                sequence,
            };
            metrics.add_elapsed("columnar_decode", decode_started.elapsed());
            metrics.dense_blocks.scalar_put_blocks += 1;
            return Ok(Some((DecodedBlock::ScalarPut(block), reservation)));
        }
    }

    let mut output = Vec::with_capacity(projection.len());
    for (output_index, &index) in projection.iter().enumerate() {
        let column_bytes = |offset| {
            if borrow_prefetched {
                prefetched.get(offset)
            } else {
                scratch.buffers.get(&offset)
            }
        };
        let array: ArrayRef = if index == 0 {
            Arc::new(UInt32Array::from(vec![block.id.table_id; selected.len()]))
        } else if index == 1 {
            Arc::new(UInt64Array::from(vec![block.id.tsid; selected.len()]))
        } else {
            match index {
                2 => {
                    let values = times
                        .as_ref()
                        .ok_or_else(|| invalid("missing decoded sample time"))?;
                    timestamp_array(
                        values.slice(selected.start, selected.len()),
                        manifest.timestamp.unit,
                    )
                }
                3 => {
                    let column = &block.columns[1];
                    let payload = load_column_chunk(
                        column_bytes(column.payload.offset),
                        column,
                        decoder,
                        metrics,
                    )?;
                    let values = {
                        let _timer = crate::metrics::sample_substage_metrics()
                            .then(|| metrics.timer("dense_sequence_numbers"));
                        codec::decode_numbers(payload, column.payload.encoding, block.rows as usize)
                    }?;
                    // A fixed positive timestamp step cannot contain tied timestamps.
                    // Constant sequences are ordered even when timestamps tie.
                    if column.payload.encoding != 3
                        && (block.columns[0].payload.encoding != 1 || block.min == block.max)
                        && let Some(times) = &times
                    {
                        require(
                            (1..values.len())
                                .all(|i| times[i - 1] != times[i] || values[i - 1] >= values[i]),
                            "unordered sample sequences",
                        )?;
                    }
                    Arc::new(UInt64Array::new(
                        ScalarBuffer::from(values).slice(selected.start, selected.len()),
                        None,
                    ))
                }
                4 => {
                    let column = &block.columns[2];
                    let payload = load_column_chunk(
                        column_bytes(column.payload.offset),
                        column,
                        decoder,
                        metrics,
                    )?;
                    let values = {
                        let _timer = crate::metrics::sample_substage_metrics()
                            .then(|| metrics.timer("dense_operations"));
                        codec::decode_operation_array(
                            payload,
                            column.payload.encoding,
                            block.rows as usize,
                        )
                    }?;
                    Arc::new(values.slice(selected.start, selected.len()))
                }
                field => {
                    let field = manifest
                        .fields
                        .get(field - 5)
                        .ok_or_else(|| invalid("unknown sample field"))?;
                    let id = field.column_id;
                    let column = block.columns.iter().find(|c| c.role == 4 && c.id == id);
                    if field.is_histogram() {
                        let data_type = schema.field(output_index).data_type();
                        match column {
                            Some(column) => {
                                let mut bytes = load_column_chunk(
                                    scratch.buffers.get(&column.payload.offset),
                                    column,
                                    decoder,
                                    metrics,
                                )?;
                                // Decoded histograms outgrow their chunk by far more than the
                                // per-row terms reserved above, so their values are charged
                                // from the chunk's own counts before they are built.
                                if let Some(reservation) = &reservation {
                                    let decoded =
                                        histogram::decoded_bytes(bytes, block.rows as usize)?;
                                    if reservation.try_grow(decoded).is_err() {
                                        release_read_ahead(prefetched, &mut scratch.buffers);
                                        reservation
                                            .try_grow(decoded)
                                            .context(crate::error::ScanMemoryExhaustedSnafu)?;
                                        // The release replaced the slices `bytes` borrowed.
                                        bytes = load_column_chunk(
                                            scratch.buffers.get(&column.payload.offset),
                                            column,
                                            decoder,
                                            metrics,
                                        )?;
                                    }
                                }
                                let array: ArrayRef = Arc::new(histogram::decode(
                                    bytes,
                                    data_type,
                                    block.rows as usize,
                                    column.nulls,
                                )?);
                                if selected.len() == array.len() {
                                    array
                                } else {
                                    array.slice(selected.start, selected.len())
                                }
                            }
                            None => {
                                datatypes::arrow::array::new_null_array(data_type, selected.len())
                            }
                        }
                    } else if let Some(column) = column {
                        let rows = block.rows as usize;
                        if column.nulls == 0 {
                            let values = decode_nonnull_float_column(
                                reader,
                                column,
                                column_bytes(column.payload.offset),
                                decoder,
                                metrics,
                                rows,
                            )?;
                            Arc::new(Float64Array::new(
                                values.slice(selected.start, selected.len()),
                                None,
                            ))
                        } else {
                            let payload = load_column_chunk(
                                column_bytes(column.payload.offset),
                                column,
                                decoder,
                                metrics,
                            )?;
                            let values = {
                                let _timer = crate::metrics::sample_substage_metrics()
                                    .then(|| metrics.timer("dense_float_numbers"));
                                codec::decode_float(payload, rows, column.nulls)
                            }?;
                            Arc::new(Float64Array::from_iter(
                                values[selected.clone()]
                                    .iter()
                                    .map(|value| value.map(f64::from_bits)),
                            ))
                        }
                    } else {
                        Arc::new(Float64Array::from(vec![None::<f64>; selected.len()]))
                    }
                }
            }
        };
        output.push(array);
    }
    let batch = {
        let _timer =
            crate::metrics::sample_substage_metrics().then(|| metrics.timer("dense_arrow_batch"));
        RecordBatch::try_new_with_options(
            schema,
            output,
            &RecordBatchOptions::new().with_row_count(Some(selected.len())),
        )
        .context(NewRecordBatchSnafu)
    }?;
    metrics.add_elapsed("columnar_decode", decode_started.elapsed());
    Ok(Some((DecodedBlock::Arrow(batch), reservation)))
}

fn decode_nonnull_float_column(
    reader: &PartArea,
    column: &Column,
    bytes: Option<&bytes::Bytes>,
    decoder: &mut codec::PayloadDecoder,
    metrics: &mut ColumnarReadMetrics,
    rows: usize,
) -> Result<ScalarBuffer<f64>> {
    decoded_float_values(reader, column, metrics, |metrics| {
        let payload = load_column_chunk(bytes, column, decoder, metrics)?;
        let _timer =
            crate::metrics::sample_substage_metrics().then(|| metrics.timer("dense_float_numbers"));
        let values = match column.payload.encoding {
            super::LINEAR_FLOAT64_ENCODING => codec::decode_linear_float(payload, rows)?,
            super::SHUFFLED_FLOAT64_ENCODING => codec::decode_shuffled_float(payload, rows)?,
            _ => codec::decode_nonnull_float(payload, rows)?,
        };
        Ok(ScalarBuffer::new(Buffer::from_vec(values), 0, rows))
    })
}

/// Fetch selected ranges with bounded gap coalescing and shared-buffer slices.
/// The read window and scan reservation bound retained buffers;
/// OpenDAL bounds concurrency to 8.
async fn fetch_columns(
    reader: &PartArea,
    columns: &[&Column],
    buffers: &mut HashMap<u64, bytes::Bytes>,
    reservation: Option<&MemoryReservation>,
    page_charge: Option<&mut Option<Arc<MemoryReservation>>>,
    metrics: &mut ColumnarReadMetrics,
) -> Result<()> {
    let columns: Vec<_> = columns
        .iter()
        .copied()
        .filter(|c| !buffers.contains_key(&c.payload.offset))
        .collect();
    if columns.is_empty() {
        return Ok(());
    }
    let ranges = columns
        .iter()
        .map(|column| Ok(column.payload.offset..column.payload.end()?))
        .collect::<Result<Vec<_>>>()?;
    let fetched = fetch_ranges(reader, &ranges, reservation, page_charge, metrics).await?;
    for (column, bytes) in columns.iter().zip(fetched) {
        buffers.insert(column.payload.offset, bytes);
    }
    Ok(())
}

/// Fetches nearby ranges in bounded merged reads.
async fn fetch_ranges(
    reader: &PartArea,
    ranges: &[std::ops::Range<u64>],
    reservation: Option<&MemoryReservation>,
    page_charge: Option<&mut Option<Arc<MemoryReservation>>>,
    metrics: &mut ColumnarReadMetrics,
) -> Result<Vec<bytes::Bytes>> {
    *metrics.counts.entry("column_ranges").or_default() += ranges.len() as u64;
    *metrics.bytes.entry("requested").or_default() +=
        ranges.iter().map(|r| r.end - r.start).sum::<u64>();
    if ranges.is_empty() {
        return Ok(Vec::new());
    }

    // Count vector fetch calls on both paths. OpenDAL handles physical range coalescing.
    let started = Instant::now();
    let cached = if let Some(reservation) = reservation {
        // Charge aligned I/O to the existing key, block, or read-ahead consumer.
        // The worker keeps this part of the charge if the requesting stream is dropped.
        let charge = reader.page_fetch_bytes(ranges).and_then(|bytes| {
            reservation.try_grow(bytes).ok()?;
            Some(Arc::new(reservation.split(bytes)))
        });
        metrics.add_elapsed("columnar_payload_cache_reserve", started.elapsed());
        if let Some(charge) = charge {
            let lookup_started = Instant::now();
            let cached = reader.cached_ranges(ranges, Some(charge.clone())).await?;
            metrics.add_elapsed("columnar_payload_cache_read", lookup_started.elapsed());
            cached.map(|(buffers, stats)| {
                if let Some(page_charge) = page_charge {
                    // Pin the aligned pages until this read-ahead window drops all slices.
                    *page_charge = Some(charge);
                    return (buffers, stats);
                }
                // Retain only the requested bytes under the caller's original reservation.
                let copy_started = Instant::now();
                let buffers = buffers
                    .iter()
                    .map(|b| bytes::Bytes::copy_from_slice(b))
                    .collect();
                metrics.add_elapsed("columnar_payload_cache_copy", copy_started.elapsed());
                (buffers, stats)
            })
        } else {
            None
        }
    } else {
        let cached = reader.cached_ranges(ranges, None).await?;
        metrics.add_elapsed("columnar_payload_cache_read", started.elapsed());
        cached
    };
    if let Some((buffers, stats)) = cached {
        metrics.add_elapsed("columnar_payload_fetch_wall", started.elapsed());
        *metrics.counts.entry("payload_cache_misses").or_default() += stats.cache_miss as u64;
        *metrics.counts.entry("payload_reads").or_default() += u64::from(stats.loaded_bytes > 0);
        *metrics.counts.entry("payload_cache_hits").or_default() += stats.cache_hit as u64;
        *metrics.bytes.entry("fetched").or_default() += stats.loaded_bytes;
        return Ok(buffers);
    }

    // Merging is bounded by [`MAX_READ_BYTES`], and a requested range never exceeds that, so
    // every range lies inside exactly one merged read.
    let merged = merge_read_ranges(ranges);
    *metrics.counts.entry("payload_reads").or_default() += 1;
    let fetched = reader
        .reader
        .fetch(merged.clone())
        .await
        .context(OpenDalSnafu)?;
    metrics.add_elapsed("columnar_payload_fetch_wall", started.elapsed());
    *metrics.bytes.entry("fetched").or_default() +=
        fetched.iter().map(|bytes| bytes.len() as u64).sum::<u64>();
    split_fetched_ranges(ranges, &merged, fetched)
}

fn split_fetched_ranges(
    ranges: &[std::ops::Range<u64>],
    merged: &[std::ops::Range<u64>],
    fetched: Vec<bytes::Bytes>,
) -> Result<Vec<bytes::Bytes>> {
    require(
        fetched.len() == merged.len(),
        "sample fetch response count mismatch",
    )?;
    let mut result = Vec::with_capacity(ranges.len());
    let mut index = 0;
    for (range, bytes) in merged.iter().zip(fetched) {
        require(
            bytes.len() as u64 == range.end - range.start,
            "sample range length mismatch",
        )?;
        while let Some(requested) = ranges.get(index) {
            if requested.start >= range.end {
                break;
            }
            require(
                requested.start >= range.start && requested.end <= range.end,
                "sample range outside fetched range",
            )?;
            result.push(bytes.slice(
                (requested.start - range.start) as usize..(requested.end - range.start) as usize,
            ));
            index += 1;
        }
    }
    require(index == ranges.len(), "missing sample range response")?;
    Ok(result)
}

const MAX_READ_GAP: u64 = 4 * 1024;
const MAX_READ_BYTES: u64 = 256 * 1024;

/// Allows bounded over-read to amortize filesystem and scheduling costs.
fn can_merge_ranges(previous: &std::ops::Range<u64>, next: &std::ops::Range<u64>) -> bool {
    next.start
        .checked_sub(previous.end)
        .is_some_and(|gap| gap <= MAX_READ_GAP)
        && next
            .end
            .checked_sub(previous.start)
            .is_some_and(|bytes| bytes <= MAX_READ_BYTES)
}

fn merge_read_ranges(ranges: &[std::ops::Range<u64>]) -> Vec<std::ops::Range<u64>> {
    let mut merged = Vec::new();
    merge_read_ranges_into(ranges, &mut merged);
    merged
}

/// [`merge_read_ranges`] into a caller-owned buffer, so a stream coalesces into one allocation.
fn merge_read_ranges_into(ranges: &[std::ops::Range<u64>], merged: &mut Vec<std::ops::Range<u64>>) {
    merged.clear();
    for range in ranges {
        if let Some(previous) = merged.last_mut()
            && can_merge_ranges(previous, range)
        {
            previous.end = range.end;
        } else {
            merged.push(range.clone());
        }
    }
}

/// Drops the read-ahead window so a block that fits on its own can retry its reservation, and
/// keeps the next blocks from attempting the same window again.
///
/// A slice retains its whole shared fetch, whose charge leaves with the window, so the current
/// block's slices are copied out first. The block's own reservation already covers them.
fn release_read_ahead(prefetched: &mut PrefetchedBlocks, buffers: &mut HashMap<u64, bytes::Bytes>) {
    for (offset, bytes) in buffers.iter_mut() {
        if prefetched.get(*offset).is_some() {
            *bytes = bytes::Bytes::copy_from_slice(bytes);
        }
    }
    *prefetched = PrefetchedBlocks {
        end: prefetched.end,
        ..Default::default()
    };
}

/// A bounded read-ahead window. Byte slices retain the shared fetched allocation;
/// the reservation therefore lives until the whole window is replaced or cancelled.
#[derive(Default)]
struct PrefetchedBlocks {
    end: usize,
    buffers: Vec<(u64, bytes::Bytes)>,
    next: Cell<usize>,
    _reservation: Option<MemoryReservation>,
    _page_charge: Option<Arc<MemoryReservation>>,
}

impl PrefetchedBlocks {
    fn get(&self, offset: u64) -> Option<&bytes::Bytes> {
        let next = self.next.get();
        let index = if self
            .buffers
            .get(next)
            .is_some_and(|entry| entry.0 == offset)
        {
            next
        } else {
            self.buffers
                .binary_search_by_key(&offset, |entry| entry.0)
                .ok()?
        };
        self.next.set(index + 1);
        Some(&self.buffers[index].1)
    }
}

#[allow(clippy::too_many_arguments)]
async fn prefetch_blocks(
    reader: &PartArea,
    blocks: &[Block],
    selected: &[bool],
    start: usize,
    field_ids: &HashSet<u32>,
    request: &SamplesReadRequest,
    projection: &[usize],
    borrow_pages: bool,
    prefetch_boundary_columns: bool,
    metrics: &mut ColumnarReadMetrics,
) -> Result<PrefetchedBlocks> {
    const MAX_BLOCKS: usize = 128;
    let mut columns = Vec::new();
    let mut bytes = 0usize;
    let mut last_range: Option<std::ops::Range<u64>> = None;

    let mut end = start;
    for (block, selected) in blocks.iter().zip(selected).skip(start).take(MAX_BLOCKS) {
        if !selected {
            end += 1;
            continue;
        }
        let boundary = request.start.is_some_and(|t| t > block.min)
            || request.end.is_some_and(|t| t <= block.max);
        // Boundary values are only decoded after timestamp pruning. Prefetching
        // them speculatively can avoid a second read when a block overlaps.
        let first_column = columns.len();
        columns.extend(block.columns.iter().filter(|column| {
            if boundary && !prefetch_boundary_columns {
                return column.role == 1;
            }
            match column.role {
                1 => boundary || projection.contains(&2),
                2 => projection.contains(&3),
                3 => projection.contains(&4),
                4 => field_ids.contains(&column.id),
                _ => false,
            }
        }));
        let mut next_bytes = bytes;
        let mut next_range = last_range.clone();
        for column in &columns[first_column..] {
            let range = column.payload.offset..column.payload.end()?;
            if let Some(previous) = next_range.as_mut()
                && can_merge_ranges(previous, &range)
            {
                next_bytes += (range.end - previous.end) as usize;
                previous.end = range.end;
            } else {
                next_bytes += column.payload.stored as usize;
                next_range = Some(range);
            }
        }
        if next_bytes > MAX_READ_BYTES as usize {
            columns.truncate(first_column);
            break;
        }
        bytes = next_bytes;
        last_range = next_range;
        end += 1;
    }
    // A single oversized block uses the existing per-block reservation and read path.
    let end = end.max(start + 1);
    let reservation = request
        .memory_pool
        .as_ref()
        .map(|pool| MemoryConsumer::new("ColumnarSamplesPrefetch").register(pool));
    // Include aligned payload buffers in the optional read-ahead reservation.
    if let Some(reservation) = &reservation
        && reservation
            .try_grow(2 * bytes + columns.len() * 256)
            .is_err()
    {
        return Ok(PrefetchedBlocks {
            end,
            ..Default::default()
        });
    }
    let mut page_charge = None;
    let ranges = columns
        .iter()
        .map(|column| Ok(column.payload.offset..column.payload.end()?))
        .collect::<Result<Vec<_>>>()?;
    // A read-ahead window already bounds the byte budget. Send contiguous spans to
    // the cache and split them afterward so the cache does not visit every column.
    let mut adjacent = Vec::<std::ops::Range<u64>>::new();
    for range in &ranges {
        if let Some(previous) = adjacent.last_mut()
            && previous.end == range.start
            && range.end - previous.start <= MAX_READ_BYTES
        {
            previous.end = range.end;
        } else {
            adjacent.push(range.clone());
        }
    }
    let fetched = if adjacent.is_empty() {
        Vec::new()
    } else {
        let fetched = fetch_ranges(
            reader,
            &adjacent,
            reservation.as_ref(),
            borrow_pages.then_some(&mut page_charge),
            metrics,
        )
        .await?;
        if adjacent.len() == ranges.len() {
            fetched
        } else {
            *metrics.counts.entry("column_ranges").or_default() +=
                (ranges.len() - adjacent.len()) as u64;
            split_fetched_ranges(&ranges, &adjacent, fetched)?
        }
    };
    // A decoded leaf validates payloads in offset order across its blocks.
    // Filtering the leaf preserves that order for this read-ahead window.
    let buffers: Vec<_> = ranges
        .into_iter()
        .map(|range| range.start)
        .zip(fetched)
        .collect();
    debug_assert!(buffers.windows(2).all(|pair| pair[0].0 < pair[1].0));
    Ok(PrefetchedBlocks {
        end,
        buffers,
        next: Cell::default(),
        _reservation: reservation,
        _page_charge: page_charge,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_coalesced_sample_ranges() {
        let fetched = vec![
            bytes::Bytes::from_static(b"abcdefgh"),
            bytes::Bytes::from_static(b"xyz"),
        ];
        let ranges = [10..11, 11..14, 14..18, 40..43];
        let merged = [10..18, 40..43];
        let columns = split_fetched_ranges(&ranges, &merged, fetched.clone()).unwrap();
        assert_eq!(
            columns
                .iter()
                .map(|bytes| bytes.as_ref())
                .collect::<Vec<_>>(),
            vec![&b"a"[..], &b"bcd"[..], &b"efgh"[..], &b"xyz"[..]],
        );
        assert!(split_fetched_ranges(&ranges, &merged, fetched[..1].to_vec()).is_err());
        assert!(split_fetched_ranges(&[10..19], &merged, fetched).is_err());
    }

    #[test]
    fn prefetched_offsets_allow_skips_and_revisits() {
        let window = PrefetchedBlocks {
            buffers: vec![
                (13, bytes::Bytes::from_static(b"a")),
                (21, bytes::Bytes::from_static(b"b")),
                (34, bytes::Bytes::from_static(b"c")),
            ],
            ..Default::default()
        };
        assert_eq!(window.get(13).unwrap().as_ref(), b"a");
        assert!(window.get(22).is_none());
        assert_eq!(window.get(34).unwrap().as_ref(), b"c");
        assert_eq!(window.get(21).unwrap().as_ref(), b"b");
        assert_eq!(window.get(34).unwrap().as_ref(), b"c");
        assert!(window.get(35).is_none());
    }

    #[test]
    fn canonical_sample_key_reuses_selected_bytes_without_matching_collisions() {
        use crate::series_index::format::ExactSeriesSelection;

        let id = MetricSeriesId {
            table_id: 1,
            tsid: 7,
        };
        let make_key =
            |bytes| ExactSeriesKey::from_ipc_directory(id, bytes::Bytes::copy_from_slice(bytes));
        let selected = make_key(b"selected");
        let stored = make_key(b"selected");
        let collision = make_key(b"collision");
        assert!(!std::ptr::eq(selected.bytes(), stored.bytes()));
        let request = SamplesReadRequest {
            keys: Some(Arc::new(ExactSeriesSelection::from(BTreeSet::from([
                selected.clone(),
            ])))),
            ..Default::default()
        };
        assert!(std::ptr::eq(
            selected_key(&stored, &request, true).unwrap().bytes(),
            selected.bytes(),
        ));
        assert!(std::ptr::eq(
            selected_key(&stored, &request, false).unwrap().bytes(),
            stored.bytes(),
        ));
        assert!(selected_key(&collision, &request, true).is_none());
        assert!(selected_key(&collision, &request, false).is_none());
    }

    #[test]
    fn block_key_decode_reuses_only_exact_matches() {
        use store_api::codec::PrimaryKeyEncoding;

        use crate::test_util::sst_util::{
            new_sparse_primary_key, sst_region_metadata_with_encoding,
        };

        let metadata = sst_region_metadata_with_encoding(PrimaryKeyEncoding::Sparse);
        let mut offsets = mito_codec::row_converter::SparseOffsetsCache::new();
        let selected = new_sparse_primary_key(&["host-020078", "z"], &metadata, 1, 7);
        let collision = new_sparse_primary_key(&["host-029838", "z"], &metadata, 1, 7);
        let selected = ExactSeriesKey::from_sparse_key(&selected, &mut offsets).unwrap();
        let selection = ExactSeriesSelection::from(BTreeSet::from([selected.clone()]));
        let mut block = Block {
            id: selected.id(),
            key: metadata::KeyRef {
                offset: 0,
                length: selected.bytes().len() as u32,
            },
            min: 0,
            max: 0,
            ordinal: 0,
            rows: 1,
            columns: Vec::new(),
        };
        let stored = selected.bytes().to_vec();
        let reused =
            decode_block_key(&block, &stored, &mut offsets, false, Some(&selection)).unwrap();
        assert!(std::ptr::eq(reused.bytes(), selected.bytes()));

        block.key.length = collision.len() as u32;
        let partner =
            decode_block_key(&block, &collision, &mut offsets, false, Some(&selection)).unwrap();
        assert_eq!(partner.bytes(), collision);
        assert_eq!(partner.id(), selected.id());

        block.key.length = stored.len() as u32;
        block.id.tsid += 1;
        assert!(decode_block_key(&block, &stored, &mut offsets, false, Some(&selection)).is_err());
    }

    #[test]
    fn coalesces_bounded_gaps_and_caps_reads() {
        assert_eq!(vec![0..24], merge_read_ranges(&[0..4, 4..8, 8..12, 20..24]));
        assert!(merge_read_ranges(&[]).is_empty());
        assert_eq!(vec![0..8], merge_read_ranges(&[0..4, 5..8]));
        assert_eq!(
            vec![0..4, 8192..8200],
            merge_read_ranges(&[0..4, 8192..8200])
        );
        assert_eq!(
            vec![0..MAX_READ_BYTES, MAX_READ_BYTES..MAX_READ_BYTES + 1],
            merge_read_ranges(&[0..MAX_READ_BYTES, MAX_READ_BYTES..MAX_READ_BYTES + 1])
        );
    }

    #[test]
    fn coalescing_reuses_the_caller_buffer() {
        let ranges = [0..4, 4..8, 100..104];
        // A buffer left full by a previous block must not leak into the next result.
        let mut merged = vec![0..1, 20..24, 60..64];
        merge_read_ranges_into(&ranges, &mut merged);
        assert_eq!(merge_read_ranges(&ranges), merged);
    }

    #[test]
    fn scratch_release_drops_contents_and_keeps_allocations() {
        let mut scratch = ReadScratch::default();
        scratch.ranges.push(0..4);
        scratch.merged.push(0..8);
        scratch
            .buffers
            .insert(0, bytes::Bytes::from_static(b"payload"));
        let ranges = scratch.ranges.capacity();
        let merged = scratch.merged.capacity();
        let buffers = scratch.buffers.capacity();

        scratch.release();

        assert!(scratch.ranges.is_empty() && scratch.ranges.capacity() == ranges);
        assert!(scratch.merged.is_empty() && scratch.merged.capacity() == merged);
        assert!(scratch.buffers.is_empty() && scratch.buffers.capacity() == buffers);
    }
}
