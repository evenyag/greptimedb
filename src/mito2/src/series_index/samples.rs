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

//! Narthex samples files. Wire contract: `docs/formats/mito-samples.md`.

pub(crate) mod bulk;
mod codec;
mod histogram;
mod ipc_pages;
#[cfg(feature = "test")]
pub(crate) use ipc_pages::BENCH_SEPARATE_RANGES;
mod key_pages;
mod metadata;
#[cfg(test)]
pub(crate) use histogram::tests::{TestHistogram, histogram_array};
pub(crate) use metadata::PageReference;
pub(crate) mod reader;
#[cfg(test)]
mod tests;
pub(crate) mod writer;

use std::collections::HashSet;
use std::sync::Arc;

use common_query::native_histogram::{is_native_histogram_value_type, native_histogram_value_type};
use datatypes::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datatypes::data_type::DataType as _;
use object_store::ObjectStore;
use serde::{Deserialize, Serialize};
use store_api::metadata::RegionMetadataRef;
use store_api::storage::FileId;

use crate::error::Result;
use crate::series_index::artifact::ArtifactFormat;
use crate::series_index::columnar::{invalid, require, unsupported};
use crate::series_index::format::FormatWriter;
use crate::series_index::identity::IdentityEncoding;
use crate::series_index::{MetricSeriesId, TABLE_ID_COLUMN, TSID_COLUMN};
use crate::sst::location;

/// Reject unsupported narthex schemas before accepting mutations that cannot flush.
pub(crate) fn validate_narthex_metadata(
    metadata: &store_api::metadata::RegionMetadata,
) -> Result<()> {
    crate::series_index::writer::validate_metadata(metadata)?;
    require(
        matches!(
            metadata
                .time_index_column()
                .column_schema
                .data_type
                .as_arrow_type(),
            DataType::Timestamp(_, None)
        ),
        "narthex samples require a timestamp time index",
    )?;
    for column in metadata.field_columns() {
        require(
            ValueColumn::new(column).is_ok() && column.column_schema.is_nullable(),
            "Narthex samples require nullable Float64 or native histogram fields",
        )?;
    }
    Ok(())
}

/// Rejects native histogram samples a Narthex region could not store, before the write is
/// accepted: every sample must fit one samples chunk on its own.
pub(crate) fn check_histogram_rows(
    metadata: &store_api::metadata::RegionMetadata,
    rows: &api::v1::Rows,
) -> Result<()> {
    use api::v1::value::ValueData;

    for (index, column) in rows.schema.iter().enumerate() {
        if !metadata
            .column_by_name(&column.column_name)
            .is_some_and(|c| is_native_histogram_value_type(&c.column_schema.data_type))
        {
            continue;
        }
        for row in &rows.rows {
            let Some(ValueData::StructValue(value)) =
                row.values.get(index).and_then(|v| v.value_data.as_ref())
            else {
                continue;
            };
            let list_items = value
                .items
                .iter()
                .map(|item| match &item.value_data {
                    Some(ValueData::ListValue(list)) => list.items.len(),
                    _ => 0,
                })
                .sum();
            histogram::check_sample_size(value.items.len(), list_items)?;
        }
    }
    Ok(())
}

/// [`check_histogram_rows`] for a bulk write batch.
pub(crate) fn check_histogram_batch(
    batch: &datatypes::arrow::record_batch::RecordBatch,
) -> Result<()> {
    use datatypes::arrow::array::AsArray;

    batch
        .columns()
        .iter()
        .filter_map(|column| column.as_struct_opt())
        .try_for_each(histogram::check_array_sample_sizes)
}

const VERSION: u32 = 1;
const KEY_PAGES_VERSION: u32 = 2;
const RAW_KEYS_VERSION: u32 = 3;
const PAGED_RAW_KEYS_VERSION: u32 = 4;
const IPC_PAGES_VERSION: u32 = 5;
const IPC_TAIL_VERSION: u32 = 6;

#[cfg(feature = "test")]
pub(crate) fn bench_part_tail(part: &[u8], descriptor: &[u8]) -> Result<(Vec<u8>, u64)> {
    let footer_start = part
        .len()
        .checked_sub(metadata::FOOTER_SIZE as usize)
        .ok_or_else(|| invalid("truncated V5 part"))?;
    let footer = metadata::DirectoryFooter::decode(&part[footer_start..])?;
    let index_start = footer_start
        .checked_sub(footer.length as usize)
        .ok_or_else(|| invalid("truncated V5 index"))?;
    let index = &part[index_start..footer_start];
    footer.validate_index(index)?;
    let groups = metadata::decode_groups(index, index_start as u64)?;
    let tail = metadata::encode_part_tail(&groups, descriptor);
    let (decoded_index, decoded_descriptor) = metadata::decode_part_tail(&tail)?;
    require(
        decoded_index == index && decoded_descriptor == descriptor,
        "part tail round-trip mismatch",
    )?;
    let mut candidate = part[..index_start].to_vec();
    candidate.extend_from_slice(&tail);
    Ok((candidate, tail.len() as u64))
}

#[cfg(feature = "test")]
pub(crate) async fn bench_load_part_tail(
    store: &ObjectStore,
    path: &str,
    part_size: u64,
    tail_size: u64,
) -> Result<usize> {
    use snafu::ResultExt;

    use crate::cache::columnar::ObjectReader;
    use crate::cache::file_cache::FileType;
    use crate::error::OpenDalSnafu;

    let index_start = part_size
        .checked_sub(tail_size)
        .filter(|&start| start >= metadata::HEADER_SIZE)
        .ok_or_else(|| invalid("sample metadata tail outside part"))?;
    let reader = ObjectReader::open(
        None,
        None,
        FileType::Samples(Some(0)),
        store,
        path,
        part_size,
    )
    .await?;
    let bytes = reader
        .read(index_start..part_size)
        .await
        .context(OpenDalSnafu)?;
    let (directory, descriptor) = metadata::decode_part_tail(&bytes)?;
    let manifest: Manifest = serde_json::from_slice(descriptor)
        .map_err(|error| invalid(format!("invalid sample tail descriptor: {error}")))?;
    manifest.validate_schema()?;
    let groups = metadata::decode_groups(directory, index_start)?;
    let [part] = manifest.files.as_slice() else {
        return Err(invalid("expected a single-part tail fixture"));
    };
    require(
        Part::from_groups(0, part.file_size, &groups)? == *part,
        "sample tail part inventory mismatch",
    )?;
    std::hint::black_box(manifest.schema());
    Ok(groups.len())
}

fn paged_keys(version: u32) -> bool {
    matches!(version, KEY_PAGES_VERSION | PAGED_RAW_KEYS_VERSION)
}

fn checksummed_keys(version: u32) -> bool {
    matches!(version, VERSION | KEY_PAGES_VERSION)
}
const MANIFEST_LIMIT: usize = 64 * 1024 * 1024;
const MAX_ROWS: usize = 8192;
const MAX_FIELDS: usize = 1024;
const BLOCK_BYTES: usize = 256 * 1024;
const SEQUENCE: &str = "__sequence";
const OPERATION: &str = "__op_type";
/// Output column naming the exact series key that owns each returned sample row.
const PRIMARY_KEY: &str = store_api::storage::consts::PRIMARY_KEY_COLUMN_NAME;

/// Internal packing knobs; the backend is disabled unless selected explicitly.
#[derive(Debug, Clone)]
pub(crate) struct ColumnarSamplesFormat {
    pub(crate) block_rows: usize,
    pub(crate) part_bytes: u64,
    pub(crate) metadata_bytes: usize,
    pub(crate) page_bytes: usize,
    pub(crate) root_capacity: usize,
    pub(crate) compress_keys: bool,
    // Some(compress_samples) selects IPC pages. None selects per-series blocks.
    pub(crate) ipc_samples: Option<bool>,
    pub(crate) inline_ipc_tail: bool,
}
impl Default for ColumnarSamplesFormat {
    fn default() -> Self {
        Self {
            block_rows: MAX_ROWS,
            part_bytes: 512 * 1024 * 1024,
            metadata_bytes: 4 * 1024 * 1024,
            page_bytes: metadata::PAGE_LIMIT,
            root_capacity: metadata::ROOT_CAPACITY,
            compress_keys: false,
            ipc_samples: None,
            inline_ipc_tail: false,
        }
    }
}
impl ColumnarSamplesFormat {
    pub(crate) fn writer(
        &self,
        metadata: RegionMetadataRef,
        store: ObjectStore,
        prefix: &str,
        source_file_id: FileId,
        generation: FileId,
    ) -> Result<Box<dyn FormatWriter>> {
        Ok(Box::new(writer::SamplesWriter::new(
            self.clone(),
            metadata,
            store,
            prefix,
            source_file_id,
            generation,
        )?))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TimestampColumn {
    column_id: u32,
    name: String,
    unit: TimestampUnit,
}
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum TimestampUnit {
    Second,
    Millisecond,
    Microsecond,
    Nanosecond,
}
impl TimestampUnit {
    fn arrow(self) -> TimeUnit {
        match self {
            Self::Second => TimeUnit::Second,
            Self::Millisecond => TimeUnit::Millisecond,
            Self::Microsecond => TimeUnit::Microsecond,
            Self::Nanosecond => TimeUnit::Nanosecond,
        }
    }
    fn from_arrow(unit: &TimeUnit) -> Self {
        match unit {
            TimeUnit::Second => Self::Second,
            TimeUnit::Millisecond => Self::Millisecond,
            TimeUnit::Microsecond => Self::Microsecond,
            TimeUnit::Nanosecond => Self::Nanosecond,
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ValueColumn {
    column_id: u32,
    name: String,
    #[serde(rename = "type")]
    data_type: String,
    nullable: bool,
}
const FLOAT64_TYPE: &str = "float64";
const NATIVE_HISTOGRAM_TYPE: &str = "native_histogram";
/// Sample column encoding ID of a nullable Float64 field.
const FLOAT64_ENCODING: u16 = 5;
/// Encoding of a null-free Float64 integral progression.
const LINEAR_FLOAT64_ENCODING: u16 = 9;
const PACKED_SEQUENCE_ENCODING: u16 = 10;
/// Null-free Float64 stored as eight byte planes.
const SHUFFLED_FLOAT64_ENCODING: u16 = 11;
impl ValueColumn {
    fn new(column: &store_api::metadata::ColumnMetadata) -> Result<Self> {
        let data_type = &column.column_schema.data_type;
        let data_type = if data_type.as_arrow_type() == DataType::Float64 {
            FLOAT64_TYPE
        } else if is_native_histogram_value_type(data_type) {
            NATIVE_HISTOGRAM_TYPE
        } else {
            return Err(invalid(
                "samples support only Float64 and native histogram fields",
            ));
        };
        Ok(Self {
            column_id: column.column_id,
            name: column.column_schema.name.clone(),
            data_type: data_type.to_string(),
            nullable: true,
        })
    }

    fn is_histogram(&self) -> bool {
        self.data_type == NATIVE_HISTOGRAM_TYPE
    }

    /// The only column encoding a chunk of this field may carry.
    fn encoding(&self) -> Result<u16> {
        match self.data_type.as_str() {
            FLOAT64_TYPE => Ok(FLOAT64_ENCODING),
            NATIVE_HISTOGRAM_TYPE => Ok(histogram::ENCODING),
            _ => Err(invalid("unsupported samples field type")),
        }
    }

    fn arrow_type(&self) -> DataType {
        if self.is_histogram() {
            native_histogram_value_type().as_arrow_type()
        } else {
            DataType::Float64
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Part {
    part_id: u32,
    file_size: u64,
    num_rows: u64,
    num_blocks: u64,
    first: MetricSeriesId,
    last: MetricSeriesId,
    min_timestamp: i64,
    max_timestamp: i64,
}
impl Part {
    fn from_groups(part_id: u32, file_size: u64, groups: &[metadata::Group]) -> Result<Self> {
        let mut bounds = groups
            .first()
            .ok_or_else(|| invalid("empty sample part"))?
            .root
            .bounds;
        let mut rows = 0u64;
        let mut blocks = 0u64;
        for group in groups {
            bounds.extend(group.root.bounds);
            rows = rows
                .checked_add(group.rows)
                .ok_or_else(|| invalid("sample part row count overflow"))?;
            blocks = blocks
                .checked_add(group.blocks)
                .ok_or_else(|| invalid("sample part block count overflow"))?;
        }
        Ok(Self {
            part_id,
            file_size,
            num_rows: rows,
            num_blocks: blocks,
            first: bounds.first,
            last: bounds.last,
            min_timestamp: bounds.min,
            max_timestamp: bounds.max,
        })
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Manifest {
    /// Resolved from the owning file, not persisted in the codec manifest.
    #[serde(skip)]
    prefix: String,
    format: ArtifactFormat,
    version: u32,
    /// Mandatory discriminator; see [`IdentityEncoding`]. Never defaulted on read.
    identity_encoding: IdentityEncoding,
    region_id: u64,
    source_file_id: FileId,
    generation: FileId,
    timestamp: TimestampColumn,
    fields: Vec<ValueColumn>,
    files: Vec<Part>,
}
impl Manifest {
    fn retained_size(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.prefix.capacity()
            + self.timestamp.name.capacity()
            + self.files.capacity() * std::mem::size_of::<Part>()
            + self.fields.capacity() * std::mem::size_of::<ValueColumn>()
            + self
                .fields
                .iter()
                .map(|field| field.name.capacity() + field.data_type.capacity())
                .sum::<usize>()
    }

    fn path(&self) -> String {
        location::narthex_manifest_path(&self.prefix)
    }
    fn part_path(&self, id: u32) -> String {
        format!("{}part-{id}.samples", self.prefix)
    }
    fn validate_schema(&self) -> Result<()> {
        require(
            (1..=MAX_FIELDS).contains(&self.fields.len()),
            "invalid samples field count",
        )?;
        let mut names = HashSet::from([
            TABLE_ID_COLUMN,
            TSID_COLUMN,
            SEQUENCE,
            OPERATION,
            PRIMARY_KEY,
        ]);
        require(
            names.insert(&self.timestamp.name),
            "duplicate samples timestamp name",
        )?;
        let mut ids = HashSet::from([self.timestamp.column_id]);
        for field in &self.fields {
            require(
                field.encoding().is_ok() && field.nullable,
                "unsupported samples field type/nullability",
            )?;
            require(
                names.insert(&field.name) && ids.insert(field.column_id),
                "duplicate samples field name/id",
            )?;
        }
        Ok(())
    }
    fn schema(&self) -> SchemaRef {
        let mut fields = vec![
            Field::new(TABLE_ID_COLUMN, DataType::UInt32, false),
            Field::new(TSID_COLUMN, DataType::UInt64, false),
            crate::sst::with_field_id(
                Field::new(
                    &self.timestamp.name,
                    DataType::Timestamp(self.timestamp.unit.arrow(), None),
                    false,
                ),
                self.timestamp.column_id,
            ),
            Field::new(SEQUENCE, DataType::UInt64, false),
            Field::new(OPERATION, DataType::UInt8, false),
        ];
        fields.extend(self.fields.iter().map(|f| {
            crate::sst::with_field_id(Field::new(&f.name, f.arrow_type(), true), f.column_id)
        }));
        // Appended after the data fields so stored row indices stay stable. The column is the
        // artifact's exact-identity marker: readers attribute every row of a batch by the key
        // they return with it and never project this column.
        fields.push(Field::new(PRIMARY_KEY, DataType::Binary, false));
        Arc::new(Schema::new(fields))
    }

    /// Index of the exact series key column in [`Self::schema`].
    fn primary_key_index(&self) -> usize {
        5 + self.fields.len()
    }
}

fn valid_rows(rows: usize, fields: usize) -> bool {
    (1..=MAX_ROWS).contains(&rows)
        && (1..=MAX_FIELDS).contains(&fields)
        && rows * (17 + 8 * fields) + fields * rows.div_ceil(8) <= BLOCK_BYTES
}
