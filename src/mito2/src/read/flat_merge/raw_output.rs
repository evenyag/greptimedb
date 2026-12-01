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

use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};

use super::{Arc, Array, MergeAlgo, Result, ResultExt, TryStreamExt, try_stream};
use crate::error::ScanMemoryExhaustedSnafu;

pub(crate) type RawInputStream = futures::stream::BoxStream<'static, Result<RawInput>>;

pub(crate) enum RawInput {
    Flat(super::RecordBatch),
    Dense {
        batch: super::RecordBatch,
        key: Buffer,
        /// Sample value, time, sequence and operation slots in the projection.
        columns: [usize; 4],
    },
}

impl RawInput {
    pub(crate) fn into_flat(self) -> Result<super::RecordBatch> {
        match self {
            Self::Flat(batch) => Ok(batch),
            Self::Dense { .. } => super::InvalidRecordBatchSnafu {
                reason: "typed samples require raw merge output".to_string(),
            }
            .fail(),
        }
    }

    fn batch(&self) -> &super::RecordBatch {
        match self {
            Self::Flat(batch) | Self::Dense { batch, .. } => batch,
        }
    }

    fn columns(&self) -> [usize; 4] {
        match self {
            Self::Flat(_) => [0, 1, 3, 4],
            Self::Dense { columns, .. } => *columns,
        }
    }

    fn sort_columns(&self) -> Result<super::SortColumns> {
        match self {
            Self::Flat(batch) => super::SortColumns::try_new(batch),
            Self::Dense {
                batch,
                key,
                columns,
            } => {
                let (timestamp, _) = super::timestamp_array_to_primitive(batch.column(columns[1]))
                    .ok_or_else(|| {
                        super::InvalidRecordBatchSnafu {
                            reason: "invalid prepared sample timestamp".to_string(),
                        }
                        .build()
                    })?;
                let sequence = batch
                    .column(columns[2])
                    .as_any()
                    .downcast_ref::<super::UInt64Array>()
                    .ok_or_else(|| {
                        super::InvalidRecordBatchSnafu {
                            reason: "invalid prepared sample sequence".to_string(),
                        }
                        .build()
                    })?
                    .clone();
                Ok(super::SortColumns {
                    keys: super::SortKeys::Uniform(key.clone()),
                    timestamp,
                    sequence,
                    #[cfg(test)]
                    primary_key_lookups: super::Cell::new(0),
                })
            }
        }
    }
}

type RawNode = super::GenericNode<RawInputStream>;

async fn advance(node: &mut RawNode) -> Result<Option<RawInput>> {
    node.cursor = None;
    while let Some(page) = node.iter.try_next().await? {
        if page.batch().num_rows() != 0 {
            node.cursor = Some(super::RowCursor::new(page.sort_columns()?));
            return Ok(Some(page));
        }
    }
    Ok(None)
}

/// Prototype output for a prepared single-float LastRow scan. It reuses the flat
/// merge winner tree and range selection and emits the surviving typed rows.
pub(crate) fn merge_raw_float(
    inputs: Vec<RawInputStream>,
    batch_size: usize,
    pool: Arc<dyn MemoryPool>,
) -> futures::stream::BoxStream<'static, Result<datatypes::series::raw::RawSeriesChunk>> {
    use datatypes::arrow::array::{Float64Array, TimestampMillisecondArray, UInt8Array};

    Box::pin(try_stream! {
        let chunks = MemoryConsumer::new("PreparedRawMergeOutput").register(&pool);
        let output_bytes = batch_size.saturating_mul(
            size_of::<i64>() + size_of::<Option<f64>>() + size_of::<f64>() + 1,
        );
        chunks.try_grow(output_bytes).context(ScanMemoryExhaustedSnafu)?;
        let key_charge = MemoryConsumer::new("PreparedRawMergeKey").register(&pool);
        let mut pages: Vec<_> = (0..inputs.len()).map(|_| None).collect();
        let mut nodes = Vec::with_capacity(inputs.len());
        for (node_index, iter) in inputs.into_iter().enumerate() {
            let mut node = RawNode { node_index, iter, cursor: None };
            let batch = advance(&mut node).await?;
            if batch.is_some() {
                pages[node_index] = batch;
                nodes.push(node);
            }
        }
        let mut algo = MergeAlgo::new(nodes);
        let mut output = RawFloatOutput::new(batch_size);
        while algo.has_rows() {
            let disjoint = algo.can_fetch_batch()
                || (algo.hot.peek().is_some_and(|node| node.current_cursor().offset == 0)
                    && algo.can_fetch_disjoint_batch());
            let (winner, second) = algo.hot.winner_and_second_best();
            let winner = winner.unwrap();
            let cursor = winner.current_cursor();
            let remain = cursor.columns.num_rows() - cursor.offset;
            let mut retry_at = cursor.next_run_probe;
            let count = if disjoint {
                remain
            } else if cursor.offset >= retry_at {
                let count = cursor.preceding_rows(second.unwrap().current_cursor(), batch_size);
                if count == 0 {
                    retry_at = cursor.offset.saturating_add(16);
                }
                count.max(1)
            } else {
                1
            };
            let start = cursor.offset;
            let source_id = winner.node_index;
            let page = pages[source_id].as_ref().unwrap();
            let [value_column, time_column, _, operation_column] = page.columns();
            let batch = page.batch();
            let value = batch.column(value_column).as_any().downcast_ref::<Float64Array>().unwrap();
            let time = batch.column(time_column).as_any()
                .downcast_ref::<TimestampMillisecondArray>().unwrap();
            let operation = batch.column(operation_column).as_any()
                .downcast_ref::<UInt8Array>().unwrap();
            let mut row = start;
            while row < start + count {
                let (key, end) = cursor.columns.keys.run(row, start + count);
                if output.key.as_ref() != Some(&key) {
                    if let Some(chunk) = output.emit(true) {
                        yield chunk;
                    }
                    output.key = None;
                    key_charge.free();
                    key_charge.try_grow(key.capacity()).context(ScanMemoryExhaustedSnafu)?;
                    output.key = Some(key);
                    output.last_timestamp = None;
                }
                for current in row..end {
                    let timestamp = time.value(current);
                    if output.last_timestamp == Some(timestamp) {
                        continue;
                    }
                    output.last_timestamp = Some(timestamp);
                    if operation.value(current) != api::v1::OpType::Put as u8 {
                        continue;
                    }
                    if output.timestamps.len() == batch_size {
                        if let Some(chunk) = output.emit(false) {
                            yield chunk;
                        }
                    }
                    output.timestamps.push(timestamp);
                    output.values.push(value.is_valid(current).then(|| value.value(current)));
                }
                row = end;
            }
            if count == remain {
                let mut node = algo.pop_hot_for_batch_transition().unwrap();
                pages[source_id] = None;
                node.cursor = None;
                pages[source_id] = advance(&mut node).await?;
                algo.reheap_after_batch_transition(node);
            } else {
                let cursor = algo.hottest_mut().unwrap().cursor.as_mut().unwrap();
                cursor.offset += count;
                cursor.next_run_probe = retry_at;
                cursor.primary_key_range = cursor.columns.primary_key_range_at(cursor.offset);
                algo.repair_hot_root();
            }
        }
        if let Some(chunk) = output.emit(true) {
            yield chunk;
        }
    })
}

use datatypes::arrow::{
    array::Float64Array,
    buffer::{Buffer, ScalarBuffer},
};
use datatypes::series::{
    raw::{RawSeriesChunk, RawTimestamps},
    samples::{Samples, SeriesFields},
};

/// Latches LastRow visibility before dropping the operation and sequence columns.
/// Input is sorted by (exact key, timestamp, descending sequence).
struct RawFloatOutput {
    key: Option<Buffer>,
    last_timestamp: Option<i64>,
    timestamps: Vec<i64>,
    values: Vec<Option<f64>>,
}

impl RawFloatOutput {
    fn new(batch_rows: usize) -> Self {
        assert!(batch_rows > 0);
        Self {
            key: None,
            last_timestamp: None,
            timestamps: Vec::new(),
            values: Vec::new(),
        }
    }

    fn emit(&mut self, is_last: bool) -> Option<RawSeriesChunk> {
        if self.timestamps.is_empty() {
            return None;
        }
        let time = RawTimestamps::try_new(ScalarBuffer::from(std::mem::take(&mut self.timestamps)))
            .unwrap();
        let samples = Samples::from_float(Float64Array::from(std::mem::take(&mut self.values)));
        Some(RawSeriesChunk {
            primary_key: self.key.clone().unwrap(),
            metric: None,
            time,
            fields: SeriesFields::one(samples),
            is_last,
        })
    }
}
