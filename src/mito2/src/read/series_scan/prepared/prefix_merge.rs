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

use std::cmp::Reverse;
use std::sync::Arc;

use api::v1::OpType;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datatypes::arrow::array::{
    Array, BinaryArray, Float64Array, TimestampMillisecondArray, UInt8Array, UInt64Array,
};
use datatypes::arrow::buffer::Buffer;
use datatypes::arrow::datatypes::SchemaRef;
use datatypes::arrow::record_batch::RecordBatch;
use futures::TryStreamExt;

use crate::error::Result;
use crate::read::BoxedRecordBatchStream;
use crate::read::flat_dedup::{FlatDedupReader, FlatLastRow};
use crate::read::flat_merge::FlatMergeReader;
use crate::sst::parquet::flat_format::{
    op_type_column_index, primary_key_column_index, sequence_column_index, time_index_column_index,
};
use crate::sst::parquet::format::PrimaryKeyArray;

const MAX_RUNS: usize = 64;
const MAX_SLICES: usize = 96;
type Slices = Vec<(usize, usize, usize)>;

fn key(batch: &RecordBatch) -> Option<Buffer> {
    let keys = batch
        .column(primary_key_column_index(batch.num_columns()))
        .as_any()
        .downcast_ref::<PrimaryKeyArray>()?;
    let values = keys.values().as_any().downcast_ref::<BinaryArray>()?;
    if values.len() != 1 || values.null_count() != 0 || keys.null_count() != 0 {
        return None;
    }
    let offsets = values.value_offsets();
    let start = offsets[0] as usize;
    Some(
        values
            .values()
            .slice_with_length(start, offsets[1] as usize - start),
    )
}

struct Columns<'a> {
    time: &'a [i64],
    sequence: &'a [u64],
    value: &'a Float64Array,
}

impl<'a> Columns<'a> {
    fn from_batch(batch: &'a RecordBatch) -> Option<Self> {
        let n = batch.num_columns();
        let time = batch
            .column(time_index_column_index(n))
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()?;
        let sequence = batch
            .column(sequence_column_index(n))
            .as_any()
            .downcast_ref::<UInt64Array>()?;
        let operation = batch
            .column(op_type_column_index(n))
            .as_any()
            .downcast_ref::<UInt8Array>()?;
        let value = batch.column(0).as_any().downcast_ref::<Float64Array>()?;
        if time.null_count() != 0
            || sequence.null_count() != 0
            || operation.null_count() != 0
            || operation.values().iter().any(|op| *op != OpType::Put as u8)
            || time.values().windows(2).any(|pair| pair[0] >= pair[1])
        {
            return None;
        }
        Some(Self {
            time: time.values(),
            sequence: sequence.values(),
            value,
        })
    }

    fn value_at(&self, row: usize) -> Option<u64> {
        self.value
            .is_valid(row)
            .then(|| self.value.value(row).to_bits())
    }
}

fn plan(held: &[(usize, RecordBatch)], out: &mut Slices) -> Option<()> {
    let mut columns = smallvec::SmallVec::<[Columns<'_>; 12]>::new();
    for (_, batch) in held {
        columns.push(Columns::from_batch(batch)?);
    }
    let mut positions = [0; MAX_RUNS];
    out.clear();
    loop {
        if out.len() > MAX_SLICES {
            return None;
        }
        let mut best = None;
        let mut second = None;
        for (i, c) in columns.iter().enumerate() {
            let Some(&time) = c.time.get(positions[i]) else {
                continue;
            };
            let candidate = (time, Reverse(c.sequence[positions[i]]), i);
            if best.is_none_or(|old| candidate < old) {
                second = best;
                best = Some(candidate);
            } else if second.is_none_or(|old| candidate < old) {
                second = Some(candidate);
            }
        }
        let Some((time, sequence, i)) = best else {
            return Some(());
        };
        let start = positions[i];
        let c = &columns[i];
        let count = if let Some((next, _, _)) = second {
            if time < next {
                let tail = &c.time[start..];
                if tail.last()? < &next {
                    tail.len()
                } else {
                    tail.partition_point(|t| *t < next)
                }
            } else {
                for (j, other) in columns.iter().enumerate() {
                    let pos = &mut positions[j];
                    if j != i && other.time.get(*pos) == Some(&time) {
                        // Exact duplicate ties are interchangeable. Preserve the existing
                        // merge's tie-breaking for differing values at the same sequence.
                        if other.sequence[*pos] == sequence.0
                            && other.value_at(*pos) != c.value_at(start)
                        {
                            return None;
                        }
                        *pos += 1;
                    }
                }
                1
            }
        } else {
            c.time.len() - start
        };
        if let Some((last, at, len)) = out.last_mut()
            && *last == i
            && *at + *len == start
        {
            *len += count;
        } else {
            out.push((i, start, count));
        }
        positions[i] += count;
    }
}

fn prepend(
    prefix: Vec<RecordBatch>,
    head: Option<RecordBatch>,
    mut tail: BoxedRecordBatchStream,
    reservation: Option<Arc<MemoryReservation>>,
) -> BoxedRecordBatchStream {
    Box::pin(async_stream::try_stream! {
        for batch in prefix {
            let bytes = reservation.as_ref().map(|_| batch.get_array_memory_size());
            yield batch;
            if let (Some(reservation), Some(bytes)) = (&reservation, bytes) {
                reservation.shrink(bytes);
            }
        }
        if let Some(head) = head {
            yield head;
        }
        while let Some(batch) = tail.try_next().await? {
            yield batch;
        }
    })
}

async fn fallback(
    schema: SchemaRef,
    sources: Vec<BoxedRecordBatchStream>,
    batch_size: usize,
    filter_deleted: bool,
) -> Result<BoxedRecordBatchStream> {
    let merged = FlatMergeReader::new(schema, sources, batch_size, None).await?;
    Ok(Box::pin(
        FlatDedupReader::new(
            Box::pin(merged.into_stream()),
            FlatLastRow::new(filter_deleted),
            None,
        )
        .into_stream(),
    ))
}

/// Skip the row-selection gather for a bounded single-field raw series. Unusual
/// groups retain the standard last-row merge, including equal-sequence ties and
/// tombstones. Oversized groups fall back with every unconsumed source intact.
pub(crate) fn merge(
    schema: SchemaRef,
    mut sources: Vec<BoxedRecordBatchStream>,
    batch_size: usize,
    filter_deleted: bool,
    pool: Arc<dyn MemoryPool>,
) -> BoxedRecordBatchStream {
    Box::pin(async_stream::try_stream! {
        let mut heads = Vec::with_capacity(sources.len());
        for stream in &mut sources {
            let first = stream.try_next().await?;
            heads.push(first.map(|batch| (key(&batch), batch)));
        }
        let mut held = Vec::with_capacity(MAX_RUNS);
        let mut slices = Vec::with_capacity(MAX_RUNS);
        let reservation = Arc::new(MemoryConsumer::new("PreparedPrefixMerge").register(&pool));
        loop {
            let mut fallback_rest = heads.iter().flatten().any(|(id, _)| id.is_none());
            let first = heads.iter().flatten().filter_map(|(id, _)| id.as_ref()).min_by(|left, right| left.as_slice().cmp(right.as_slice())).cloned();
            if first.is_none() && !fallback_rest { return; }
            if let Some(first) = first {
                'group: for i in 0..heads.len() {
                    while let Some((Some(id), batch)) = &heads[i] {
                        if *id != first { break; }
                        if held.len() == MAX_RUNS || reservation.try_grow(batch.get_array_memory_size()).is_err() {
                            fallback_rest = true;
                            break 'group;
                        }
                        let (_, batch) = heads[i].take().unwrap();
                        held.push((i, batch));
                        heads[i] = sources[i].try_next().await?.map(|batch| (key(&batch), batch));
                        if heads[i].as_ref().is_some_and(|(key, _)| key.is_none()) {
                            fallback_rest = true;
                            break 'group;
                        }
                    }
                }
            }
            if !fallback_rest && plan(&held, &mut slices).is_some() {
                for &(i, start, count) in &slices {
                    let batch = &held[i].1;
                    yield if count == batch.num_rows() { batch.clone() } else { batch.slice(start, count) };
                }
                held.clear();
            } else {
                let mut prefixes = vec![Vec::new(); sources.len()];
                for (i, batch) in held.drain(..) {
                    prefixes[i].push(batch);
                }
                let inputs = if fallback_rest {
                    prefixes.into_iter().zip(heads.drain(..)).zip(sources.drain(..))
                        .map(|((prefix, head), tail)| prepend(prefix, head.map(|(_, batch)| batch), tail, Some(reservation.clone())))
                        .collect()
                } else {
                    prefixes.into_iter().filter(|prefix| !prefix.is_empty())
                        .map(|prefix| prepend(prefix, None, Box::pin(futures::stream::empty()), None))
                        .collect()
                };
                let mut merged = fallback(schema.clone(), inputs, batch_size, filter_deleted).await?;
                while let Some(batch) = merged.try_next().await? {
                    yield batch;
                }
                if fallback_rest { return; }
            }
            reservation.free();
        }
    })
}

#[cfg(test)]
mod tests {
    use datatypes::arrow::array::{DictionaryArray, UInt32Array};
    use datatypes::arrow::datatypes::{DataType, Field, Schema, TimeUnit, UInt32Type};

    use super::*;

    fn run(time: Vec<i64>, seq: Vec<u64>, value: Vec<f64>, delete: Option<usize>) -> RecordBatch {
        let len = time.len();
        let schema = Arc::new(Schema::new(vec![
            Field::new("value", DataType::Float64, false),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new(
                "__primary_key",
                DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Binary)),
                false,
            ),
            Field::new("__sequence", DataType::UInt64, false),
            Field::new("__op_type", DataType::UInt8, false),
        ]));
        let key = DictionaryArray::<UInt32Type>::new(
            UInt32Array::from_value(0, len),
            Arc::new(BinaryArray::from_vec(vec![b"series"])),
        );
        let operation = UInt8Array::from_iter_values((0..len).map(|index| {
            if Some(index) == delete {
                OpType::Delete as u8
            } else {
                OpType::Put as u8
            }
        }));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Float64Array::from(value)),
                Arc::new(TimestampMillisecondArray::from(time)),
                Arc::new(key),
                Arc::new(UInt64Array::from(seq)),
                Arc::new(operation),
            ],
        )
        .unwrap()
    }

    #[test]
    fn prefixes_reuse_contiguous_rows_and_choose_latest_sequence() {
        let a = run(vec![1, 3, 5], vec![1, 2, 1], vec![1., 3., 5.], None);
        let b = run(vec![3, 4], vec![3, 1], vec![33., 4.], None);
        let mut slices = Vec::new();
        plan(&[(0, a), (1, b)], &mut slices).unwrap();
        assert_eq!(slices, [(0, 0, 1), (1, 0, 2), (0, 2, 1)]);
    }

    #[test]
    fn conflicting_ties_and_tombstones_use_standard_merge() {
        let base = run(vec![1, 3], vec![1, 2], vec![1., 3.], None);
        let conflict = run(vec![3], vec![2], vec![33.], None);
        let duplicate = run(vec![3], vec![2], vec![3.], None);
        let tombstone = run(vec![3], vec![3], vec![0.], Some(0));
        let mut slices = Vec::new();
        assert!(plan(&[(0, base.clone()), (1, conflict)], &mut slices).is_none());
        assert!(plan(&[(0, base.clone()), (1, duplicate)], &mut slices).is_some());
        assert!(plan(&[(0, base), (1, tombstone)], &mut slices).is_none());
    }
}
