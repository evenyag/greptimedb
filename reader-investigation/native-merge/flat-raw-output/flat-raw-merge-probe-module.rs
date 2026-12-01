/// Prototype output for a prepared single-float LastRow scan. It reuses the flat
/// merge winner tree and range selection and emits the surviving typed rows.
pub(crate) fn bench_merge_raw_float(
    inputs: Vec<BoxedRecordBatchStream>,
    batch_size: usize,
) -> futures::stream::BoxStream<'static, Result<datatypes::series::raw::RawSeriesChunk>> {
    use datatypes::arrow::array::{Float64Array, TimestampMillisecondArray, UInt8Array};
    use datatypes::arrow::buffer::Buffer;
    use crate::sst::parquet::flat_format::op_type_column_index;

    Box::pin(try_stream! {
        let mut pages = vec![None; inputs.len()];
        let mut nodes = Vec::with_capacity(inputs.len());
        for (node_index, iter) in inputs.into_iter().enumerate() {
            let mut node = StreamNode { node_index, iter, cursor: None };
            let batch = node.advance_batch().await?;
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
            let num_columns = page.num_columns();
            let value = page.column(0).as_any().downcast_ref::<Float64Array>().unwrap();
            let time = page.column(time_index_column_index(num_columns)).as_any()
                .downcast_ref::<TimestampMillisecondArray>().unwrap();
            let operation = page.column(op_type_column_index(num_columns)).as_any()
                .downcast_ref::<UInt8Array>().unwrap();
            let keys = &cursor.columns.primary_key;
            let key_values = &cursor.columns.primary_key_values;
            let mut row = start;
            while row < start + count {
                let key_index = keys.keys().value(row);
                let end = row + keys.keys().values()[row..start + count]
                    .iter().take_while(|&&index| index == key_index).count();
                let offsets = key_values.value_offsets();
                let offset = offsets[key_index as usize] as usize;
                let length = offsets[key_index as usize + 1] as usize - offset;
                let key = key_values.values().slice_with_length(offset, length);
                if output.key.as_ref() != Some(&key) {
                    if let Some(chunk) = output.emit(true) {
                        yield chunk;
                    }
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
                pages[source_id] = node.advance_batch().await?;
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
        let time = RawTimestamps::try_new(ScalarBuffer::from(std::mem::take(
            &mut self.timestamps,
        )))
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
