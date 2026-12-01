use std::hint::black_box;
use std::sync::Arc;
use std::time::Instant;

use datatypes::arrow::array::{
    Array, ArrayRef, Float64Array, TimestampMillisecondArray, UInt8Array, UInt64Array,
};
use datatypes::arrow::buffer::ScalarBuffer;
use datatypes::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datatypes::arrow::record_batch::{RecordBatch, RecordBatchOptions};

struct Decoded {
    values: ScalarBuffer<f64>,
    times: ScalarBuffer<i64>,
    sequences: ScalarBuffer<u64>,
    operations: ScalarBuffer<u8>,
}

fn check_view(inputs: &Decoded) -> (usize, u64, i64, u64, u8) {
    let last = inputs.times.len() - 1;
    (
        inputs.times.len(),
        inputs.values[last].to_bits(),
        inputs.times[last],
        inputs.sequences[last],
        inputs.operations[last],
    )
}

fn wrap(inputs: &Decoded, schema: &Arc<Schema>) -> RecordBatch {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Float64Array::new(inputs.values.clone(), None)),
        Arc::new(TimestampMillisecondArray::new(inputs.times.clone(), None)),
        Arc::new(UInt64Array::new(inputs.sequences.clone(), None)),
        Arc::new(UInt8Array::new(inputs.operations.clone(), None)),
    ];
    RecordBatch::try_new_with_options(
        schema.clone(),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(inputs.times.len())),
    )
    .unwrap()
}

fn check_batch(batch: &RecordBatch) -> (usize, u64, i64, u64, u8) {
    let last = batch.num_rows() - 1;
    (
        batch.num_rows(),
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .value(last)
            .to_bits(),
        batch
            .column(1)
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap()
            .value(last),
        batch
            .column(2)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(last),
        batch
            .column(3)
            .as_any()
            .downcast_ref::<UInt8Array>()
            .unwrap()
            .value(last),
    )
}

fn main() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("value", DataType::Float64, true),
        Field::new(
            "time",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
        Field::new("sequence", DataType::UInt64, false),
        Field::new("operation", DataType::UInt8, false),
    ]));
    for rows in [27, 103, 169] {
        let inputs = Decoded {
            values: ScalarBuffer::from(vec![7.0; rows]),
            times: ScalarBuffer::from((0..rows as i64).collect::<Vec<_>>()),
            sequences: ScalarBuffer::from(vec![42; rows]),
            operations: ScalarBuffer::from(vec![0; rows]),
        };
        assert_eq!(check_batch(&wrap(&inputs, &schema)), check_view(&inputs));
        for arrow in [true, false, false, true] {
            let start = Instant::now();
            let count = 300_000;
            for _ in 0..count {
                let inputs = black_box(&inputs);
                if arrow {
                    let batch = black_box(wrap(inputs, &schema));
                    black_box(batch.get_array_memory_size());
                    black_box(check_batch(&batch));
                } else {
                    let view = black_box(Decoded {
                        values: inputs.values.clone(),
                        times: inputs.times.clone(),
                        sequences: inputs.sequences.clone(),
                        operations: inputs.operations.clone(),
                    });
                    black_box(check_view(&view));
                }
            }
            println!(
                "rows={rows} arrow={arrow} {:.2} ns/block",
                start.elapsed().as_nanos() as f64 / f64::from(count)
            );
        }
    }
}
