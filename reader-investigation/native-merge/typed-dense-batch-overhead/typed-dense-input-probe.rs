use std::hint::black_box;
use std::sync::Arc;
use std::time::Instant;
use datatypes::arrow::array::{ArrayRef, Float64Array, TimestampMillisecondArray, UInt64Array, UInt8Array};
use datatypes::arrow::buffer::ScalarBuffer;
use datatypes::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datatypes::arrow::record_batch::{RecordBatch, RecordBatchOptions};

struct Buffers {
    value: ScalarBuffer<f64>,
    time: ScalarBuffer<i64>,
    sequence: ScalarBuffer<u64>,
    operations: ScalarBuffer<u8>,
}

#[inline(never)]
fn through_record_batch(schema: &Arc<Schema>, buffers: &Buffers, row: usize) -> (f64, i64, u64, u8) {
    let cols: Vec<ArrayRef> = vec![
        Arc::new(Float64Array::new(buffers.value.clone(), None)),
        Arc::new(TimestampMillisecondArray::new(buffers.time.clone(), None)),
        Arc::new(UInt64Array::new(buffers.sequence.clone(), None)),
        Arc::new(UInt8Array::new(buffers.operations.clone(), None)),
    ];
    let batch = black_box(RecordBatch::try_new_with_options(
        schema.clone(),
        cols,
        &RecordBatchOptions::new().with_row_count(Some(buffers.time.len())),
    ).unwrap());
    (
        batch.column(0).as_any().downcast_ref::<Float64Array>().unwrap().value(row),
        batch.column(1).as_any().downcast_ref::<TimestampMillisecondArray>().unwrap().value(row),
        batch.column(2).as_any().downcast_ref::<UInt64Array>().unwrap().value(row),
        batch.column(3).as_any().downcast_ref::<UInt8Array>().unwrap().value(row),
    )
}

#[inline(never)]
fn through_typed_arrays(buffers: &Buffers, row: usize) -> (f64, i64, u64, u8) {
    let arrays = black_box((
        Float64Array::new(buffers.value.clone(), None),
        TimestampMillisecondArray::new(buffers.time.clone(), None),
        UInt64Array::new(buffers.sequence.clone(), None),
        UInt8Array::new(buffers.operations.clone(), None),
    ));
    (arrays.0.value(row), arrays.1.value(row), arrays.2.value(row), arrays.3.value(row))
}

fn main() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("value", DataType::Float64, true),
        Field::new("timestamp", DataType::Timestamp(TimeUnit::Millisecond,None), false),
        Field::new("sequence", DataType::UInt64, false),
        Field::new("operation", DataType::UInt8, false),
    ]));
    let buffers = Buffers {
        value: ScalarBuffer::from((0..104).map(|i| i as f64 / 2.).collect::<Vec<_>>()),
        time: ScalarBuffer::from((0..104).map(|i| i * 30_000).collect::<Vec<i64>>()),
        sequence: ScalarBuffer::from(vec![17200; 104]),
        operations: ScalarBuffer::from(vec![0; 104]),
    };
    for row in 0..104 {
        assert_eq!(through_record_batch(&schema, &buffers, row), through_typed_arrays(&buffers,row));
    }
    let blocks = 400_000;
    for typed in [false,true,true,false] {
        let samples = (0..5).map(|_| {
            let start = Instant::now();
            for index in 0..blocks {
                let row = black_box(index % 104);
                let b = black_box(&buffers);
                black_box(if typed {
                    through_typed_arrays(b, row)
                } else {
                    through_record_batch(&schema, b, row)
                });
            }
            start.elapsed().as_secs_f64() * 1e9 / blocks as f64
        }).collect::<Vec<_>>();
        println!("{typed} {samples:?}");
    }
}
