use std::hint::black_box;
use std::sync::{Arc, LazyLock};
use std::time::Instant;

use datatypes::arrow::array::{
    Array, ArrayRef, Float64Array, TimestampMillisecondArray, UInt8Array, UInt64Array,
};
use datatypes::arrow::buffer::ScalarBuffer;
use datatypes::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datatypes::arrow::record_batch::RecordBatch;

struct Block {
    times: ScalarBuffer<i64>,
    values: ScalarBuffer<f64>,
    sequence: u64,
    operation: u8,
}

fn block(rows: usize, start: i64, seq: u64, operation: u8) -> Block {
    Block {
        times: (0..rows).map(|row| start + row as i64 * 15_000).collect(),
        values: (0..rows)
            .map(|row| (row * 31) as f64 + start as f64)
            .collect(),
        sequence: seq,
        operation,
    }
}

fn operations(value: u8, rows: usize) -> UInt8Array {
    const BUCKETS: usize = 9;
    static CONSTANT: LazyLock<[[UInt8Array; BUCKETS]; 2]> = LazyLock::new(|| {
        std::array::from_fn(|operation| {
            std::array::from_fn(|bucket| UInt8Array::from_value(operation as u8, 1 << bucket))
        })
    });
    let bucket = rows.next_power_of_two().trailing_zeros() as usize;
    CONSTANT[usize::from(value)][bucket].slice(0, rows)
}

fn arrow_block(block: &Block, schema: &Arc<Schema>) -> RecordBatch {
    let rows = block.times.len();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(TimestampMillisecondArray::new(block.times.clone(), None)),
        Arc::new(Float64Array::new(block.values.clone(), None)),
        Arc::new(UInt64Array::from(vec![block.sequence; rows])),
        Arc::new(operations(block.operation, rows)),
    ];
    RecordBatch::try_new(Arc::clone(schema), columns).unwrap()
}

#[derive(Clone, Copy)]
struct View<'a> {
    times: &'a [i64],
    values: &'a [f64],
    sequence: u64,
    operation: u8,
}

#[derive(Clone, Copy)]
struct ArrowView<'a> {
    times: &'a [i64],
    values: &'a [f64],
    sequences: &'a [u64],
    operations: &'a [u8],
}

fn array<T: Array + 'static>(block: &RecordBatch, column: usize) -> &T {
    block.column(column).as_any().downcast_ref::<T>().unwrap()
}

trait Rows {
    fn times(&self) -> &[i64];
    fn values(&self) -> &[f64];
    fn sequence(&self, row: usize) -> u64;
    fn operation(&self, row: usize) -> u8;
}

impl Rows for View<'_> {
    fn times(&self) -> &[i64] {
        self.times
    }
    fn values(&self) -> &[f64] {
        self.values
    }
    fn sequence(&self, _: usize) -> u64 {
        self.sequence
    }
    fn operation(&self, _: usize) -> u8 {
        self.operation
    }
}

impl Rows for ArrowView<'_> {
    fn times(&self) -> &[i64] {
        self.times
    }
    fn values(&self) -> &[f64] {
        self.values
    }
    fn sequence(&self, row: usize) -> u64 {
        self.sequences[row]
    }
    fn operation(&self, row: usize) -> u8 {
        self.operations[row]
    }
}

fn run<T: Rows>(blocks: [T; 2]) -> (u64, usize) {
    let mut offsets = [0, 0];
    let mut digest = 0u64;
    let mut emitted = 0;
    let mut last_timestamp = None;
    loop {
        let a = blocks[0].times().get(offsets[0]);
        let b = blocks[1].times().get(offsets[1]);
        let winner = match (a, b) {
            (None, None) => break,
            (Some(_), None) => 0,
            (None, Some(_)) => 1,
            (Some(a), Some(b)) if a < b => 0,
            (Some(a), Some(b)) if a > b => 1,
            _ => usize::from(blocks[1].sequence(offsets[1]) > blocks[0].sequence(offsets[0])),
        };
        let block = &blocks[winner];
        let row = offsets[winner];
        let time = block.times()[row];
        offsets[winner] += 1;
        if last_timestamp.replace(time) == Some(time) || block.operation(row) != 0 {
            continue;
        }
        digest = digest.rotate_left(1) ^ block.values()[row].to_bits() ^ (time as u64);
        emitted += 1;
    }
    (digest, emitted)
}

fn arrow(blocks: &[Block; 2], schema: &Arc<Schema>) -> (u64, usize) {
    let batches = [
        arrow_block(&blocks[0], schema),
        arrow_block(&blocks[1], schema),
    ];
    run(batches.each_ref().map(|batch| ArrowView {
        times: array::<TimestampMillisecondArray>(batch, 0).values(),
        values: array::<Float64Array>(batch, 1).values(),
        sequences: array::<UInt64Array>(batch, 2).values(),
        operations: array::<UInt8Array>(batch, 3).values(),
    }))
}

fn typed(blocks: &[Block; 2]) -> (u64, usize) {
    run(blocks.each_ref().map(|block| View {
        times: &block.times,
        values: &block.values,
        sequence: block.sequence,
        operation: block.operation,
    }))
}

fn main() {
    let schema = Arc::new(Schema::new(vec![
        Field::new(
            "time",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
        Field::new("value", DataType::Float64, false),
        Field::new("sequence", DataType::UInt64, false),
        Field::new("operation", DataType::UInt8, false),
    ]));
    let repetitions = 60_000;
    for rows in [27, 103, 169] {
        let cases = [
            (
                "nonoverlap",
                [
                    block(rows, 0, 2, 0),
                    block(rows, rows as i64 * 15_000, 4, 0),
                ],
            ),
            (
                "one-tie",
                [
                    block(rows, 0, 2, 0),
                    block(rows, (rows - 1) as i64 * 15_000, 4, 0),
                ],
            ),
            (
                "tie-and-delete",
                [block(rows, 0, 2, 0), block(rows, 0, 4, 1)],
            ),
        ];
        for (case, blocks) in cases {
            let want = typed(&blocks);
            assert_eq!(arrow(&blocks, &schema), want);
            assert_eq!(
                want.1,
                match case {
                    "nonoverlap" => 2 * rows,
                    "one-tie" => 2 * rows - 1,
                    _ => 0,
                }
            );
            for reverse in [false, true] {
                for use_arrow in [!reverse, reverse] {
                    let start = Instant::now();
                    for _ in 0..repetitions {
                        let actual = if use_arrow {
                            arrow(black_box(&blocks), black_box(&schema))
                        } else {
                            typed(black_box(&blocks))
                        };
                        assert_eq!(black_box(actual), want);
                    }
                    let ns = start.elapsed().as_nanos() as f64 / f64::from(repetitions);
                    println!("{case:14} rows={rows:3} arrow={use_arrow:5} {ns:9.2} ns per pair");
                }
            }
        }
    }
}
