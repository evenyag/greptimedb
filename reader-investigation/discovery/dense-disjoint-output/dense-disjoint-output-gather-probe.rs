use std::hint::black_box;
use std::time::Instant;

use datatypes::arrow::array::{Float64Array, builder::Float64Builder};
use datatypes::arrow::buffer::ScalarBuffer;

#[derive(Clone)]
struct Block {
    times: ScalarBuffer<i64>,
    values: ScalarBuffer<f64>,
}

fn incremental(blocks: &[Block; 6]) -> (Vec<i64>, Float64Array) {
    let mut times = Vec::new();
    let mut values = Float64Builder::with_capacity(0);
    for block in blocks {
        times.extend_from_slice(&block.times);
        values.append_slice(&block.values);
    }
    (times, values.finish())
}

fn gather(blocks: &[Block; 6]) -> (Vec<i64>, Float64Array) {
    let mut count = 0;
    // The merge advances readers between blocks. Retained handles keep the bytes available.
    let retained = blocks.each_ref().map(|block| {
        count += block.times.len();
        block.clone()
    });
    let mut times = Vec::with_capacity(count);
    let mut values = Vec::with_capacity(count);
    for block in retained {
        times.extend_from_slice(&block.times);
        values.extend_from_slice(&block.values);
    }
    (times, Float64Array::new(values.into(), None))
}

fn cases(counts: [usize; 6]) -> [Block; 6] {
    let mut next = 0;
    counts.map(|len| {
        let base = next;
        next += len as i64;
        Block {
            times: (base..next).map(|n| n * 15_000).collect(),
            values: (base..next).map(|n| (n * 31) as f64 / 17.0).collect(),
        }
    })
}

fn main() {
    let repeats = 80_000;
    for (table, counts) in [
        (1036, [149, 169, 30, 133, 24, 117]),
        (1126, [148, 170, 29, 133, 25, 116]),
    ] {
        let blocks = cases(counts);
        let expected = incremental(&blocks);
        let actual = gather(&blocks);
        assert_eq!(actual.0, expected.0);
        assert_eq!(actual.1, expected.1);
        for staged in [false, true, true, false, true, false] {
            let start = Instant::now();
            for _ in 0..repeats {
                let result = if staged {
                    gather(black_box(&blocks))
                } else {
                    incremental(black_box(&blocks))
                };
                black_box(result);
            }
            let ns = start.elapsed().as_nanos() as f64 / f64::from(repeats);
            println!("table={table} gather={staged} {ns:.2} ns/series");
        }
    }
}
