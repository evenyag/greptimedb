use std::{hint::black_box, sync::Arc, time::Instant};

use datatypes::arrow::array::Float64Array;
use datatypes::arrow::buffer::{Buffer, ScalarBuffer};
use datatypes::series::SeriesLabels;
use datatypes::series::raw::{RawSeriesChunk, RawTimestamps};
use datatypes::series::samples::{FieldSpec, SampleRef, Samples, SeriesFields, SeriesSchema};
use datatypes::series::time::{EvalGrid, GridSpec};

fn samples(values: &[Option<f64>], block_size: usize) -> Samples {
    Samples::try_from_chunks(values.chunks(block_size).map(|values| {
        Samples::from_float(Float64Array::from(values.to_vec()))
    }).collect()).unwrap()
}

fn digest(sample: SampleRef<'_>) -> Option<u64> {
    match sample {
        SampleRef::Float(value) => Some(value.to_bits()),
        SampleRef::Missing => None,
        SampleRef::Histogram(_) => unreachable!(),
    }
}

macro_rules! probe {
    ($name:ident, $module:ident) => {
        fn $name(schema: &SeriesSchema, chunk: &RawSeriesChunk, repeats: usize) -> (Vec<Option<u64>>, f64) {
            use $module::range_eval::{RangeEvaluator, RangeFunction, RangeWindow};
            let grid = Arc::new(
                EvalGrid::try_new(GridSpec::try_new(0, 30_000, 611).unwrap()).unwrap(),
            );
            let window = RangeWindow {
                range_ms: 300_000, offset_ms: 0, anchor_ms: None, modifier: None,
            };
            let mut evaluator = RangeEvaluator::try_new(schema, grid, window, RangeFunction::Rate).unwrap();
            let warm = evaluator.push(chunk).unwrap().unwrap();
            let digest = warm.series.fields.get(0).unwrap().iter().map(digest).collect();
            let start = Instant::now();
            for _ in 0..repeats {
                black_box(evaluator.push(black_box(chunk)).unwrap().unwrap());
            }
            (digest, start.elapsed().as_nanos() as f64 / repeats as f64)
        }
    };
}

probe!(control, promql_control);
probe!(candidate, promql_candidate);

fn main() {
    let schema = SeriesSchema { fields: vec![FieldSpec { name: Arc::from("value") }].into(), eval_grid: None };
    let timestamps = ScalarBuffer::from((-9..611).map(|row| row * 30_000).collect::<Vec<i64>>());
    let time = RawTimestamps::try_new(timestamps).unwrap();
    let jitter = RawTimestamps::try_new(
        ScalarBuffer::from((-9..611).map(|row: i64| row * 30_000 + row.rem_euclid(13) * 100).collect::<Vec<_>>())
    ).unwrap();
    let labels = SeriesLabels::try_new(Some(Arc::from("counter")), Vec::new()).unwrap();
    for segment_size in [11, 104, 620] {
        for shape in ["complete", "jitter", "nullable", "stale"] {
            let values: Vec<_> = (0..620).map(|row| {
                if row == 313 && shape == "nullable" { None }
                else if row == 313 && shape == "stale" { Some(f64::from_bits(0x7ff0_0000_0000_0002)) }
                else { Some((row % 104) as f64 * 37.3 + row as f64 / 754.) }
            }).collect();
            let chunk = RawSeriesChunk::try_new(
                &schema, Buffer::from(vec![0u8]), Some(labels.clone()), if shape == "jitter" { jitter.clone() } else { time.clone() },
                SeriesFields::one(samples(&values, segment_size)), true,
            ).unwrap();
            let segments = chunk.fields.get(0).unwrap().segments().len();
            for reversed in [false, true, false] {
                let (old, new) = if reversed {
                    let new = candidate(&schema, &chunk, 3500);
                    (control(&schema, &chunk, 3500), new)
                } else {
                    (control(&schema, &chunk, 3500), candidate(&schema, &chunk, 3500))
                };
                assert_eq!(old.0.len(), 611);
                assert_eq!(old.0, new.0, "result mismatch on {segments} segments, {shape}");
                println!("{shape:8} {segments:2} segments control {:.2} us candidate {:.2} us",
                         old.1 / 1000., new.1 / 1000.);
            }
        }
    }
}
