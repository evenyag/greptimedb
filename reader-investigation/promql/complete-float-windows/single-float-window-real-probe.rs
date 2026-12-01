use std::hash::{Hash, Hasher};
use std::hint::black_box;
use std::sync::Arc;
use std::time::Instant;

use datatypes::series::SeriesLabels;
use datatypes::series::raw::RawSeriesChunk;
use datatypes::series::samples::{FieldSpec, SampleRef, SeriesSchema};
use datatypes::series::time::{EvalGrid, GridSpec};
use futures::TryStreamExt;

macro_rules! probe {
    ($name:ident, $lib:ident) => {
        fn $name(chunks: &[RawSeriesChunk], verify: bool) -> (f64, usize, u64) {
            use $lib::range_eval::{RangeEvaluator, RangeFunction, RangeWindow};
            let schema = SeriesSchema { fields: vec![FieldSpec { name: Arc::from("value") }].into(), eval_grid: None };
            let grid = Arc::new(EvalGrid::try_new(GridSpec::try_new(1_742_550_600_000, 30_000, 611).unwrap()).unwrap());
            let window = RangeWindow { range_ms: 300_000, offset_ms: 0, anchor_ms: None, modifier: None };
            let mut evaluator = RangeEvaluator::try_new(&schema, grid, window, RangeFunction::Rate).unwrap();
            let mut digest = std::hash::DefaultHasher::new();
            let mut points = 0;
            let now = Instant::now();
            for chunk in chunks {
                if let Some(evaluated) = evaluator.push(black_box(chunk)).unwrap() {
                    let samples = evaluated.series.fields.get(0).unwrap();
                    points += samples.len();
                    if verify {
                        evaluated.is_last.hash(&mut digest);
                        for (at, sample) in evaluated.series.time.positions().zip(samples.iter()) {
                            let bits = match sample {
                                SampleRef::Float(value) => Some(value.to_bits()),
                                SampleRef::Missing => None,
                                SampleRef::Histogram(_) => unreachable!(),
                            };
                            (at, bits).hash(&mut digest);
                        }
                    }
                    black_box(evaluated);
                }
            }
            (now.elapsed().as_secs_f64() * 1_000., points, digest.finish())
        }
    }
}
probe!(control, promql_control);
probe!(candidate, promql_candidate);

fn main() {
    let args: Vec<_> = std::env::args().collect();
    let directory = std::path::Path::new(&args[1]);
    let inventory = std::fs::read(&args[2]).unwrap();
    let table = args[3].parse().unwrap();
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let mut chunks = rt.block_on(async {
        let keys = mito2::test_util::read_probe_exact_keys(directory, serde_json::from_slice(&inventory).unwrap(), table).await.unwrap();
        mito2::test_util::bench_native_raw_inputs(directory, serde_json::from_slice(&inventory).unwrap(), table, true, keys)
            .await.unwrap().try_collect::<Vec<_>>().await.unwrap()
    });
    let metric = SeriesLabels::try_new(Some(Arc::from("counter")), Vec::new()).unwrap();
    for chunk in &mut chunks {
        chunk.metric = Some(metric.clone());
    }
    let a = control(&chunks, true);
    let b = candidate(&chunks, true);
    assert!(a.1 > 0);
    assert_eq!((a.1, a.2), (b.1, b.2));
    println!("{} raw chunks, {} evaluated points, digest {:016x}", chunks.len(), a.1, a.2);
    for next in [false,true,true,false] {
        let trials: Vec<_> = (0..5).map(|_| {
            let result = if next { candidate(&chunks, false) } else { control(&chunks, false) };
            assert_eq!(result.1, a.1);
            result.0
        }).collect();
        println!("{next} {trials:?}");
    }
}
