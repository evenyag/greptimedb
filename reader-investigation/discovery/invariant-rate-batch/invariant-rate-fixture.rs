use datatypes::arrow::array::Array;
use datatypes::series::samples::DenseSamplesRef;
use futures::TryStreamExt;

fn main() {
    let args: Vec<_> = std::env::args().collect();
    let region = std::path::Path::new(&args[1]);
    let table = args[2].parse().unwrap();
    let files = std::fs::read(&args[3]).unwrap();
    let start: i64 = args[4].parse().unwrap();
    let end: i64 = args[5].parse().unwrap();
    let step = 30_000;
    let range = 300_000;
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    runtime.block_on(async {
        let keys = mito2::test_util::read_probe_exact_keys(region, serde_json::from_slice(&files).unwrap(), table)
            .await.unwrap();
        let mut stream = mito2::test_util::bench_native_raw_inputs(region, serde_json::from_slice(&files).unwrap(), table, true, keys)
            .await.unwrap();
        let mut total_series = 0;
        let mut eligible_series = 0;
        let mut reset_series = 0;
        let mut total_windows = 0;
        let mut eligible_windows = 0;
        let mut eligible_with_resets = 0;
        let mut samples: Vec<(i64, f64)> = Vec::new();
        while let Some(chunk) = stream.try_next().await.unwrap() {
            let Some(DenseSamplesRef::Float(values)) = chunk.fields.as_slice()[0].dense() else {
                panic!("expected dense float sample field");
            };
            for (row, &time) in chunk.time.as_buffer().iter().enumerate() {
                if time >= start - range && time <= end && values.is_valid(row) {
                    let value = values.value(row);
                    if value.to_bits() != 0x7ff0_0000_0000_0002 {
                        samples.push((time, value));
                    }
                }
            }
            if !chunk.is_last {
                continue;
            }
            let regular = samples.windows(2).all(|window| window[0].0.checked_add(step) == Some(window[1].0));
            let has_reset = samples.windows(2).any(|window| window[1].1 < window[0].1);
            total_series += 1;
            reset_series += usize::from(has_reset);
            let spans: Vec<_> = (start..=end).step_by(step as usize).filter_map(|t| {
                let left = samples.partition_point(|(time, _)| *time <= t - range);
                let right = samples.partition_point(|(time, _)| *time <= t);
                (left < right).then_some(left..right)
            }).collect();
            let mut any_eligible = false;
            for batch in spans.chunks(512) {
                total_windows += batch.len();
                let Some((first, last)) = batch.first().zip(batch.last()) else { continue; };
                let shifts = batch.len() - 1;
                if regular && spans.len() >= 512 && first.len() >= 2 &&
                    last.start - first.start == shifts && last.end - first.end == shifts {
                    eligible_with_resets += batch.len();
                    if !has_reset {
                        any_eligible = true;
                        eligible_windows += batch.len();
                    }
                }
            }
            eligible_series += usize::from(any_eligible);
            samples.clear();
        }
        assert!(samples.is_empty());
        println!("{table} {total_series} {reset_series} {eligible_series} {total_windows} {eligible_windows} {eligible_with_resets}");
    });
}
