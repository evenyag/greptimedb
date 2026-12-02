use std::{collections::BTreeMap, hint::black_box, time::Instant};
const KEYS: [&str; 6] = ["blocks", "sample_payload_rows", "decoded_rows", "sample_scalar_put_blocks", "batches", "output_rows"];

#[inline(never)]
fn mapped(input: &[u64]) -> [u64; 6] {
    let mut counts = BTreeMap::new();
    for &rows in input {
        for (&key, delta) in KEYS.iter().zip([1, rows, rows, 1, 1, rows]) {
            *counts.entry(key).or_insert(0) += delta;
        }
    }
    KEYS.map(|key| counts[key])
}
#[inline(never)]
fn fields(input: &[u64]) -> [u64; 6] {
    let mut counts = [0; 6];
    for &rows in input {
        for (count, delta) in counts.iter_mut().zip([1, rows, rows, 1, 1, rows]) {
            *count += delta;
        }
    }
    counts
}
fn main() {
    for (series, shape) in [(5120, [149,169,30,133,24,117]), (10240, [148,170,29,133,25,116])] {
        let input: Vec<_> = shape.into_iter().cycle().take(series * 6).collect();
        assert_eq!(mapped(&input),fields(&input));
        let mut timings=[Vec::new(),Vec::new()];
        for trial in 0..11 {
            for arm in [trial%2,1-trial%2] {
                let start=Instant::now();
                for _ in 0..30 {
                    black_box(if arm==0 { mapped(black_box(&input)) } else { fields(black_box(&input)) });
                }
                timings[arm].push(start.elapsed().as_secs_f64()*1000./30.);
            }
        }
        for arm in &mut timings { arm.sort_by(f64::total_cmp); }
        println!("{series} series, {} blocks: {:.3} -> {:.3} ms", input.len(), timings[0][5],timings[1][5]);
    }
}
