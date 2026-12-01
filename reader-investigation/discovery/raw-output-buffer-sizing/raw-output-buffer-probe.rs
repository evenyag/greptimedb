use std::hint::black_box;
use std::time::Instant;

use arrow_array::builder::Float64Builder;

fn run(
    bins: &[usize],
    timestamps: &[i64],
    values: &[f64],
    hint: usize,
) -> (Vec<i64>, arrow_array::Float64Array) {
    let mut out = Vec::with_capacity(hint);
    let mut column = Float64Builder::with_capacity(hint);
    let mut offset = 0;
    for &len in bins {
        let end = offset + len;
        out.extend_from_slice(&timestamps[offset..end]);
        column.append_slice(&values[offset..end]);
        offset = end;
    }
    (out, column.finish())
}

fn main() {
    let cases: &[(&str, &[usize])] = &[
        ("short", &[10]),
        ("five-runs", &[128, 128, 128, 128, 110]),
        ("variable-runs", &[16, 30, 110, 90, 81, 33, 77, 28, 56, 101]),
        ("small-runs", &[24; 26]),
        ("one-dense-run", &[622]),
    ];
    let timestamps: Vec<_> = (0..640).map(|x| x * 15_000).collect();
    let values: Vec<_> = (0..640).map(|x| x as f64 * 3.25).collect();
    for &(name, bins) in cases {
        let rows = bins.iter().sum::<usize>();
        let old = run(bins, &timestamps, &values, 0);
        let new = run(bins, &timestamps, &values, rows);
        assert_eq!(old, new);
        for hint in [0, bins[0], rows, rows, bins[0], 0] {
            let started = Instant::now();
            for _ in 0..10_000 {
                black_box(run(
                    black_box(bins),
                    black_box(&timestamps),
                    black_box(&values),
                    black_box(hint),
                ));
            }
            println!(
                "{name} {rows} {hint} {:.2} ns/chunk",
                started.elapsed().as_nanos() as f64 / 10_000.0
            );
        }
    }
}
