use std::hint::black_box;
use std::time::Instant;

fn wide(timestamps: &[i64], lower: i128) -> usize {
    match timestamps {
        [] => 0,
        [first, ..] if i128::from(*first) > lower => 0,
        [_, second, rest @ ..] if i128::from(*second) <= lower => {
            2 + rest.partition_point(|&timestamp| i128::from(timestamp) <= lower)
        }
        _ => 1,
    }
}

fn narrow(timestamps: &[i64], lower: i128) -> usize {
    let wide_lower = lower;
    let Ok(lower) = i64::try_from(lower) else {
        return if lower < 0 { 0 } else { timestamps.len() };
    };
    match timestamps {
        [] => 0,
        [first, ..] if *first > lower => 0,
        [_, second, rest @ ..] if *second <= lower => {
            2 + rest.partition_point(|&timestamp| i128::from(timestamp) <= wide_lower)
        }
        _ => 1,
    }
}

fn main() {
    let extremes = [i64::MIN, i64::MIN + 1, -1, 0, 1, i64::MAX - 1, i64::MAX];
    for window in [
        0_i128,
        1,
        1_000,
        i128::from(i64::MAX),
        2 * i128::from(i64::MAX),
    ] {
        for point in extremes {
            for lower in [i128::from(point) - window, i128::from(point) + window] {
                assert_eq!(wide(&extremes, lower), narrow(&extremes, lower));
            }
        }
    }
    let checks: [(&str, fn(&[i64], i128) -> usize); 2] = [("wide", wide), ("narrow", narrow)];
    for (label, step) in [("aligned", 15_000_i64), ("coarse", 60_000), ("fine", 5_000)] {
        let times: Vec<_> = (0..2600).map(|i| i * 15_000 + 1_700_000_000_000).collect();
        let points: Vec<_> = (0..611).map(|i| i * step + 1_700_000_000_000).collect();
        for variant in [0, 1, 1, 0] {
            let (name, check) = checks[variant];
            let started = Instant::now();
            let cycles = 25_000;
            for _ in 0..cycles {
                let mut head = 0;
                for &point in black_box(&points) {
                    head += check(&black_box(&times)[head..], i128::from(point) - 300_000);
                }
                black_box(head);
            }
            println!(
                "{label} {name} {:.3} us/run",
                started.elapsed().as_secs_f64() * 1e6 / f64::from(cycles)
            );
        }
    }
}
