use std::{hint::black_box, ops::Range, time::Instant};

fn cursor_spans(times: &[i64], grid: &[i64], range: i64, out: &mut Vec<(usize, Range<usize>)>) {
    let mut head = 0;
    let mut end = 0;
    for (index, &point) in grid.iter().enumerate() {
        let lower = i128::from(point) - i128::from(range);
        let rest = &times[head..];
        head += match rest {
            [] => 0,
            [first, ..] if i128::from(*first) > lower => 0,
            [_, second, tail @ ..] if i128::from(*second) <= lower => {
                2 + tail.partition_point(|&t| i128::from(t) <= lower)
            }
            _ => 1,
        };
        let Some(&first) = times.get(head) else {
            break;
        };
        if first > point {
            continue;
        }
        end = end.max(head);
        while end < times.len() && times[end] <= point {
            end += 1;
        }
        out.push((index, head..end));
    }
}

fn regular_spans(
    times: &[i64],
    grid: &[i64],
    range: i64,
    step: i64,
    out: &mut Vec<(usize, Range<usize>)>,
) {
    if times.is_empty() || grid.is_empty() {
        return;
    }
    if !times
        .windows(2)
        .all(|pair| pair[0].checked_add(step) == Some(pair[1]))
    {
        return cursor_spans(times, grid, range, out);
    }
    let first = grid.partition_point(|&point| point < times[0]);
    let Some(&point) = grid.get(first) else {
        return;
    };
    let lower = i128::from(point) - i128::from(range);
    let mut head = times.partition_point(|&ts| i128::from(ts) <= lower);
    let mut end = times.partition_point(|&ts| ts <= point);
    // Before the first sample expires, the lower boundary is clamped at zero.
    let first_expiration = i128::from(times[0]) + i128::from(range);
    let first_advance = grid.partition_point(|&point| i128::from(point) < first_expiration);
    for index in first..grid.len() {
        if head == times.len() {
            break;
        }
        if head < end {
            out.push((index, head..end));
        }
        end = (end + 1).min(times.len());
        head += usize::from(index + 1 >= first_advance);
    }
}

fn check(times: &[i64], grid: &[i64], range: i64, step: i64) {
    let (mut a, mut b) = (Vec::new(), Vec::new());
    cursor_spans(times, grid, range, &mut a);
    regular_spans(times, grid, range, step, &mut b);
    assert_eq!(a, b);
}

fn main() {
    let step = 30_000;
    for len in [0, 1, 5, 611, 621] {
        for phase in [-120_000, -15_000, 0, 17_000, 300_000] {
            for range in [1, 27_000, 30_000, 300_000, i64::MAX] {
                let times: Vec<_> = (0..len).map(|i| i * step + phase).collect();
                let grid: Vec<_> = (0..611).map(|i| i * step).collect();
                check(&times, &grid, range, step);
            }
        }
    }
    let grid: Vec<_> = (0..611).map(|i| i * step).collect();
    let complete: Vec<_> = (-10..611).map(|i| i * step).collect();
    let irregular: Vec<_> = complete
        .iter()
        .enumerate()
        .filter_map(|(i, &x)| (i != 300).then_some(x))
        .collect();
    let shifted: Vec<_> = complete.iter().map(|t| t + 14_000).collect();
    for (name, input) in [
        ("complete", complete),
        ("shifted", shifted),
        ("gap", irregular),
    ] {
        check(&input, &grid, 300_000, step);
        for typed in [false, true, true, false, false, true] {
            let mut output = Vec::with_capacity(611);
            let start = Instant::now();
            for _ in 0..35_000 {
                output.clear();
                if typed {
                    regular_spans(
                        black_box(&input),
                        black_box(&grid),
                        300_000,
                        step,
                        &mut output,
                    );
                } else {
                    cursor_spans(black_box(&input), black_box(&grid), 300_000, &mut output);
                }
                black_box(&output);
            }
            println!(
                "{name} regular={typed} {:.3} us/pass",
                start.elapsed().as_secs_f64() * 1e6 / 35_000.
            );
        }
    }
}
