const MAX_READ_GAP: u64 = 4 * 1024;
const MAX_READ_BYTES: u64 = 256 * 1024;

/// Allows bounded over-read to amortize filesystem and scheduling costs.
fn can_merge_ranges(previous: &std::ops::Range<u64>, next: &std::ops::Range<u64>) -> bool {
    next.start
        .checked_sub(previous.end)
        .is_some_and(|gap| gap <= MAX_READ_GAP)
        && next
            .end
            .checked_sub(previous.start)
            .is_some_and(|bytes| bytes <= MAX_READ_BYTES)
}

fn merge_read_ranges(ranges: &[std::ops::Range<u64>]) -> Vec<std::ops::Range<u64>> {
    let mut merged = Vec::new();
    merge_read_ranges_into(ranges, &mut merged);
    merged
}

/// [`merge_read_ranges`] into a caller-owned buffer, so a stream coalesces into one allocation.
fn merge_read_ranges_into(ranges: &[std::ops::Range<u64>], merged: &mut Vec<std::ops::Range<u64>>) {
    merged.clear();
    for range in ranges {
        if let Some(previous) = merged.last_mut()
            && can_merge_ranges(previous, range)
        {
            previous.end = range.end;
        } else {
            merged.push(range.clone());
        }
    }
}

use std::{collections::BTreeMap, hint::black_box, ops::Range, time::Instant};

fn current(columns: &[Range<u64>], ranges: &mut Vec<Range<u64>>, merged: &mut Vec<Range<u64>>) -> u64 {
    ranges.clear();
    ranges.extend_from_slice(columns);
    merge_read_ranges_into(ranges, merged);
    merged.iter().map(|r| r.end - r.start).sum::<u64>()
        - ranges.iter().map(|r| r.end - r.start).sum::<u64>()
}

fn streaming(columns: &[Range<u64>]) -> u64 {
    let mut gap = 0;
    let mut previous: Option<Range<u64>> = None;
    for next in columns {
        if let Some(range) = &mut previous
            && can_merge_ranges(range, next)
        {
            gap += next.start - range.end;
            range.end = next.end;
        } else {
            previous = Some(next.clone());
        }
    }
    gap
}

fn main() {
    let input = std::fs::read_to_string("dense-block-gap-ranges.tsv").unwrap();
    let mut tables = BTreeMap::<u32, Vec<[Range<u64>; 2]>>::new();
    for line in input.lines() {
        let mut fields = line.split_whitespace();
        let table = fields.next().unwrap().parse().unwrap();
        let mut range = || {
            let (start, end) = fields.next().unwrap().split_once(':').unwrap();
            start.parse().unwrap()..end.parse().unwrap()
        };
        tables.entry(table).or_default().push([range(), range()]);
    }
    let mut ranges = Vec::with_capacity(8);
    let mut merged = Vec::with_capacity(8);
    for (table, blocks) in tables {
        for block in &blocks {
            assert_eq!(current(block, &mut ranges, &mut merged), streaming(block));
        }
        let mut samples = [Vec::new(), Vec::new()];
        for trial in 0..11 {
            for arm in [trial % 2, 1 - trial % 2] {
                let start = Instant::now();
                let mut sum = 0;
                for _ in 0..32 {
                    for block in &blocks {
                        sum += if arm == 0 {
                            current(black_box(block), &mut ranges, &mut merged)
                        } else {
                            streaming(black_box(block))
                        };
                    }
                }
                black_box(sum);
                samples[arm].push(start.elapsed().as_secs_f64() * 1000.0 / 32.0);
            }
        }
        for arm in &mut samples { arm.sort_by(f64::total_cmp); }
        println!("{table}\t{}\t{:.4}\t{:.4}", blocks.len(), samples[0][5], samples[1][5]);
    }
}
