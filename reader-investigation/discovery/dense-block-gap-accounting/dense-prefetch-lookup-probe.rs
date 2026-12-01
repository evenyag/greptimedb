
use std::{cell::Cell, collections::BTreeMap, hint::black_box, time::Instant};

struct Prefetch<'a> {
    offsets: &'a [u64],
    next: Cell<usize>,
}

impl Prefetch<'_> {
    fn get(&self, offset: u64) -> Option<usize> {
        let next = self.next.get();
        let index = if self.offsets.get(next).is_some_and(|entry| *entry == offset) {
            next
        } else {
            self.offsets.binary_search(&offset).ok()?
        };
        self.next.set(index + 1);
        Some(index)
    }
}
fn main() {
    let input = std::fs::read_to_string("dense-block-gap-ranges.tsv").unwrap();
    let mut tables = BTreeMap::<u32, Vec<[u64; 2]>>::new();
    for line in input.lines() {
        let mut fields = line.split_whitespace();
        let table = fields.next().unwrap().parse().unwrap();
        let mut range = || {
            let (start, end) = fields.next().unwrap().split_once(':').unwrap();
            start.parse().unwrap()..end.parse().unwrap()
        };
        tables.entry(table).or_default().push([range().start, range().start]);
    }

    for (table, blocks) in tables {
        let windows: Vec<_> = blocks.chunks(128).map(|blocks| {
            let mut offsets: Vec<_> = blocks.iter().flatten().copied().collect();
            offsets.sort_unstable();
            offsets.dedup();
            (blocks, offsets)
        }).collect();
        let mut samples = [Vec::new(), Vec::new()];
        for trial in 0..11 {
            let mut totals = [0, 0];
            for arm in [trial % 2, 1 - trial % 2] {
                let start = Instant::now();
                for _ in 0..32 {
                    for (blocks, offsets) in &windows {
                        let cache = Prefetch { offsets, next: Cell::new(0) };
                        for &[time, value] in black_box(*blocks) {
                            let found = [cache.get(time), cache.get(value)];
                            if arm == 0 && found.iter().all(Option::is_some) {
                                totals[arm] += black_box(cache.get(time).unwrap() + cache.get(value).unwrap());
                            } else {
                                totals[arm] += black_box(found[0].unwrap() + found[1].unwrap());
                            }
                        }
                    }
                }
                samples[arm].push(start.elapsed().as_secs_f64() * 1000.0 / 32.0);
            }
            assert_eq!(totals[0], totals[1]);
            black_box(totals);
        }
        for arm in &mut samples { arm.sort_by(f64::total_cmp); }
        println!("{table}\t{}\t{:.4}\t{:.4}", blocks.len(), samples[0][5], samples[1][5]);
    }
}
