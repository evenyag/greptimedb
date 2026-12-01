use std::collections::HashMap;
use std::hint::black_box;
use std::time::Instant;

fn main() {
    for size in [32, 128, 384] {
        let ordered: Vec<(u64, usize)> = (0..size)
            .map(|i| ((i * 769 + (i % 5) * 71) as u64, i))
            .collect();
        let hashed: HashMap<_, _> = ordered.iter().copied().collect();
        let input: Vec<_> = ordered.iter().map(|&(key, idx)| {
            (key, std::sync::Arc::new(idx))
        }).collect();
        // Most projected chunks are consumed in file order. Revisit some earlier ones and
        // skip others to exercise the fallback used for a non-sequential projection.
        let requested: Vec<_> = ordered.iter().enumerate().filter(|(i, _)| i % 7 != 0)
            .flat_map(|(i, &(offset, _))| [Some(offset), (i > 2 && i % 13 == 0).then(|| ordered[i - 2].0)])
            .flatten().collect();
        let expected: usize = requested.iter().map(|offset| hashed[offset]).sum();
        for cursor_lookup in [false, true, true, false] {
            let start = Instant::now();
            for _ in 0..100_000 {
                let mut map = HashMap::new();
                let mut entries = Vec::new();
                if cursor_lookup {
                    entries.extend(black_box(&input).iter().cloned());
                } else {
                    map = black_box(&input).iter().cloned().collect::<HashMap<_, _>>();
                }
                let mut sum = 0;
                let mut cursor = 0;
                for &offset in black_box(&requested) {
                    let value = if cursor_lookup {
                        let entries = black_box(&entries);
                        if entries.get(cursor).is_some_and(|entry| entry.0 == offset) {
                            cursor += 1;
                            *entries[cursor - 1].1
                        } else {
                            let index = entries.binary_search_by_key(&offset, |entry| entry.0).unwrap();
                            cursor = index + 1;
                            *entries[index].1
                        }
                    } else {
                        *black_box(&map)[&offset]
                    };
                    sum += value;
                }
                assert_eq!(black_box(sum), expected);
            }
            println!("{size} entries cursor={cursor_lookup} {:.2} ns/requested column including window build and drops",
                     start.elapsed().as_secs_f64() * 1e9 / (100_000 * requested.len()) as f64);
        }
    }
}
