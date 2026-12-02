use std::{hint::black_box, time::Instant};

fn append<const MODE: u8>(input: &[Option<f64>]) -> (Vec<usize>, Vec<f64>) {
    let (mut indices, mut values) = (Vec::new(), Vec::new());
    let grid: Vec<_> = (0..input.len()).collect();
    for (batch, (source, grid)) in input.chunks(512).zip(grid.chunks(512)).enumerate() {
        let mut rows = source
            .iter()
            .enumerate()
            .filter_map(|(i, value)| value.map(|value| (batch * 512 + i, value)));
        let Some((i, value)) = rows.next() else {
            continue;
        };
        if indices.capacity() - indices.len() < source.len()
            || values.capacity() - values.len() < source.len()
        {
            let count = source.iter().filter(|value| value.is_some()).count();
            if MODE == 3 && count == source.len() {
                indices.extend_from_slice(grid);
                values.extend(source.iter().map(|value| value.unwrap_or_default()));
                continue;
            }
            indices.reserve(count);
            values.reserve(count);
        }
        indices.push(i);
        values.push(value);
        for (i, value) in rows {
            indices.push(i);
            values.push(value);
        }
    }
    (indices, values)
}

fn main() {
    for density in [100, 95, 25] {
        let input: Vec<_> = (0..611)
            .map(|i| (i % 100 < density).then_some(i as f64))
            .collect();
        let a = append::<0>(&input);
        let b = append::<1>(&input);
        assert_eq!(a, b);
        assert_eq!(a, append::<2>(&input));
        assert_eq!(a, append::<3>(&input));
        println!(
            "density={density} retained={} capacity={}/{}",
            a.0.len(),
            a.0.capacity(),
            b.0.capacity()
        );
        for mode in [2, 3, 3, 2, 2, 3, 3, 2] {
            let start = Instant::now();
            for _ in 0..70_000 {
                let result = if mode == 1 {
                    append::<1>(black_box(&input))
                } else if mode == 3 {
                    append::<3>(black_box(&input))
                } else if mode == 2 {
                    append::<2>(black_box(&input))
                } else {
                    append::<0>(black_box(&input))
                };
                black_box(result);
            }
            println!(
                "mode={mode} {:.2} ns/series",
                start.elapsed().as_nanos() as f64 / 70_000.0
            );
        }
    }
}
