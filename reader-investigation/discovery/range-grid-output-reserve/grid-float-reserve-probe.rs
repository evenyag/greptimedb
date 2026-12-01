use std::{hint::black_box, time::Instant};

fn append<const MODE: u8>(input: &[Option<f64>]) -> (Vec<usize>, Vec<f64>) {
    let (mut indices, mut values) = (Vec::new(), Vec::new());
    for (batch, source) in input.chunks(512).enumerate() {
        let mut rows = source
            .iter()
            .enumerate()
            .filter_map(|(i, value)| value.map(|value| (batch * 512 + i, value)));
        let Some((i, value)) = rows.next() else {
            continue;
        };
        if MODE != 0 {
            let count = if MODE == 1 {
                source.len()
            } else {
                source.iter().filter(|value| value.is_some()).count()
            };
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
        println!(
            "density={density} retained={} capacity={}/{}",
            a.0.len(),
            a.0.capacity(),
            b.0.capacity()
        );
        for mode in [0, 1, 2, 2, 1, 0, 2, 0, 1] {
            let start = Instant::now();
            for _ in 0..70_000 {
                let result = if mode == 1 {
                    append::<1>(black_box(&input))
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
