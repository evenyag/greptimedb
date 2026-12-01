use std::hint::black_box;
use std::time::Instant;

fn main() {
    let series: Vec<Vec<i64>> = (0..512).map(|key| {
        (0..622).map(|row| key + row * 30_000 + row % 13).collect()
    }).collect();
    let ops = vec![0_u8; 622];
    for mode in ["output-order", "bulk-order", "bulk-ops"] {
        for _ in 0..3 {
            let start = Instant::now();
            let mut rows = 0;
            for _ in 0..100 {
                for data in black_box(&series) {
                    match mode {
                        "output-order" => assert!(data.windows(2).all(|p| p[0] < p[1])),
                        "bulk-order" => for block in data.chunks(104) {
                            assert!(block.windows(2).all(|p| p[0] < p[1]));
                        },
                        "bulk-ops" => for block in black_box(&ops).chunks(104) {
                            assert!(block.iter().all(|&op| op == 0));
                        },
                        _ => unreachable!(),
                    }
                    rows += data.len();
                }
            }
            println!("{mode} {:.3} ns/row", start.elapsed().as_secs_f64() * 1e9 / rows as f64);
        }
    }
}
