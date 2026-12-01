use std::fs::File;
use std::path::Path;
use std::time::Instant;

fn main() {
    let args: Vec<_> = std::env::args().collect();
    assert_eq!(args.len(), 3);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    for attempt in 0..6 {
        let file = serde_json::from_reader(File::open(&args[2]).unwrap()).unwrap();
        let start = Instant::now();
        let (rows, blocks, digest) = runtime
            .block_on(mito2::test_util::bench_shuffled_float_scan(
                Path::new(&args[1]),
                file,
                attempt == 0,
            ))
            .unwrap();
        println!("{attempt} {rows} {blocks} {digest:016x} {:.3}", start.elapsed().as_secs_f64() * 1000.0);
    }
}
