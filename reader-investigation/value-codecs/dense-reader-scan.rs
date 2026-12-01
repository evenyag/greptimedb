use std::fs::File;
use std::path::Path;

fn main() {
    let args: Vec<_> = std::env::args().collect();
    let root = Path::new(&args[1]);
    let file = serde_json::from_reader(File::open(&args[2]).unwrap()).unwrap();
    let table_id = args[3].parse().unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let results = runtime
        .block_on(mito2::test_util::bench_read_dense_samples(root, file, table_id, 12))
        .unwrap();
    println!("{}", serde_json::to_string(&results).unwrap());
}
