use std::path::PathBuf;
use std::time::Instant;

async fn scan(
    root: &PathBuf,
    table: u32,
    input: &[serde_json::Value],
    parallel: bool,
    verify: bool,
) -> (f64, usize, u64) {
    let files = input.to_vec();
    let started = Instant::now();
    let mut groups = Vec::new();
    if parallel {
        let mut pending = std::collections::VecDeque::<tokio::task::JoinHandle<_>>::new();
        for file in files {
            if pending.len() == 2 {
                groups.extend(pending.pop_front().unwrap().await.unwrap());
            }
            let root = root.clone();
            pending.push_back(tokio::spawn(async move {
                let meta = serde_json::from_value(file).unwrap();
                mito2::test_util::load_discovery_probe(&root, vec![meta], table)
                    .await
                    .unwrap()
            }));
        }
        while let Some(task) = pending.pop_front() {
            groups.extend(task.await.unwrap());
        }
    } else {
        for file in files {
            let meta = serde_json::from_value(file).unwrap();
            groups.extend(
                mito2::test_util::load_discovery_probe(root, vec![meta], table)
                    .await
                    .unwrap(),
            );
        }
    }
    let elapsed = started.elapsed().as_secs_f64() * 1_000.;
    let result = mito2::test_util::bench_discovery_probe(&groups, true, verify).unwrap();
    (elapsed, result.1, result.2)
}

fn main() {
    let args: Vec<_> = std::env::args().collect();
    let root = PathBuf::from(&args[1]);
    let table = args[2].parse().unwrap();
    let files: Vec<serde_json::Value> =
        serde_json::from_reader(std::fs::File::open(&args[3]).unwrap()).unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let base = runtime.block_on(scan(&root, table, &files, false, true));
    let candidate = runtime.block_on(scan(&root, table, &files, true, true));
    assert_eq!((base.1, base.2), (candidate.1, candidate.2));
    println!("{} exact keys {:016x}", base.1, base.2);
    for parallel in [false, true, true, false] {
        let runs: Vec<_> = (0..10).map(|_| {
            let result = runtime.block_on(scan(&root, table, &files, parallel, false));
            assert_eq!(result.1, base.1);
            result.0
        }).collect();
        println!("{parallel} {runs:?}");
    }
}
