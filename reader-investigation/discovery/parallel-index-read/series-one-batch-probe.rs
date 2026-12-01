fn main() {
    let argv: Vec<_> = std::env::args().collect();
    let root = std::path::Path::new(&argv[1]);
    let table = argv[2].parse().unwrap();
    let file_inventory = std::fs::read(&argv[3]).unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let measure = |lookahead, verify| {
        let files = serde_json::from_slice(&file_inventory).unwrap();
        let (ms, groups) = runtime
            .block_on(mito2::test_util::load_series_one_batch_probe(root, files, table, lookahead))
            .unwrap();
        let output = mito2::test_util::bench_discovery_probe(&groups, true, verify).unwrap();
        (ms, output.1, output.2)
    };
    let reference = measure(false, true);
    let candidate = measure(true, true);
    assert_eq!((reference.1, reference.2), (candidate.1, candidate.2));
    println!("{} exact keys {:016x}", reference.1, reference.2);
    for arm in [false, true, true, false] {
        let samples = (0..10).map(|_| {
            let result = measure(arm, false);
            assert_eq!(result.1, reference.1);
            result.0
        }).collect::<Vec<_>>();
        println!("{arm} {samples:?}");
    }
}
