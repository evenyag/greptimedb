fn main() {
    let args: Vec<_> = std::env::args().collect();
    let root = std::path::Path::new(&args[1]);
    let table = args[2].parse().unwrap();
    let files = serde_json::from_reader(std::fs::File::open(&args[3]).unwrap()).unwrap();
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let groups = rt.block_on(mito2::test_util::load_discovery_probe(root, files, table)).unwrap();
    for group in &groups {
        println!("batches {:?}", group.iter().map(|b| b.num_rows()).collect::<Vec<_>>());
    }
    let exemplar = groups.iter().flatten().find(|batch| batch.num_rows() > 0).unwrap().slice(0, 1);
    let mut columns = exemplar.columns().to_vec();
    let original = columns[3].as_any().downcast_ref::<datatypes::arrow::array::StringArray>().unwrap();
    let different = format!("{}_tsid_collision", original.value(0));
    columns[3] = std::sync::Arc::new(datatypes::arrow::array::StringArray::from(vec![different.as_str()]));
    let partner = datatypes::arrow::record_batch::RecordBatch::try_new(exemplar.schema(), columns).unwrap();
    let synthetic = vec![vec![exemplar.clone()], vec![exemplar], vec![partner]];
    let synthetic_base = mito2::test_util::bench_discovery_probe(&synthetic, false, true).unwrap();
    let synthetic_candidate = mito2::test_util::bench_discovery_probe(&synthetic, true, true).unwrap();
    assert_eq!((synthetic_base.1, synthetic_base.2), (2, synthetic_candidate.2));
    assert_eq!(synthetic_candidate.1, 2);
    assert_eq!(synthetic_candidate.4, 1);
    let base = mito2::test_util::bench_discovery_probe(&groups, false, true).unwrap();
    let candidate = mito2::test_util::bench_discovery_probe(&groups, true, true).unwrap();
    assert_eq!((base.1, base.2), (candidate.1, candidate.2));
    println!("{} exact keys {:016x}, encoded bytes {} -> {}, skipped batches {}", base.1, base.2, base.3, candidate.3, candidate.4);
    for arm in [false,true,true,false] {
        let measurements = (0..10).map(|_| mito2::test_util::bench_discovery_probe(&groups, arm, false).unwrap().0).collect::<Vec<_>>();
        println!("{arm} {measurements:?}");
    }
}
