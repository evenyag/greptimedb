use std::hash::{Hash, Hasher};
use std::hint::black_box;
use std::time::Instant;

use datatypes::arrow::array::Array;
use datatypes::series::raw::RawSeriesChunk;
use futures::TryStreamExt;

fn check(raw: &RawSeriesChunk, state: &mut impl Hasher, verify: bool) {
    if verify {
        use datatypes::series::samples::DenseSamplesRef;
        let Some(DenseSamplesRef::Float(values)) = raw.fields.as_slice()[0].dense() else {
            panic!("expected float");
        };
        for (row, &time) in raw.time.as_buffer().iter().enumerate() {
            let value = values.is_valid(row).then(|| values.value(row).to_bits());
            (raw.primary_key.as_slice(), time, value).hash(state);
        }
        if raw.is_last {
            ("closed", raw.primary_key.as_slice()).hash(state);
        }
    }
    black_box(raw);
}

struct Output {
    rows: usize,
    series: usize,
    digest: std::hash::DefaultHasher,
    verify: bool,
}
impl Output {
    fn new(verify: bool) -> Self {
        Self {
            rows: 0,
            series: 0,
            digest: Default::default(),
            verify,
        }
    }
    fn emit(&mut self, chunk: RawSeriesChunk) {
        self.rows += chunk.time.len();
        self.series += usize::from(chunk.is_last);
        check(&chunk, &mut self.digest, self.verify);
    }
    fn stats(&self) -> (usize, usize, u64) {
        (self.rows, self.series, self.digest.finish())
    }
}

fn main() {
    let args: Vec<_> = std::env::args().collect();
    let region = std::path::Path::new(&args[1]);
    let table = args[2].parse().unwrap();
    let files = std::fs::read(&args[3]).unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(mito2::test_util::exercise_raw_bulk_run());
    rt.block_on(mito2::test_util::exercise_raw_input_mixed_keys());
    let keys = rt
        .block_on(mito2::test_util::read_probe_exact_keys(
            region, serde_json::from_slice(&files).unwrap(), table,
        ))
        .unwrap();
    assert!(keys.len() > 0);
    println!("{} selected exact keys", keys.len());
    let run = |verify: bool| {
        let mut out = Output::new(verify);
        let files = &files;
        let keys = keys.clone();
        async move {
            let started = Instant::now();
            let mut stream = mito2::test_util::bench_native_raw_inputs(
                region,
                serde_json::from_slice(files).unwrap(),
                table,
                true,
                keys,
            )
            .await
            .unwrap();
            while let Some(chunk) = stream.try_next().await.unwrap() {
                out.emit(chunk);
            }
            (started.elapsed().as_secs_f64() * 1000., out.stats(), 0)
        }
    };
    let (_, base, _) = rt.block_on(run(true));
    println!("{} rows, {} series, {:016x}", base.0, base.1, base.2);
    let samples = (0..5)
        .map(|_| {
            let (ms, result, _) = rt.block_on(run(false));
            assert_eq!((result.0, result.1), (base.0, base.1));
            ms
        })
        .collect::<Vec<_>>();
    println!("timings {samples:?}");
}
