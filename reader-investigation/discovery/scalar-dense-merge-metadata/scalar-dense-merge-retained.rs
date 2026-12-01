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
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    runtime.block_on(async {
        for trial in 0..7 {
            let selection = mito2::test_util::read_probe_exact_keys(
                region, serde_json::from_slice(&files).unwrap(), table,
            ).await.unwrap();
            let verify = trial == 0;
            let mut output = Output::new(verify);
            let scalar_before = mito2::test_util::bench_scalar_put_blocks();
            let io_before = mito2::test_util::bench_samples_read_counters();
            let stages_before = mito2::test_util::bench_samples_stage_seconds();
            let started = Instant::now();
            let mut stream = mito2::test_util::bench_native_raw_inputs(
                region, serde_json::from_slice(&files).unwrap(), table, true, selection,
            ).await.unwrap();
            while let Some(chunk) = stream.try_next().await.unwrap() {
                output.emit(chunk);
            }
            let elapsed = started.elapsed().as_secs_f64() * 1000.0;
            let (rows, series, digest) = output.stats();
            assert!(rows > 0 && series > 0);
            let io = mito2::test_util::bench_samples_read_counters();
            let stages = mito2::test_util::bench_samples_stage_seconds();
            let scalar = mito2::test_util::bench_scalar_put_blocks() - scalar_before;
            println!("{trial} {rows} {series} {digest:016x} {elapsed:.3} {scalar} {:?} {:?}",
                std::array::from_fn::<_, 4, _>(|i| io[i] - io_before[i]),
                std::array::from_fn::<_, 7, _>(|i| 1000.0 * (stages[i] - stages_before[i])));

        }
    });
}
