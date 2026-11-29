// Copyright 2023 Greptime Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Profile the SST writers in isolation using a retained Parquet fixture.

mod writer_fixture;

use std::env;
use std::fs::File;
use std::path::PathBuf;
use std::sync::Arc;

use mito2::access_layer::{Metrics, WriteType};
use mito2::sst::FormatType;
use mito2::sst::file::FileMeta;
use mito2::sst::parquet::WriteOptions;
use mito2::test_util::{read_narthex_sst_fixture, verify_narthex_series_fixture};
use store_api::metadata::RegionMetadata;
use writer_fixture::{prepare_fixture_write, read_parquet_fixture};

fn main() {
    let mut args = env::args_os().skip(1);
    let fixture = PathBuf::from(args.next().expect("expected a Parquet fixture path"));
    let operation = args.next();
    if operation
        .as_deref()
        .is_some_and(|value| value == "verify-write")
    {
        use datatypes::arrow::compute::cast;
        use datatypes::arrow::datatypes::DataType;
        use mito2::test_util::bench_file_meta;

        assert!(args.next().is_none());
        let (metadata, input) = read_parquet_fixture(&fixture);
        let expected = input.iter().map(|batch| batch.num_rows()).sum::<usize>();
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let (env, layer, request) = prepare_fixture_write(
                &metadata,
                &input,
                FormatType::Narthex,
                env::var_os("MITO_BENCH_VERIFY_PAGED_KEYS").is_some(),
            )
            .await;
            let files = layer
                .write_sst(
                    request,
                    &WriteOptions::default(),
                    &mut Metrics::new(WriteType::Flush),
                )
                .await
                .unwrap();
            assert_eq!(files.len(), 1);
            let region = env
                .data_home()
                .join("data")
                .join(layer.build_region_dir(metadata.region_id));
            let output = read_narthex_sst_fixture(
                &region,
                bench_file_meta(metadata.region_id, &files[0]),
                &metadata,
                expected + 1,
            )
            .await;
            assert_eq!(input.len(), output.len());
            for (before, after) in input.iter().zip(&output) {
                assert_eq!(before.num_rows(), after.num_rows());
                for (field, actual) in after.schema().fields().iter().zip(after.columns()) {
                    let expected = before.column_by_name(field.name()).unwrap();
                    if field.name() == "__primary_key" {
                        assert_eq!(
                            cast(expected, &DataType::Binary).unwrap().to_data(),
                            cast(actual, &DataType::Binary).unwrap().to_data(),
                        );
                    } else {
                        assert_eq!(expected.to_data(), actual.to_data(), "{}", field.name());
                    }
                }
            }
            eprintln!(
                "Verified {expected} decoded rows and exact keys, SST bytes {}",
                files[0].file_size
            );
        });
        return;
    }
    if operation
        .as_deref()
        .is_some_and(|value| value == "verify-series")
    {
        assert!(args.next().is_none());
        #[derive(serde::Deserialize)]
        struct SeriesFixture {
            region_path: PathBuf,
            file: FileMeta,
        }
        let fixture: SeriesFixture = serde_json::from_reader(File::open(fixture).unwrap()).unwrap();
        tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(verify_narthex_series_fixture(
                &fixture.region_path,
                fixture.file,
            ));
        eprintln!("Verified the first exact key from the retained series fixture");
        return;
    }
    if operation.as_deref().is_some_and(|value| value == "verify") {
        assert!(args.next().is_none());
        #[derive(serde::Deserialize)]
        struct Fixture {
            region_path: PathBuf,
            metadata: Arc<RegionMetadata>,
            file: FileMeta,
        }
        let fixture: Fixture = serde_json::from_reader(File::open(fixture).unwrap()).unwrap();
        let expected = (fixture.file.num_rows as usize).min(10_000);
        let batches = tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(read_narthex_sst_fixture(
                &fixture.region_path,
                fixture.file,
                &fixture.metadata,
                expected,
            ));
        assert!(expected > 0);
        let decoded = batches.iter().map(|batch| batch.num_rows()).sum::<usize>();
        assert_eq!(decoded, expected);
        eprintln!("Verified {decoded} rows from the retained samples fixture");
        return;
    }
    let format = match operation.as_deref().and_then(|value| value.to_str()) {
        Some("parquet") => FormatType::Flat,
        Some("narthex") => FormatType::Narthex,
        _ => panic!("expected parquet or narthex"),
    };
    let output = PathBuf::from(args.next().expect("expected a flamegraph output path"));
    let samples: usize = args
        .next()
        .expect("expected a sample count")
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(samples > 0 && args.next().is_none());
    let (metadata, batches) = read_parquet_fixture(&fixture);
    let rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let mut inputs = Vec::with_capacity(samples);
        for _ in 0..samples {
            inputs.push(prepare_fixture_write(&metadata, &batches, format, false).await);
        }
        let profiler = if let Some(gate) = env::var_os("MITO_WRITER_PERF_GATE") {
            let gate = PathBuf::from(gate);
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
            std::fs::write(gate.join("ready"), std::process::id().to_string()).unwrap();
            while !gate.join("start").exists() {
                assert!(std::time::Instant::now() < deadline, "perf did not start");
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            None
        } else {
            Some(
                pprof::ProfilerGuardBuilder::default()
                    .frequency(99)
                    .blocklist(&["libc", "libgcc", "pthread", "vdso"])
                    .build()
                    .expect("start writer CPU profiler"),
            )
        };
        let mut written = 0;
        let mut keepalive = Vec::with_capacity(samples);
        for (env, layer, request) in inputs {
            let mut metrics = Metrics::new(WriteType::Flush);
            let files = layer
                .write_sst(request, &WriteOptions::default(), &mut metrics)
                .await
                .unwrap();
            written += files.iter().map(|file| file.num_rows).sum::<usize>();
            keepalive.push((env, layer));
        }
        if let Some(profiler) = profiler {
            let report = profiler.report().build().expect("build writer CPU report");
            drop(profiler);
            report
                .flamegraph(File::create(output).unwrap())
                .expect("write flamegraph");
        }
        assert_eq!(written, rows * samples);
        eprintln!("Profiled {samples} writes of {rows} rows");
        drop(keepalive);
    });
}
