use std::hash::{Hash, Hasher};
use std::hint::black_box;
use std::time::Instant;

use api::v1::OpType;
use datatypes::arrow::array::{
    Array, BinaryArray, DictionaryArray, Float64Array, TimestampMillisecondArray, UInt8Array,
    UInt32Array,
};
use datatypes::arrow::buffer::Buffer;
use datatypes::arrow::datatypes::{SchemaRef, UInt32Type};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::series::raw::{RawSeriesChunk, RawTimestamps};
use datatypes::series::samples::{Samples, SeriesFields};
use futures::TryStreamExt;
use mito2::read::BoxedRecordBatchStream;
use mito2::read::flat_dedup::{FlatDedupReader, FlatLastRow};
use mito2::read::flat_merge::FlatMergeReader;

fn keys(batch: &RecordBatch) -> (&UInt32Array, &BinaryArray) {
    let array = batch
        .column(2)
        .as_any()
        .downcast_ref::<DictionaryArray<UInt32Type>>()
        .unwrap();
    (
        array.keys(),
        array
            .values()
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap(),
    )
}

fn timestamps(batch: &RecordBatch) -> &TimestampMillisecondArray {
    batch
        .column(1)
        .as_any()
        .downcast_ref::<TimestampMillisecondArray>()
        .unwrap()
}

fn buffer(values: &BinaryArray, index: usize) -> Buffer {
    let offsets = values.value_offsets();
    let start = offsets[index] as usize;
    values
        .values()
        .slice_with_length(start, offsets[index + 1] as usize - start)
}

fn raw(
    batch: &RecordBatch,
    row: usize,
    count: usize,
    key: Buffer,
    is_last: bool,
) -> RawSeriesChunk {
    let values = batch
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    RawSeriesChunk {
        primary_key: key,
        metric: None,
        time: RawTimestamps::try_new(timestamps(batch).values().slice(row, count)).unwrap(),
        fields: SeriesFields::one(Samples::from_float(values.slice(row, count))),
        is_last,
    }
}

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

#[allow(dead_code)]
fn parse_key(batch: &RecordBatch) -> &[u8] {
    let (_, values) = keys(batch);
    assert_eq!(values.len(), 1);
    values.value(0)
}

async fn arrow(
    schema: SchemaRef,
    iterators: Vec<BoxedRecordBatchStream>,
    out: &mut Output,
    use_prefix: bool,
    max_memory: usize,
) {
    if use_prefix {
        let mut reader = mito2::test_util::bench_flat_raw_float_merge(iterators, max_memory);
        while let Some(chunk) = reader.try_next().await.unwrap() {
            out.emit(chunk);
        }
        return;
    }
    let merge = FlatMergeReader::new(schema, iterators, 1024, None)
        .await
        .unwrap();
    let mut reader = Box::pin(
        FlatDedupReader::new(Box::pin(merge.into_stream()), FlatLastRow::new(true), None)
            .into_stream(),
    );
    let mut pending = None::<RawSeriesChunk>;
    while let Some(batch) = reader.try_next().await.unwrap() {
        let (indices, values) = keys(&batch);
        let mut start = 0;
        while start < batch.num_rows() {
            let wanted = indices.value(start);
            let len = indices.values()[start..]
                .iter()
                .take_while(|&&id| id == wanted)
                .count();
            let key = buffer(values, wanted as usize);
            if let Some(mut chunk) = pending.take() {
                chunk.is_last = chunk.primary_key.as_slice() != key.as_slice();
                out.emit(chunk);
            }
            pending = Some(raw(&batch, start, len, key, false));
            start += len;
        }
    }
    if let Some(mut chunk) = pending {
        chunk.is_last = true;
        out.emit(chunk);
    }
}

async fn check_ordering_cases() {
    use datatypes::arrow::array::UInt64Array;
    use datatypes::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use std::sync::Arc;

    let schema = Arc::new(Schema::new(vec![
        Field::new("value", DataType::Float64, false),
        Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
        Field::new(
            "__primary_key",
            DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Binary)),
            false,
        ),
        Field::new("__sequence", DataType::UInt64, false),
        Field::new("__op_type", DataType::UInt8, false),
    ]));
    let batch =
        |key: &[u8], times: Vec<i64>, sequence: Vec<u64>, values: Vec<f64>, deletes: Vec<bool>| {
            let dictionary = DictionaryArray::<UInt32Type>::new(
                UInt32Array::from_value(0, times.len()),
                Arc::new(BinaryArray::from_vec(vec![key])),
            );
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Float64Array::from(values)),
                    Arc::new(TimestampMillisecondArray::from(times)),
                    Arc::new(dictionary),
                    Arc::new(UInt64Array::from(sequence)),
                    Arc::new(UInt8Array::from_iter_values(deletes.into_iter().map(
                        |delete| {
                            if delete {
                                OpType::Delete as u8
                            } else {
                                OpType::Put as u8
                            }
                        },
                    ))),
                ],
            )
            .unwrap()
        };
    let inputs = [
        vec![
            batch(
                b"a",
                vec![1, 3, 5],
                vec![1, 4, 1],
                vec![1., 3., 5.],
                vec![false; 3],
            ),
            batch(
                b"b",
                vec![1, 3, 5],
                vec![1, 1, 1],
                vec![1., 3., 5.],
                vec![false; 3],
            ),
            batch(
                b"c",
                vec![1, 3, 5],
                vec![1, 1, 1],
                vec![1., 3., 5.],
                vec![false; 3],
            ),
        ],
        vec![
            batch(b"a", vec![3, 4], vec![4, 1], vec![33., 44.], vec![false; 2]),
            batch(
                b"b",
                vec![2, 3],
                vec![1, 2],
                vec![2., 3.],
                vec![false, true],
            ),
            batch(b"c", vec![3, 4], vec![4, 1], vec![33., 44.], vec![false; 2]),
        ],
    ];
    let inputs = || {
        inputs
            .iter()
            .cloned()
            .map(|batches| {
                Box::pin(futures::stream::iter(batches.into_iter().map(Ok)))
                    as BoxedRecordBatchStream
            })
            .collect::<Vec<_>>()
    };
    let mut reference = Output::new(true);
    arrow(schema.clone(), inputs(), &mut reference, false, usize::MAX).await;
    for pool_size in [1, 2, 3, 1024] {
        let mut direct = Output::new(true);
        arrow(schema.clone(), inputs(), &mut direct, true, pool_size).await;
        assert_eq!(
            reference.stats(),
            direct.stats(),
            "raw output batch size {pool_size}"
        );
    }
    println!("equal-sequence conflicts, tombstones, and series finality matched");
}

fn main() {
    let args: Vec<_> = std::env::args().collect();
    let region = std::path::Path::new(&args[1]);
    let table = args[2].parse().unwrap();
    let files = std::fs::read(&args[3]).unwrap();
    let max_memory = args.get(4).map_or(1024, |v| v.parse().unwrap());
    let run = |use_direct: bool, verify: bool| {
        let mut out = Output::new(verify);
        let files = &files;
        async move {
            let started = Instant::now();
            let (schema, inputs) = mito2::test_util::bench_native_sample_streams(
                region,
                serde_json::from_slice(files).unwrap(),
                table,
                true,
            )
            .await
            .unwrap();
            arrow(schema, inputs, &mut out, use_direct, max_memory).await;
            (started.elapsed().as_secs_f64() * 1000., out.stats(), 0)
        }
    };
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(check_ordering_cases());
    let (_, base, _) = rt.block_on(run(false, true));
    let (_, candidate, _) = rt.block_on(run(true, true));
    assert_eq!(base, candidate);
    println!("{} rows, {} series, {:016x}", base.0, base.1, base.2);
    for alternative in [false, true, true, false] {
        let samples = (0..5)
            .map(|_| {
                let (ms, result, _) = rt.block_on(run(alternative, false));
                assert_eq!((result.0, result.1), (base.0, base.1));
                ms
            })
            .collect::<Vec<_>>();
        println!("direct={alternative} {samples:?}");
    }
}
