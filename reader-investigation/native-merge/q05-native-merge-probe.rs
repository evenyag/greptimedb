use std::hash::{Hash, Hasher};
use std::hint::black_box;
use std::sync::Arc;
use std::time::Instant;

use api::v1::OpType;
use datatypes::arrow::array::{
    Array, BinaryArray, DictionaryArray, Float64Array, TimestampMillisecondArray, UInt8Array,
    UInt32Array, UInt64Array,
};
use datatypes::arrow::buffer::Buffer;
use datatypes::arrow::datatypes::{DataType, Field, Schema, TimeUnit, UInt32Type};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::series::raw::{RawSeriesChunk, RawTimestamps};
use datatypes::series::samples::{Samples, SeriesFields};
use futures::TryStreamExt;
use mito2::read::BoxedRecordBatchStream;
use mito2::read::flat_dedup::{FlatDedupReader, FlatLastRow};
use mito2::read::flat_merge::FlatMergeReader;

fn read<const N: usize>(bytes: &mut &[u8]) -> [u8; N] {
    let (data, tail) = bytes.split_at(N);
    *bytes = tail;
    data.try_into().unwrap()
}

fn input(mut input: &[u8]) -> Vec<Vec<RecordBatch>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("value", DataType::Float64, false),
        Field::new("timestamp", DataType::Timestamp(TimeUnit::Millisecond, None), false),
        Field::new("__primary_key", DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Binary)), false),
        Field::new("__sequence", DataType::UInt64, false),
        Field::new("__op_type", DataType::UInt8, false),
    ]));
    let files = u32::from_le_bytes(read(&mut input));
    let sources = (0..files).map(|_| {
        let blocks = u32::from_le_bytes(read(&mut input));
        (0..blocks).map(|_| {
            let length = u32::from_le_bytes(read(&mut input)) as usize;
            let rows = u32::from_le_bytes(read(&mut input)) as usize;
            let first = i64::from_le_bytes(read(&mut input));
            let step = i64::from_le_bytes(read(&mut input));
            let (key, rest) = input.split_at(length);
            input = rest;
            let value = Float64Array::from_iter_values((0..rows)
                .map(|_| f64::from_bits(u64::from_le_bytes(read(&mut input)))));
            let sequence = UInt64Array::from_iter_values((0..rows)
                .map(|_| u64::from_le_bytes(read(&mut input))));
            let times = TimestampMillisecondArray::from_iter_values((0..rows)
                .map(|i| first + i as i64 * step));
            let key = DictionaryArray::<UInt32Type>::new(
                UInt32Array::from_value(0, rows),
                Arc::new(BinaryArray::from_vec(vec![key])),
            );
            RecordBatch::try_new(schema.clone(), vec![
                Arc::new(value), Arc::new(times), Arc::new(key), Arc::new(sequence),
                Arc::new(UInt8Array::from_value(OpType::Put as u8, rows)),
            ]).unwrap()
        }).collect::<Vec<_>>()
    }).collect();
    assert!(input.is_empty());
    sources
}

fn keys(batch: &RecordBatch) -> (&UInt32Array, &BinaryArray) {
    let array = batch.column(2).as_any().downcast_ref::<DictionaryArray<UInt32Type>>().unwrap();
    (array.keys(), array.values().as_any().downcast_ref::<BinaryArray>().unwrap())
}

fn timestamps(batch: &RecordBatch) -> &TimestampMillisecondArray {
    batch.column(1).as_any().downcast_ref::<TimestampMillisecondArray>().unwrap()
}

fn buffer(values: &BinaryArray, index: usize) -> Buffer {
    let offsets = values.value_offsets();
    let start = offsets[index] as usize;
    values.values().slice_with_length(start, offsets[index+1] as usize - start)
}

fn raw(batch: &RecordBatch, row: usize, count: usize, key: Buffer, is_last: bool) -> RawSeriesChunk {
    let values = batch.column(0).as_any().downcast_ref::<Float64Array>().unwrap();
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
        for (&time, &value) in raw.time.as_buffer().iter().zip(values.values().iter()) {
            (raw.primary_key.as_slice(), time, value.to_bits()).hash(state);
        }
    }
    black_box(raw);
}

async fn arrow(input: &[Vec<RecordBatch>], verify: bool) -> (f64, usize, usize, u64) {
    let iterators: Vec<BoxedRecordBatchStream> = input.iter().cloned()
        .map(|source| Box::pin(futures::stream::iter(source.into_iter().map(Ok))) as _)
        .collect();
    let began = Instant::now();
    let merge = FlatMergeReader::new(input[0][0].schema(), iterators, 1024, None).await.unwrap();
    let reader = FlatDedupReader::new(Box::pin(merge.into_stream()), FlatLastRow::new(true), None);
    let mut reader = Box::pin(reader.into_stream());
    let mut pending = None::<RawSeriesChunk>;
    let mut total = 0;
    let mut series = 0;
    let mut digest = std::hash::DefaultHasher::new();
    while let Some(batch) = reader.try_next().await.unwrap() {
        let (indices, values) = keys(&batch);
        let mut start = 0;
        while start < batch.num_rows() {
            let wanted = indices.value(start);
            let len = indices.values()[start..].iter().take_while(|&&id| id == wanted).count();
            let key = buffer(values, wanted as usize);
            if let Some(mut chunk) = pending.take() {
                chunk.is_last = chunk.primary_key.as_slice() != key.as_slice();
                series += usize::from(chunk.is_last);
                check(&chunk, &mut digest, verify);
            }
            pending = Some(raw(&batch, start, len, key, false));
            start += len;
            total += len;
        }
    }
    if let Some(mut chunk) = pending {
        chunk.is_last = true;
        series += 1;
        check(&chunk, &mut digest, verify);
    }
    (began.elapsed().as_secs_f64()*1000., total, series, digest.finish())
}

fn direct(input: &[Vec<RecordBatch>], verify: bool) -> (f64, usize, usize, u64) {
    let began = Instant::now();
    let mut total = 0;
    let mut digest = std::hash::DefaultHasher::new();
    assert_eq!(input.len(), 6);
    for index in 0..input[0].len() {
        let mut runs: [&RecordBatch; 6] = std::array::from_fn(|file| &input[file][index]);
        runs.sort_unstable_by_key(|run| timestamps(run).value(0));
        let (_, common_key) = keys(runs[0]);
        let primary = buffer(common_key, 0);
        let mut end = None;
        for (i, run) in runs.iter().enumerate() {
            let (ids, value) = keys(run);
            let times = timestamps(run);
            assert_eq!(value.len(), 1);
            assert_eq!(ids.null_count(), 0);
            assert_eq!(value.value(0), primary.as_slice());
            assert!(end.is_none_or(|end| end < times.value(0)));
            let operations = run.column(4).as_any().downcast_ref::<UInt8Array>().unwrap();
            assert!(!operations.values().contains(&(OpType::Delete as u8)));
            let len = times.len();
            let chunk = raw(run, 0, len, primary.clone(), i == runs.len()-1);
            end = Some(times.value(len-1));
            total += len;
            check(&chunk, &mut digest, verify);
        }
    }
    (began.elapsed().as_secs_f64()*1000., total, input[0].len(), digest.finish())
}

fn main() {
    let fixture = std::fs::read(std::env::args().nth(1).unwrap()).unwrap();
    let sources = input(&fixture);
    drop(fixture);
    let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
    let (_, rows, series, digest) = rt.block_on(arrow(&sources, true));
    let (_, drows, dseries, ddigest) = direct(&sources, true);
    assert_eq!((rows, series, digest), (drows, dseries, ddigest));
    println!("{rows} rows {series} series {digest:016x}");
    for alternative in [false, true, true, false] {
        let samples = (0..7).map(|_| {
            let (ms, n, keys, _) = if alternative {
                direct(&sources, false)
            } else {
                rt.block_on(arrow(&sources, false))
            };
            assert_eq!((n, keys), (rows, series));
            ms
        }).collect::<Vec<_>>();
        println!("direct={alternative} {samples:?}");
    }
}
