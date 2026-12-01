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

struct Output {
    rows: usize,
    series: usize,
    digest: std::hash::DefaultHasher,
    verify: bool,
}
impl Output {
    fn new(verify: bool) -> Self {
        Self { rows: 0, series: 0, digest: Default::default(), verify }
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

fn parse_key(batch: &RecordBatch) -> &[u8] {
    let (_, values) = keys(batch);
    assert_eq!(values.len(), 1);
    values.value(0)
}

async fn arrow(input: &[Vec<RecordBatch>], out: &mut Output) -> f64 {
    let iterators: Vec<BoxedRecordBatchStream> = input.iter().cloned()
        .map(|source| Box::pin(futures::stream::iter(source.into_iter().map(Ok))) as _)
        .collect();
    let began = Instant::now();
    let schema = input.iter().find_map(|s| s.first()).unwrap().schema();
    let merge = FlatMergeReader::new(schema, iterators, 1024, None).await.unwrap();
    let reader = FlatDedupReader::new(Box::pin(merge.into_stream()), FlatLastRow::new(true), None);
    let mut reader = Box::pin(reader.into_stream());
    let mut pending = None::<RawSeriesChunk>;
    while let Some(batch) = reader.try_next().await.unwrap() {
        let (indices, values) = keys(&batch);
        let mut start = 0;
        while start < batch.num_rows() {
            let wanted = indices.value(start);
            let len = indices.values()[start..].iter().take_while(|&&id| id == wanted).count();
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
    began.elapsed().as_secs_f64()*1000.
}

async fn direct(input: &[Vec<RecordBatch>], out: &mut Output) -> (f64, usize) {
    let begin = Instant::now();
    let mut fallback_groups = 0;
    let mut positions = vec![0; input.len()];
    let mut current = Vec::with_capacity(input.len());
    let mut runs = Vec::with_capacity(input.len());
    loop {
        let Some(winning_key) = input.iter().zip(&positions).filter_map(|(file, position)| {
            file.get(*position).map(parse_key)
        }).min() else { break };

        for (file, (source, position)) in input.iter().zip(&mut positions).enumerate() {
            while let Some(batch) = source.get(*position).filter(|batch| parse_key(batch) == winning_key) {
                current.push((file, batch));
                runs.push(batch);
                *position += 1;
            }
        }
        runs.sort_unstable_by_key(|run| timestamps(run).value(0));
        let no_overlaps = runs.windows(2).all(|pair| {
            let previous = timestamps(pair[0]);
            previous.value(previous.len() - 1) < timestamps(pair[1]).value(0)
        });
        let all_puts = runs.iter().all(|run| {
            let ops = run.column(4).as_any().downcast_ref::<UInt8Array>().unwrap();
            !ops.values().contains(&(OpType::Delete as u8))
        });
        let strict_times = runs.iter().all(|run| {
            timestamps(run).values().windows(2).all(|pair| pair[0] < pair[1])
        });
        if no_overlaps && all_puts && strict_times {
            let (_, values) = keys(runs[0]);
            let primary = buffer(values, 0);
            for (i, run) in runs.iter().enumerate() {
                out.emit(raw(run, 0, run.num_rows(), primary.clone(), i == runs.len()-1));
            }
        } else {
            fallback_groups += 1;
            let mut fragments = vec![Vec::new(); input.len()];
            for (file, batch) in &current {
                fragments[*file].push((*batch).clone());
            }
            arrow(&fragments, out).await;
        }
        current.clear();
        runs.clear();
    }
    (begin.elapsed().as_secs_f64()*1000., fallback_groups)
}

fn input_case(input: &[Vec<RecordBatch>], kind: &str) -> Vec<Vec<RecordBatch>> {
    let mut sources = input.to_vec();
    if kind == "dense" {
        return sources;
    }
    for (file, source) in sources.iter_mut().enumerate() {
        let mut index = 0;
        source.retain(|_| {
            let retained = (index + file) % 11 != 0;
            index += 1;
            retained
        });
    }
    if kind == "mixed" {
        let sparse = input[0].iter().enumerate().filter_map(|(index, block)| {
            if index % 7 != 0 { return None; }
            let row = block.slice(block.num_rows() / 2, 1);
            let mut cols = row.columns().to_vec();
            cols[3] = Arc::new(UInt64Array::from_value(u64::MAX, 1));
            if index % 3 == 0 {
                cols[4] = Arc::new(UInt8Array::from_value(OpType::Delete as u8, 1));
            }
            Some(RecordBatch::try_new(row.schema(), cols).unwrap())
        }).collect();
        sources.push(sparse);
    }
    sources
}

fn main() {
    let fixture = std::fs::read(std::env::args().nth(1).unwrap()).unwrap();
    let input = input(&fixture);
    drop(fixture);
    let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
    for kind in ["dense", "missing", "mixed"] {
        let sources = input_case(&input, kind);
        let mut reference = Output::new(true);
        let mut candidate = Output::new(true);
        rt.block_on(arrow(&sources, &mut reference));
        let (_, fallbacks) = rt.block_on(direct(&sources, &mut candidate));
        assert_eq!(reference.stats(), candidate.stats());
        let (rows, series, digest) = reference.stats();
        println!("{kind}: {rows} rows, {series} series, {fallbacks} fallback groups, {digest:016x}");
        for alternative in [false, true, true, false] {
            let samples = (0..5).map(|_| {
                let mut output = Output::new(false);
                let ms = if alternative {
                    let (ms, n) = rt.block_on(direct(&sources, &mut output));
                    assert_eq!(n, fallbacks);
                    ms
                } else {
                    rt.block_on(arrow(&sources, &mut output))
                };
                assert_eq!((output.rows, output.series), (rows, series));
                ms
            }).collect::<Vec<_>>();
            println!("{kind} direct={alternative} {samples:?}");
        }
    }
}
