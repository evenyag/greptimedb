use std::hash::{Hash, Hasher};
use std::hint::black_box;
use std::time::Instant;

use api::v1::OpType;
use datatypes::arrow::array::{
    Array, BinaryArray, DictionaryArray, Float64Array, TimestampMillisecondArray, UInt8Array,
    UInt32Array, UInt64Array,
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

async fn arrow(schema: SchemaRef, iterators: Vec<BoxedRecordBatchStream>, out: &mut Output) {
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
}

fn sequence(batch: &RecordBatch, row: usize) -> u64 {
    batch.column(3).as_any().downcast_ref::<UInt64Array>().unwrap().value(row)
}

fn sample_value(batch: &RecordBatch, row: usize) -> Option<u64> {
    let column = batch.column(0).as_any().downcast_ref::<Float64Array>().unwrap();
    column.is_valid(row).then(|| column.value(row).to_bits())
}

/// Appends all rows strictly before the next competing timestamp, resolving only tied heads.
fn prefixes(
    held: &[(usize, RecordBatch)],
    positions: &mut Vec<usize>,
    output: &mut Vec<(usize, usize, usize)>,
) -> bool {
    positions.clear();
    positions.resize(held.len(), 0);
    output.clear();
    let mut distinct_from_overlaps = 0;
    loop {
        if output.len() > 96 {
            return false;
        }
        let mut winner = None::<(i64, usize)>;
        let mut second_time = i64::MAX;
        for (i, ((_, run), &pos)) in held.iter().zip(positions.iter()).enumerate() {
            if pos == run.num_rows() {
                continue;
            }
            let timestamp = timestamps(run).value(pos);
            if winner.is_none_or(|(earliest, _)| timestamp < earliest) {
                if let Some((last, _)) = winner {
                    second_time = last;
                }
                winner = Some((timestamp, i));
            } else {
                second_time = second_time.min(timestamp);
            }
        }
        let Some((time, mut index)) = winner else { return true };

        let start = positions[index];
        let times = timestamps(&held[index].1).values();
        if time != second_time || second_time == i64::MAX {
            let len = if times.last().unwrap() < &second_time {
                times.len() - start
            } else {
                times[start..].partition_point(|&value| value < second_time)
            };
            if len > 0 {
                append_prefix(output, index, start, len);
                positions[index] += len;
                continue;
            }
        }

        // Equal timestamps must use the greatest sequence. Equal-sequence, conflicting values
        // are kept in the generic reader so it retains its established tie-breaking semantics.
        let mut winning_sequence = sequence(&held[index].1, start);
        for (i, ((_, run), &pos)) in held.iter().zip(positions.iter()).enumerate() {
            if pos == run.num_rows() || timestamps(run).value(pos) != time {
                continue;
            }
            let contender = sequence(run, pos);
            if contender > winning_sequence {
                index = i;
                winning_sequence = contender;
            } else if contender == winning_sequence
                && sample_value(run, pos) != sample_value(&held[index].1, positions[index])
            {
                return false;
            }
        }
        append_prefix(output, index, positions[index], 1);
        for ((_, run), pos) in held.iter().zip(positions.iter_mut()) {
            if *pos < run.num_rows() && timestamps(run).value(*pos) == time {
                *pos += 1;
            }
        }
        distinct_from_overlaps += 1;
        // Bound work and avoid emitting many tiny slices on genuinely interleaved input.
        if distinct_from_overlaps > 64 {
            return false;
        }
    }
}

fn append_prefix(output: &mut Vec<(usize, usize, usize)>, index: usize, start: usize, len: usize) {
    if let Some((previous, at, count)) = output.last_mut()
        && *previous == index && *at + *count == start
    {
        *count += len;
    } else {
        output.push((index, start, len));
    }
}

async fn direct(schema: SchemaRef, mut streams: Vec<BoxedRecordBatchStream>, out: &mut Output) -> usize {
    let mut heads = Vec::with_capacity(streams.len());
    let mut held = Vec::with_capacity(streams.len() + 8);
    let mut order = Vec::with_capacity(streams.len() + 8);
    let mut fallbacks = 0;
    let mut overlap_groups = 0;
    let mut delete_groups = 0;
    let mut nonsorted_groups = 0;
    let mut prefix_positions = Vec::new();
    let mut slices = Vec::new();
    for stream in &mut streams {
        heads.push(stream.try_next().await.unwrap());
    }
    while let Some(minimum) = heads.iter().filter_map(Option::as_ref).min_by_key(|b| parse_key(b)) {
        let (_, values) = keys(minimum);
        let key = buffer(values, 0);
        for (source, (stream, head)) in streams.iter_mut().zip(&mut heads).enumerate() {
            while head.as_ref().is_some_and(|batch| parse_key(batch) == key.as_slice()) {
                held.push((source, head.take().unwrap()));
                *head = stream.try_next().await.unwrap();
                assert!(held.len() <= 64, "probe expects short series");
            }
        }
        order.extend(0..held.len());
        order.sort_unstable_by_key(|&i| timestamps(&held[i].1).value(0));
        let no_overlaps = order.windows(2).all(|pair| {
            let previous = timestamps(&held[pair[0]].1);
            previous.value(previous.len() - 1) < timestamps(&held[pair[1]].1).value(0)
        });
        let all_puts = held.iter().all(|(_, run)| {
            let ops = run.column(4).as_any().downcast_ref::<UInt8Array>().unwrap();
            !ops.values().contains(&(OpType::Delete as u8))
        });
        let strict_times = held.iter().all(|(_, run)| {
            timestamps(run).values().windows(2).all(|pair| pair[0] < pair[1])
        });
        overlap_groups += usize::from(!no_overlaps);
        delete_groups += usize::from(!all_puts);
        nonsorted_groups += usize::from(!strict_times);
        if all_puts && strict_times && no_overlaps {
            for (i, &index) in order.iter().enumerate() {
                let run = &held[index].1;
                out.emit(raw(run, 0, run.num_rows(), key.clone(), i == order.len()-1));
            }
        } else if all_puts && strict_times && prefixes(&held, &mut prefix_positions, &mut slices) {
            for (i, &(index, start, len)) in slices.iter().enumerate() {
                out.emit(raw(&held[index].1, start, len, key.clone(), i == slices.len()-1));
            }
        } else {
            fallbacks += 1;
            let mut by_input = vec![Vec::new(); streams.len()];
            for (i, batch) in held.drain(..) {
                by_input[i].push(batch);
            }
            let inputs: Vec<BoxedRecordBatchStream> = by_input.into_iter()
                .filter(|batches| !batches.is_empty())
                .map(|batches| Box::pin(futures::stream::iter(batches.into_iter().map(Ok))) as _)
                .collect();
            arrow(schema.clone(), inputs, out).await;
        }
        held.clear();
        order.clear();
    }
    if out.verify {
        println!("coverage overlaps={overlap_groups} deletes={delete_groups} non_increasing={nonsorted_groups}");
    }
    fallbacks
}

fn main() {
    let args: Vec<_> = std::env::args().collect();
    let region = std::path::Path::new(&args[1]);
    let table = args[2].parse().unwrap();
    let files = std::fs::read(&args[3]).unwrap();
    let run = |use_direct, verify| {
        let mut out = Output::new(verify);
        let files = &files;
        async move {
            let started = Instant::now();
            let (schema, inputs) = mito2::test_util::bench_native_sample_streams(
                region, serde_json::from_slice(files).unwrap(), table
            ).await.unwrap();
            let fallbacks = if use_direct { direct(schema, inputs, &mut out).await }
                            else { arrow(schema, inputs, &mut out).await; 0 };
            (started.elapsed().as_secs_f64()*1000., out.stats(), fallbacks)
        }
    };
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let (_, base, _) = rt.block_on(run(false, true));
    let (_, candidate, fallbacks) = rt.block_on(run(true, true));
    assert_eq!(base, candidate);
    println!("{} rows, {} series, {fallbacks} fallback groups, {:016x}", base.0, base.1, base.2);
    for alternative in [false, true, true, false] {
        let samples = (0..5).map(|_| {
            let (ms, result, _) = rt.block_on(run(alternative, false));
            assert_eq!((result.0, result.1), (base.0, base.1));
            ms
        }).collect::<Vec<_>>();
        println!("direct={alternative} {samples:?}");
    }
}
