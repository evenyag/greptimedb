use std::{hint::black_box, time::Instant};

fn unsigned(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(bytes.try_into().unwrap())
}

fn decode_varint(raw: &[u8], rows: usize, out: &mut Vec<u64>) {
    let mut prior = unsigned(&raw[..8]);
    *out = Vec::with_capacity(rows);
    out.clear();
    out.push(prior);
    let body = &raw[8..];
    let (chunks, rest) = body.as_chunks::<3>();
    if rest.is_empty() && chunks.len() + 1 == rows {
        for &[lo, mid, hi] in chunks {
            if lo & mid < 128 || hi >= 128 {
                break;
            }
            let zigzag = u64::from(lo & 127)
                | (u64::from(mid & 127) << 7)
                | (u64::from(hi) << 14);
            let delta = (zigzag >> 1) ^ 0u64.wrapping_sub(zigzag & 1);
            prior = prior.wrapping_add(delta);
            out.push(prior);
        }
        if out.len() == rows {
            return;
        }
    }
    prior = out[0];
    out.truncate(1);
    let mut zigzag = 0;
    let mut shift = 0;
    for &byte in body {
        zigzag |= u64::from(byte & 127) << shift;
        if byte >= 128 {
            shift += 7;
        } else {
            prior = prior.wrapping_add((zigzag >> 1) ^ 0u64.wrapping_sub(zigzag & 1));
            out.push(prior);
            zigzag = 0;
            shift = 0;
        }
    }
    assert_eq!(out.len(), rows);
}

type Result<T> = std::result::Result<T, &'static str>;
const PACKED_SEQUENCE_ENCODING: u16 = 10;
fn zig(x: i64) -> u64 {
    ((x as u64) << 1) ^ ((x >> 63) as u64)
}
fn require(ok: bool, error: &'static str) -> Result<()> {
    if ok { Ok(()) } else { Err(error) }
}
struct Cursor<'a>(&'a [u8]);
impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self { Self(bytes) }
    fn take(&mut self, len: usize) -> Result<&'a [u8]> {
        let (head, tail) = self.0.split_at_checked(len).ok_or("short buffer")?;
        self.0 = tail;
        Ok(head)
    }
    fn u64(&mut self) -> Result<u64> { Ok(unsigned(self.take(8)?)) }
    fn end(&self) -> Result<()> { require(self.0.is_empty(), "extra bytes") }
}
fn append_sequence(_values: &[u64], _out: &mut Vec<u8>) -> u16 { 4 }
fn encode_frame(values: &[u64]) -> Vec<u8> {
    let mut bytes = Vec::new();
    assert_eq!(append_sequence_for_disk(values, &mut bytes, true), PACKED_SEQUENCE_ENCODING);
    bytes
}
fn decode_frame(bytes: &[u8], rows: usize, output: &mut Vec<u64>) {
    *output = decode_packed_sequence(bytes, rows).unwrap();
}
/// Tries packing sequence deltas relative to the smallest signed delta in the block.
fn append_sequence_for_disk(
    values: &[u64],
    out: &mut Vec<u8>,
    packed: bool,
) -> u16 {
    const FRAME_HEADER: usize = 17;
    if packed && values.len() >= 8 {
        let deltas = values.windows(2).map(|pair| pair[1].wrapping_sub(pair[0]) as i64);
        let (mut min, mut max) = (i64::MAX, i64::MIN);
        let mut varint_bytes = 8;
        for delta in deltas.clone() {
            min = min.min(delta);
            max = max.max(delta);
            varint_bytes += ((64 - zig(delta).leading_zeros()).max(1) as usize).div_ceil(7);
        }
        let width = (64 - max.abs_diff(min).leading_zeros()) as usize;
        let frame_len = FRAME_HEADER + (deltas.len() * width).div_ceil(8);
        if (1..=24).contains(&width) && frame_len < varint_bytes {
            out.reserve(frame_len);
            out.extend_from_slice(&values[0].to_le_bytes());
            out.extend_from_slice(&min.to_le_bytes());
            out.push(width as u8);
            let (mut bits, mut used) = (0u64, 0);
            for delta in deltas {
                bits |= delta.abs_diff(min) << used;
                used += width;
                for _ in 0..used / 8 {
                    out.push(bits as u8);
                    bits >>= 8;
                }
                used %= 8;
            }
            if used > 0 {
                out.push(bits as u8);
            }
            return PACKED_SEQUENCE_ENCODING;
        }
    }
    append_sequence(values, out)
}

fn decode_packed_sequence(bytes: &[u8], rows: usize) -> Result<Vec<u64>> {
    let mut cursor = Cursor::new(bytes);
    let mut previous = cursor.u64()?;
    let delta = cursor.u64()?;
    let width = usize::from(cursor.take(1)?[0]);
    require((1..=24).contains(&width), "invalid packed sample sequence width")?;
    let body = cursor.take(((rows - 1) * width).div_ceil(8))?;
    cursor.end()?;

    let mut values = Vec::with_capacity(rows);
    values.push(previous);
    let mask = (1u32 << width) - 1;
    let mut bit = 0;
    for _ in 1..rows {
        let offset = bit / 8;
        let word = if let Some(src) = body.get(offset..offset + 4) {
            u32::from_le_bytes(src.try_into().unwrap())
        } else {
            let src = &body[offset..];
            let mut word = [0; 4];
            word[..src.len()].copy_from_slice(src);
            u32::from_le_bytes(word)
        };
        previous = previous.wrapping_add(delta).wrapping_add(u64::from((word >> (bit & 7)) & mask));
        values.push(previous);
        bit += width;
    }
    Ok(values)
}
struct Input<'a> {
    rows: usize,
    old: &'a [u8],
    new: Vec<u8>,
}

fn measure<const FRAME: bool>(inputs: &[Input<'_>]) -> f64 {
    let started = Instant::now();
    let mut decoded = Vec::with_capacity(8192);
    for _ in 0..100 {
        for input in black_box(inputs) {
            if FRAME {
                decode_frame(&input.new, input.rows, &mut decoded);
            } else {
                decode_varint(input.old, input.rows, &mut decoded);
            }
            black_box(&decoded);
        }
    }
    started.elapsed().as_nanos() as f64 / (inputs.len()*100) as f64
}

fn main() {
    let bytes = std::fs::read(std::env::args_os().nth(1).unwrap()).unwrap();
    let mut file = bytes.as_slice();
    let mut inputs = Vec::new();
    let mut original = Vec::new();
    let mut roundtrip = Vec::new();
    while !file.is_empty() {
        let rows = u32::from_le_bytes(file[..4].try_into().unwrap()) as usize;
        let encoding = u32::from_le_bytes(file[4..8].try_into().unwrap());
        let size = u32::from_le_bytes(file[8..12].try_into().unwrap()) as usize;
        let old = &file[12..12+size];
        file = &file[12+size..];
        assert_eq!(encoding, 4);
        decode_varint(old, rows, &mut original);
        let new = encode_frame(&original);
        decode_frame(&new, rows, &mut roundtrip);
        assert_eq!(original, roundtrip);
        inputs.push(Input { rows, old, new });
    }
    println!("{} matched blocks", inputs.len());
    for reverse in [false, true, false, true, false] {
        let (old, new) = if reverse {
            let new = measure::<true>(&inputs);
            (measure::<false>(&inputs), new)
        } else {
            (measure::<false>(&inputs), measure::<true>(&inputs))
        };
        println!("{old:.2} -> {new:.2} ns/block");
    }
}
