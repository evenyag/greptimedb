use std::{hint::black_box, time::Instant};

fn unsigned(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(bytes.try_into().unwrap())
}

fn decode_varint(raw: &[u8], rows: usize, out: &mut Vec<u64>) {
    let mut prior = unsigned(&raw[..8]);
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

fn encode_frame(values: &[u64]) -> Vec<u8> {
    let mut deltas = values.windows(2).map(|pair| pair[1].wrapping_sub(pair[0]) as i64);
    let (mut min, mut max) = (i64::MAX, i64::MIN);
    for delta in deltas.clone() {
        min = min.min(delta);
        max = max.max(delta);
    }
    let width = 64 - max.abs_diff(min).leading_zeros() as usize;
    assert!((1..=24).contains(&width));
    let mut out = Vec::with_capacity(17 + (deltas.len() * width).div_ceil(8));
    out.extend_from_slice(&values[0].to_le_bytes());
    out.extend_from_slice(&min.to_le_bytes());
    out.push(width as u8);
    let (mut bits, mut used) = (0u64, 0);
    for delta in deltas.by_ref() {
        bits |= delta.abs_diff(min) << used;
        used += width;
        for _ in 0..(used / 8) {
            out.push(bits as u8);
            bits >>= 8;
        }
        used %= 8;
    }
    if used > 0 {
        out.push(bits as u8);
    }
    out
}

fn decode_frame(raw: &[u8], rows: usize, out: &mut Vec<u64>) {
    let mut prior = unsigned(&raw[..8]);
    let delta = unsigned(&raw[8..16]);
    let width = usize::from(raw[16]);
    assert!((1..=24).contains(&width));
    let mask = (1u32 << width) - 1;
    let body = &raw[17..];
    assert_eq!(body.len(), ((rows-1)*width).div_ceil(8));
    out.clear();
    out.push(prior);
    let mut bit = 0;
    for _ in 1..rows {
        let offset = bit / 8;
        let word = if let Some(src) = body.get(offset..offset+4) {
            u32::from_le_bytes(src.try_into().unwrap())
        } else {
            let src = &body[offset..];
            let mut word = [0; 4];
            word[..src.len()].copy_from_slice(src);
            u32::from_le_bytes(word)
        };
        prior = prior.wrapping_add(delta).wrapping_add(u64::from((word >> (bit & 7)) & mask));
        out.push(prior);
        bit += width;
    }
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
