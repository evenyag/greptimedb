#[link(name = "libzstd.so.1", kind = "dylib", modifiers = "+verbatim")]
unsafe extern "C" {
    fn ZSTD_createDCtx() -> *mut c_void;
    fn ZSTD_freeDCtx(ctx: *mut c_void) -> usize;
    fn ZSTD_decompressDCtx(ctx: *mut c_void, dst: *mut u8, capacity: usize,
                           src: *const u8, size: usize) -> usize;
}

use std::ffi::c_void;
use std::hint::black_box;
use std::time::Instant;

const FLAGS: u64 = 0x0080_8080_8080_8080;
const WIDTH_SEVEN: u64 = 0x0000_8080_8080_8080;
const PAYLOAD: u64 = 0x007f_7f7f_7f7f_7f7f;

fn scalar(bytes: &mut &[u8]) -> Option<u64> {
    let mut value = 0;
    for shift in (0..70).step_by(7) {
        let (&byte, tail) = bytes.split_first()?;
        *bytes = tail;
        if shift == 63 && byte > 1 {
            return None;
        }
        value |= u64::from(byte & 127) << shift;
        if byte < 128 {
            return Some(value);
        }
    }
    None
}

fn fold_seven(word: u64) -> u64 {
    (word & 0x0000_0000_0000_007f)
        | ((word & 0x0000_0000_0000_7f00) >> 1)
        | ((word & 0x0000_0000_007f_0000) >> 2)
        | ((word & 0x0000_0000_7f00_0000) >> 3)
        | ((word & 0x0000_007f_0000_0000) >> 4)
        | ((word & 0x0000_7f00_0000_0000) >> 5)
        | ((word & 0x007f_0000_0000_0000) >> 6)
}

#[inline(always)]
fn read<const MODE: usize>(bytes: &mut &[u8]) -> Option<u64> {
    if MODE != 0
        && let Some(prefix) = bytes.first_chunk::<8>()
    {
        let word = u64::from_le_bytes(*prefix);
        if word & FLAGS == WIDTH_SEVEN {
            *bytes = &bytes[7..];
            return if MODE == 1 {
                Some(fold_seven(word))
            } else {
                Some(unsafe { std::arch::x86_64::_pext_u64(word, PAYLOAD) })
            };
        }
    }
    scalar(bytes)
}

fn decode<const MODE: usize>(frame: &[u8], rows: usize) -> Option<Vec<u64>> {
    let mut value = u64::from_le_bytes(frame.get(1..9)?.try_into().ok()?);
    if frame[0] != 0 || rows == 0 || rows > 8192 || rows - 1 > frame.len() - 9 {
        return None;
    }
    let mut output = Vec::with_capacity(rows);
    output.push(value);
    let mut bytes = &frame[9..];
    for _ in 1..rows {
        value ^= read::<MODE>(&mut bytes)?;
        output.push(value);
    }
    bytes.is_empty().then_some(output)
}

fn main() {
    assert!(std::is_x86_feature_detected!("bmi2"));
    let data = std::fs::read(std::env::args_os().nth(1).unwrap()).unwrap();
    let ctx = unsafe { ZSTD_createDCtx() };
    assert!(!ctx.is_null());
    let mut rest = data.as_slice();
    let mut blocks = Vec::new();
    while !rest.is_empty() {
        let compressed = u32::from_le_bytes(rest[..4].try_into().unwrap()) as usize;
        let decoded = u32::from_le_bytes(rest[4..8].try_into().unwrap()) as usize;
        let mut buffer = vec![0u8; decoded];
        assert_eq!(unsafe {
            ZSTD_decompressDCtx(ctx, buffer.as_mut_ptr(), decoded, rest[8..].as_ptr(), compressed)
        }, decoded);
        rest = &rest[8 + compressed..];
        assert_eq!(buffer[0], 0);
        let rows = 1 + buffer[9..].iter().filter(|&&byte| byte < 128).count();
        let expected = decode::<0>(&buffer, rows).unwrap();
        assert_eq!(decode::<1>(&buffer, rows).unwrap(), expected);
        assert_eq!(decode::<2>(&buffer, rows).unwrap(), expected);
        blocks.push((buffer, rows));
    }
    unsafe { ZSTD_freeDCtx(ctx) };
    println!("{} frames {} rows", blocks.len(), blocks.iter().map(|x| x.1).sum::<usize>());
    for mode in [0, 1, 2, 2, 1, 0, 1, 0, 2] {
        let started = Instant::now();
        for _ in 0..8 {
            for (frame, rows) in black_box(&blocks) {
                black_box(match mode {
                    0 => decode::<0>(frame, *rows),
                    1 => decode::<1>(frame, *rows),
                    _ => decode::<2>(frame, *rows),
                }.unwrap());
            }
        }
        println!("mode={mode} {:.3} ms/pass", started.elapsed().as_secs_f64() * 125.0);
    }
}
