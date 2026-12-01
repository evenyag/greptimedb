use std::ffi::c_void;
use std::hint::black_box;
use std::time::Instant;

type Result<T> = std::result::Result<T, &'static str>;
const MAX_ROWS: usize = 8192;
fn require(cond: bool, error: &'static str) -> Result<()> {
    cond.then_some(()).ok_or(error)
}
fn put_u64(out: &mut Vec<u8>, value: u64) { out.extend(value.to_le_bytes()); }
struct Cursor<'a>(&'a [u8]);
impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self { Self(bytes) }
    fn u64(&mut self) -> Result<u64> {
        let (value, rest) = self.0.split_at_checked(8).ok_or("expected u64")?;
        self.0 = rest;
        Ok(u64::from_le_bytes(value.try_into().unwrap()))
    }
    fn end(self) -> Result<()> { require(self.0.is_empty(), "trailing bytes") }
}
// INSERT LINEAR CODEC

#[link(name = "libzstd.so.1", kind = "dylib", modifiers = "+verbatim")]
extern "C" {
    fn ZSTD_createDCtx() -> *mut c_void;
    fn ZSTD_freeDCtx(ctx: *mut c_void) -> usize;
    fn ZSTD_decompressDCtx(ctx: *mut c_void, dst: *mut u8, capacity: usize,
                           src: *const u8, size: usize) -> usize;
}

struct Decoder(*mut c_void);
impl Decoder {
    fn new() -> Self {
        let ptr = unsafe { ZSTD_createDCtx() };
        assert!(!ptr.is_null());
        Self(ptr)
    }
    fn decode(&mut self, frame: &[u8], raw: &mut [u8]) -> Vec<u64> {
        let n = unsafe { ZSTD_decompressDCtx(self.0, raw.as_mut_ptr(), raw.len(), frame.as_ptr(), frame.len()) };
        assert_eq!(n, raw.len());
        assert_eq!(raw[0], 0);
        let mut current = u64::from_le_bytes(raw[1..9].try_into().unwrap());
        let mut out = Vec::with_capacity(raw.len().min(256));
        out.push(current);
        let (mut delta, mut shift) = (0, 0);
        for &byte in &raw[9..] {
            delta |= u64::from(byte & 127) << shift;
            if byte < 128 {
                current ^= delta;
                out.push(current);
                delta = 0;
                shift = 0;
            } else {
                shift += 7;
            }
        }
        assert_eq!(shift, 0);
        out
    }
}
impl Drop for Decoder {
    fn drop(&mut self) { unsafe { ZSTD_freeDCtx(self.0) }; }
}

fn main() {
    let input = std::fs::read(std::env::args().nth(1).unwrap()).unwrap();
    let mut rest = input.as_slice();
    let mut decoder = Decoder::new();
    let mut blocks = Vec::new();
    let mut raw = vec![0; 65536];
    while !rest.is_empty() {
        let stored = u32::from_le_bytes(rest[..4].try_into().unwrap()) as usize;
        let decoded = u32::from_le_bytes(rest[4..8].try_into().unwrap()) as usize;
        let frame = &rest[8..8 + stored];
        rest = &rest[8+stored..];
        let expected = decoder.decode(frame, &mut raw[..decoded]);
        let rows = expected.len();
        let values: Vec<_> = expected.iter().map(|bits| Some(*bits)).collect();
        let mut encoding = Vec::new();
        assert!(try_append_linear_float(&values, &mut encoding));
        assert_eq!(decode_linear_float(&encoding, rows).unwrap(), expected);
        blocks.push((frame, encoding, rows, decoded));
    }
    let rows: usize = blocks.iter().map(|block| block.2).sum();
    println!("{} blocks, {rows} rows, source {} bytes, linear {} bytes",
             blocks.len(), blocks.iter().map(|block| block.0.len()).sum::<usize>(),
             blocks.iter().map(|block| block.1.len()).sum::<usize>());
    for linear in [false, true, true, false] {
        let mut samples = Vec::new();
        for _ in 0..5 {
            let start = Instant::now();
            for (frame, encoding, rows, decoded) in &blocks {
                if linear { black_box(decode_linear_float(encoding, *rows).unwrap()); }
                else { black_box(decoder.decode(frame, &mut raw[..*decoded])); }
            }
            samples.push(start.elapsed().as_secs_f64()*1000.);
        }
        println!("linear={linear} {samples:?}");
    }
}
