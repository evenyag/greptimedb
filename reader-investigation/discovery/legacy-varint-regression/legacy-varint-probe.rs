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


type Result<T> = std::result::Result<T, &'static str>;
const MAX_ROWS: usize = 8192;
fn invalid(message: &'static str) -> &'static str { message }
fn require(condition: bool, message: &'static str) -> Result<()> {
    condition.then_some(()).ok_or(message)
}

mod old {
use super::{invalid, require, Result, MAX_ROWS};
struct Cursor<'a> { bytes: &'a [u8], offset: usize }
impl<'a> Cursor<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }
    pub(crate) fn remaining(&self) -> usize {
        self.bytes.len() - self.offset
    }
    pub(crate) fn take(&mut self, count: usize) -> Result<&'a [u8]> {
        let end = self
            .offset
            .checked_add(count)
            .ok_or_else(|| invalid("series length overflow"))?;
        let result = self
            .bytes
            .get(self.offset..end)
            .ok_or_else(|| invalid("truncated series payload"))?;
        self.offset = end;
        Ok(result)
    }
    #[inline(never)]
    pub(crate) fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    pub(crate) fn u16(&mut self) -> Result<u16> {
        let b = self.take(2)?;
        Ok(u16::from_le_bytes([b[0], b[1]]))
    }
    pub(crate) fn u32(&mut self) -> Result<u32> {
        let b = self.take(4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }
    pub(crate) fn u64(&mut self) -> Result<u64> {
        let b = self.take(8)?;
        Ok(u64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }
    pub(crate) fn length(&mut self) -> Result<usize> {
        usize::try_from(self.u64()?).map_err(|_| invalid("series length exceeds address space"))
    }
    pub(crate) fn string(&mut self) -> Result<String> {
        let len = self.length()?;
        std::str::from_utf8(self.take(len)?)
            .map(str::to_owned)
            .map_err(|_| invalid("invalid series UTF-8"))
    }
    pub(crate) fn varint(&mut self) -> Result<u64> {
        let mut value = 0;
        for shift in (0..70).step_by(7) {
            let byte = self.u8()?;
            require(shift != 63 || byte <= 1, "series varint overflow")?;
            value |= u64::from(byte & 127) << shift;
            if byte & 128 == 0 {
                return Ok(value);
            }
        }
        Err(invalid("series varint overflow"))
    }
    pub(crate) fn end(self) -> Result<()> {
        require(self.remaining() == 0, "trailing series payload bytes")
    }
}
#[inline(never)]
pub(super) fn decode_nonnull_float(bytes: &[u8], rows: usize) -> Result<Vec<u64>> {
    require(
        (1..=MAX_ROWS).contains(&rows),
        "invalid samples float count",
    )?;
    let mut cursor = Cursor::new(bytes);
    require(cursor.u8()? == 0, "invalid null-free samples validity kind")?;
    let mut current = cursor.u64()?;
    require(
        rows - 1 <= cursor.remaining(),
        "sample float count exceeds bytes",
    )?;
    let mut values = Vec::with_capacity(rows);
    values.push(current);
    for _ in 1..rows {
        current ^= cursor.varint()?;
        values.push(current);
    }
    cursor.end()?;
    Ok(values)
}
}
mod new {
use super::{invalid, require, Result, MAX_ROWS};
struct Cursor<'a> { bytes: &'a [u8], offset: usize }
impl<'a> Cursor<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }
    pub(crate) fn remaining(&self) -> usize {
        self.bytes.len() - self.offset
    }
    pub(crate) fn take(&mut self, count: usize) -> Result<&'a [u8]> {
        let end = self
            .offset
            .checked_add(count)
            .ok_or_else(|| invalid("series length overflow"))?;
        let result = self
            .bytes
            .get(self.offset..end)
            .ok_or_else(|| invalid("truncated series payload"))?;
        self.offset = end;
        Ok(result)
    }
    #[inline(always)]
    pub(crate) fn u8(&mut self) -> Result<u8> {
        let Some(&byte) = self.bytes.get(self.offset) else {
            return Err(invalid("truncated series payload"));
        };
        self.offset += 1;
        Ok(byte)
    }
    pub(crate) fn u16(&mut self) -> Result<u16> {
        let b = self.take(2)?;
        Ok(u16::from_le_bytes([b[0], b[1]]))
    }
    pub(crate) fn u32(&mut self) -> Result<u32> {
        let b = self.take(4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }
    pub(crate) fn u64(&mut self) -> Result<u64> {
        let b = self.take(8)?;
        Ok(u64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }
    pub(crate) fn length(&mut self) -> Result<usize> {
        usize::try_from(self.u64()?).map_err(|_| invalid("series length exceeds address space"))
    }
    pub(crate) fn string(&mut self) -> Result<String> {
        let len = self.length()?;
        std::str::from_utf8(self.take(len)?)
            .map(str::to_owned)
            .map_err(|_| invalid("invalid series UTF-8"))
    }
    pub(crate) fn varint(&mut self) -> Result<u64> {
        let mut value = 0;
        for shift in (0..70).step_by(7) {
            let byte = self.u8()?;
            require(shift != 63 || byte <= 1, "series varint overflow")?;
            value |= u64::from(byte & 127) << shift;
            if byte & 128 == 0 {
                return Ok(value);
            }
        }
        Err(invalid("series varint overflow"))
    }
    pub(crate) fn end(self) -> Result<()> {
        require(self.remaining() == 0, "trailing series payload bytes")
    }
}
#[inline(never)]
pub(super) fn decode_nonnull_float(bytes: &[u8], rows: usize) -> Result<Vec<u64>> {
    require(
        (1..=MAX_ROWS).contains(&rows),
        "invalid samples float count",
    )?;
    let mut cursor = Cursor::new(bytes);
    require(cursor.u8()? == 0, "invalid null-free samples validity kind")?;
    let mut current = cursor.u64()?;
    require(
        rows - 1 <= cursor.remaining(),
        "sample float count exceeds bytes",
    )?;
    let mut values = Vec::with_capacity(rows);
    values.push(current);
    for _ in 1..rows {
        current ^= cursor.varint()?;
        values.push(current);
    }
    cursor.end()?;
    Ok(values)
}
}
fn main() {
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
        let expected = old::decode_nonnull_float(&buffer, rows).unwrap();
        assert_eq!(new::decode_nonnull_float(&buffer, rows).unwrap(), expected);
        blocks.push((buffer, rows));
    }
    unsafe { ZSTD_freeDCtx(ctx) };
    println!("{} frames {} rows", blocks.len(), blocks.iter().map(|x| x.1).sum::<usize>());
    for data in [
        vec![0; 8],
        vec![0; 10],
        [vec![0; 9], vec![0xff; 10]].concat(),
        [vec![0; 9], vec![0x80; 9], vec![2]].concat(),
    ] {
        assert_eq!(old::decode_nonnull_float(&data, 2), new::decode_nonnull_float(&data, 2));
    }
    for mode in [0, 1, 1, 0, 1, 0, 0, 1] {
        let started = Instant::now();
        for _ in 0..8 {
            for (frame, rows) in black_box(&blocks) {
                black_box(match mode {
                    0 => old::decode_nonnull_float(frame, *rows),
                    _ => new::decode_nonnull_float(frame, *rows),
                }.unwrap());
            }
        }
        println!("mode={mode} {:.3} ms/pass", started.elapsed().as_secs_f64() * 125.0);
    }
}
