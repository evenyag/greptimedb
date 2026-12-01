mod probe {
    const MAX_ROWS: usize = 8192;
    type Result<T> = std::result::Result<T, &'static str>;
    fn invalid(message: &'static str) -> &'static str {
        message
    }
    fn require(condition: bool, error: &'static str) -> Result<()> {
        condition.then_some(()).ok_or(error)
    }
    pub(crate) fn put_varint(out: &mut Vec<u8>, mut value: u64) {
        while value >= 128 {
            out.push(value as u8 | 128);
            value >>= 7;
        }
        out.push(value as u8);
    }

    pub(crate) struct Cursor<'a> {
        bytes: &'a [u8],
        offset: usize,
    }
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
        /// Reads a seven-byte varint with a word load when the continuation bits match.
        /// The scalar decoder handles every other width, including the end of the buffer.
        pub(crate) fn varint_preferring_seven_bytes(&mut self) -> Result<u64> {
            const CONTINUATION_MASK: u64 = 0x0080_8080_8080_8080;
            const SEVEN_BYTE_PREFIX: u64 = 0x0000_8080_8080_8080;
            if let Some(prefix) = self.bytes[self.offset..].first_chunk::<8>() {
                let word = u64::from_le_bytes(*prefix);
                if word & CONTINUATION_MASK == SEVEN_BYTE_PREFIX {
                    self.offset += 7;
                    // Remove the continuation bit between each pair of seven-bit groups.
                    let value = (word & 0x0000_0000_0000_007f)
                        | ((word & 0x0000_0000_0000_7f00) >> 1)
                        | ((word & 0x0000_0000_007f_0000) >> 2)
                        | ((word & 0x0000_0000_7f00_0000) >> 3)
                        | ((word & 0x0000_007f_0000_0000) >> 4)
                        | ((word & 0x0000_7f00_0000_0000) >> 5)
                        | ((word & 0x007f_0000_0000_0000) >> 6);
                    return Ok(value);
                }
            }
            self.varint()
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

    #[link(name = "libzstd.so.1", kind = "dylib", modifiers = "+verbatim")]
    unsafe extern "C" {
        fn ZSTD_createDCtx() -> *mut c_void;
        fn ZSTD_freeDCtx(ctx: *mut c_void) -> usize;
        fn ZSTD_decompressDCtx(
            ctx: *mut c_void,
            dst: *mut u8,
            capacity: usize,
            src: *const u8,
            size: usize,
        ) -> usize;
    }

    use std::ffi::c_void;

    fn control(bytes: &[u8], rows: usize) -> Result<Vec<u64>> {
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

    pub(super) fn append_shuffled_float(values: &[Option<u64>], out: &mut Vec<u8>) {
        out.reserve(values.len() * 8);
        for byte in 0..8 {
            out.extend(
                values
                    .iter()
                    .map(|value| value.unwrap().to_le_bytes()[byte]),
            );
        }
    }

    pub(super) fn append_float(values: &[Option<u64>], out: &mut Vec<u8>) {
        let nullable = values.iter().any(Option::is_none);
        let bitmap_start = out.len() + 1;
        out.push(u8::from(nullable));
        if nullable {
            out.resize(bitmap_start + values.len().div_ceil(8), 0);
            for (i, value) in values.iter().enumerate() {
                if value.is_some() {
                    out[bitmap_start + i / 8] |= 1 << (i % 8);
                }
            }
        }
        let mut previous = None;
        for &value in values.iter().flatten() {
            if let Some(last) = previous {
                put_varint(out, value ^ last);
            } else {
                put_u64(out, value);
            }
            previous = Some(value);
        }
    }
    fn put_u64(out: &mut Vec<u8>, value: u64) {
        out.extend_from_slice(&value.to_le_bytes());
    }

    unsafe extern "C" {
        fn ZSTD_createCCtx() -> *mut c_void;
        fn ZSTD_freeCCtx(ctx: *mut c_void) -> usize;
        fn ZSTD_compressBound(src_size: usize) -> usize;
        fn ZSTD_compressCCtx(
            ctx: *mut c_void,
            dst: *mut u8,
            capacity: usize,
            src: *const u8,
            size: usize,
            level: i32,
        ) -> usize;
        fn ZSTD_isError(code: usize) -> u32;
    }

    pub fn run() {
        let source = std::env::args_os().nth(1).expect("fixture path");
        let data = std::fs::read(source).unwrap();
        let reader = unsafe { ZSTD_createDCtx() };
        let writer = unsafe { ZSTD_createCCtx() };
        assert!(!reader.is_null() && !writer.is_null());
        let mut rest = data.as_slice();
        let mut blocks = Vec::new();
        while !rest.is_empty() {
            let compressed = u32::from_le_bytes(rest[..4].try_into().unwrap()) as usize;
            let decoded = u32::from_le_bytes(rest[4..8].try_into().unwrap()) as usize;
            let mut body = vec![0; decoded];
            assert_eq!(
                unsafe {
                    ZSTD_decompressDCtx(
                        reader,
                        body.as_mut_ptr(),
                        decoded,
                        rest[8..].as_ptr(),
                        compressed,
                    )
                },
                decoded
            );
            rest = &rest[8 + compressed..];
            let rows = 1 + body[9..].iter().filter(|&&byte| byte < 128).count();
            let values: Vec<_> = control(&body, rows)
                .unwrap()
                .into_iter()
                .map(Some)
                .collect();
            let mut rebuilt = Vec::new();
            append_float(&values, &mut rebuilt);
            assert_eq!(rebuilt, body);
            blocks.push(values);
        }
        let max = blocks.iter().map(|values| values.len()).max().unwrap() * 10 + 1;
        let mut body = Vec::with_capacity(max);
        let mut compressed = vec![0; unsafe { ZSTD_compressBound(max) }];
        println!(
            "{} frames, {} rows",
            blocks.len(),
            blocks.iter().map(Vec::len).sum::<usize>()
        );
        for (shuffle, zstd) in [
            (false, false),
            (true, false),
            (true, true),
            (false, true),
            (false, true),
            (true, true),
            (true, false),
            (false, false),
        ] {
            let passes = 3;
            let started = std::time::Instant::now();
            for _ in 0..passes {
                for values in std::hint::black_box(&blocks) {
                    body.clear();
                    if shuffle {
                        append_shuffled_float(values, &mut body);
                    } else {
                        append_float(values, &mut body);
                    }
                    if zstd {
                        let size = unsafe {
                            ZSTD_compressCCtx(
                                writer,
                                compressed.as_mut_ptr(),
                                compressed.len(),
                                body.as_ptr(),
                                body.len(),
                                3,
                            )
                        };
                        assert_eq!(unsafe { ZSTD_isError(size) }, 0);
                        std::hint::black_box(&compressed[..size]);
                    } else {
                        std::hint::black_box(&body);
                    }
                }
            }
            println!(
                "{} zstd={zstd} {:.3} ms/pass",
                if shuffle { "shuffle" } else { "xor" },
                started.elapsed().as_secs_f64() * 1000.0 / f64::from(passes)
            );
        }
        unsafe {
            ZSTD_freeCCtx(writer);
            ZSTD_freeDCtx(reader);
        }
    }
}
fn main() {
    probe::run();
}
