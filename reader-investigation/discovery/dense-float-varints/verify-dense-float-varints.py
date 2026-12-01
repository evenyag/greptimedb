"""Exercise the actual reader functions without linking the server."""
from pathlib import Path
import subprocess

root = Path.cwd()
repo = root.parents[1] / "narthex-e6784fbfb-setup/source"
series = repo / "src/mito2/src/series_index"
codec = (series / "columnar/codec.rs").read_text()
samples = (series / "samples/codec.rs").read_text()
cursor = codec[codec.index("pub(crate) fn put_varint"):codec.index("pub(crate) fn encode_integers")]
start = samples.index("pub(super) fn decode_nonnull_float")
end = samples.index("/// Decodes an", start)
decode = samples[start:end].replace("pub(super) fn", "fn", 1)
test = r"""
fn scalar(bytes: &[u8], rows: usize) -> Result<Vec<u64>> {
    let mut cursor = Cursor::new(bytes);
    require(cursor.u8()? == 0, "invalid null-free samples validity kind")?;
    let mut current = cursor.u64()?;
    require(rows - 1 <= cursor.remaining(), "sample float count exceeds bytes")?;
    let mut result = vec![current];
    for _ in 1..rows {
        current ^= cursor.varint()?;
        result.push(current);
    }
    cursor.end()?;
    Ok(result)
}

fn main() {
    let mut generator = 123456789u64;
    let mut compared = 0;
    for widths in [1..=10, 6..=9, 7..=7, 1..=4, 8..=10] {
        for rows in 2..=133 {
            let mut frame = vec![0];
            frame.extend(0x7ff8000000000042u64.to_le_bytes());
            for i in 1..rows {
                generator ^= generator << 13;
                generator ^= generator >> 7;
                generator ^= generator << 17;
                let width = widths.clone().nth(i % widths.clone().count()).unwrap();
                let max = ((1u128 << (width * 7).min(64)) - 1) as u64;
                let xor = (generator & max) | (1u64 << ((width - 1) * 7));
                put_varint(&mut frame, xor);
            }
            assert_eq!(decode_nonnull_float(&frame, rows), scalar(&frame, rows));
            assert!(decode_nonnull_float(&frame[..frame.len() - 1], rows).is_err());
            frame.push(0);
            assert!(decode_nonnull_float(&frame, rows).is_err());
            compared += 1;
        }
    }
    let mut frame = vec![0; 9];
    frame.extend([0x80; 6]);
    frame.push(0x01);
    frame.extend([0x80; 4]);
    assert!(decode_nonnull_float(&frame, 3).is_err());
    println!("{compared} exact mixed, narrow and wide frames matched; truncation and trailing bytes rejected");
}
"""
shim = '''#![allow(dead_code)]
const MAX_ROWS: usize = 8192;
type Result<T> = std::result::Result<T, &'static str>;
fn invalid(message: &'static str) -> &'static str { message }
fn require(condition: bool, error: &'static str) -> Result<()> {
    condition.then_some(()).ok_or(error)
}
'''
program = root / "dense-float-varint-verifier.rs"
binary = root / "dense-float-varint-verifier"
program.write_text(shim + cursor + decode + test)
rustc, = (Path.home() / ".rustup/toolchains").glob("*/bin/rustc")
subprocess.run([rustc, "--edition", "2024", "-O", program, "-o", binary], check=True)
subprocess.run([binary], check=True)
