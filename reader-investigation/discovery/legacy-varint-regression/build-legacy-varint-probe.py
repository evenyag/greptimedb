"""Build a focused replay of the cursor and float decoder over captured frames."""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent
CODE = ROOT.parents[1] / "narthex-e6784fbfb-setup/legacy-varint-source/src/mito2/src/series_index"
columnar = (CODE / "columnar/codec.rs").read_text()
samples = (CODE / "samples/codec.rs").read_text()
prior = (ROOT / "dense-xor-seven-probe.rs").read_text()
cursor = columnar.split("impl<'a> Cursor<'a> {", 1)[1].split("\n}\n", 1)[0]
cursor = "impl<'a> Cursor<'a> {" + cursor + "\n}"
floats = samples.split("pub(super) fn decode_nonnull_float", 1)[1].split("\n}\n", 1)[0]
floats = "pub(super) fn decode_nonnull_float" + floats + "\n}"

old = re.sub(
    r"    #\[inline\(always\)\]\n    pub\(crate\) fn u8.*?\n    }",
    """    #[inline(never)]
    pub(crate) fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }""",
    cursor,
    count=1,
    flags=re.S,
)
assert old != cursor
pieces = [
    prior.split("const FLAGS", 1)[0],
    """type Result<T> = std::result::Result<T, &'static str>;
const MAX_ROWS: usize = 8192;
fn invalid(message: &'static str) -> &'static str { message }
fn require(condition: bool, message: &'static str) -> Result<()> {
    condition.then_some(()).ok_or(message)
}
struct Cursor<'a> { bytes: &'a [u8], offset: usize }
""",
]
for mode, code in (("old", old), ("new", cursor)):
    pieces.append(f"mod {mode} {{\nuse super::{{invalid, require, Result, MAX_ROWS}};\n" +
                  "struct Cursor<'a> { bytes: &'a [u8], offset: usize }\n" + code +
                  "\n#[inline(never)]\n" + floats + "\n}")
main = prior.split("fn main()", 1)[1]
main = main.replace('    assert!(std::is_x86_feature_detected!("bmi2"));\n', "")
main = main.replace(
    '''let expected = decode::<0>(&buffer, rows).unwrap();
        assert_eq!(decode::<1>(&buffer, rows).unwrap(), expected);
        assert_eq!(decode::<2>(&buffer, rows).unwrap(), expected);''',
    '''let expected = old::decode_nonnull_float(&buffer, rows).unwrap();
        assert_eq!(new::decode_nonnull_float(&buffer, rows).unwrap(), expected);''',
).replace(
    '    for mode in [0, 1, 2, 2, 1, 0, 1, 0, 2] {',
    '''    for data in [
        vec![0; 8],
        vec![0; 10],
        [vec![0; 9], vec![0xff; 10]].concat(),
        [vec![0; 9], vec![0x80; 9], vec![2]].concat(),
    ] {
        assert_eq!(old::decode_nonnull_float(&data, 2), new::decode_nonnull_float(&data, 2));
    }
    for mode in [0, 1, 1, 0, 1, 0, 0, 1] {''',
).replace(
    '''0 => decode::<0>(frame, *rows),
                    1 => decode::<1>(frame, *rows),
                    _ => decode::<2>(frame, *rows),''',
    '''0 => old::decode_nonnull_float(frame, *rows),
                    _ => new::decode_nonnull_float(frame, *rows),''',
)
pieces[1] = pieces[1].replace("struct Cursor<'a> { bytes: &'a [u8], offset: usize }\n", "")
(ROOT / "legacy-varint-probe.rs").write_text("\n".join(pieces + ["fn main()" + main]))
