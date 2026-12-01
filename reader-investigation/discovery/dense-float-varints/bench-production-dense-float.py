"""Benchmark the production float decoder on retained frames."""
from pathlib import Path
from subprocess import check_output, run

root = Path.cwd()
repo = root.parents[1] / "narthex-e6784fbfb-setup/source"
path = "src/mito2/src/series_index/samples/codec.rs"

def extract(source, function, end):
    start = source.index(f"pub(super) fn {function}")
    return source[start:source.index(end, start)]

current = (repo / path).read_text()
previous = check_output(["git", "-C", repo, "show", f"4547b2a:{path}"], text=True)
both = []
for label, source in (("control", previous), ("candidate", current)):
    function = extract(source, "decode_nonnull_float", "/// Decodes an")
    both.append(function.replace("pub(super) fn decode_nonnull_float", f"fn {label}"))
verifier = (root / "dense-float-varint-verifier.rs").read_text()
preamble = verifier.split("fn decode_nonnull_float", 1)[0]
probe = (root / "dense-xor-seven-probe.rs").read_text()
ffi = probe[:probe.index("const FLAGS")]
main = probe[probe.index("fn main()"):]
main = main.replace('    assert!(std::is_x86_feature_detected!("bmi2"));\n', "")
main = main.replace('decode::<0>', 'control').replace('decode::<1>', 'candidate')
main = main.replace('        assert_eq!(decode::<2>(&buffer, rows).unwrap(), expected);\n','')
main = main.replace('[0, 1, 2, 2, 1, 0, 1, 0, 2]', '[0, 1, 1, 0, 1, 0]')
main = main.replace('                    1 => candidate(frame, *rows),\n                    _ => decode::<2>(frame, *rows),',
                    '                    _ => candidate(frame, *rows),')
assert "decode::<" not in main
file = root / "dense-float-production-probe.rs"
file.write_text(preamble + ffi + "\n".join(both) + main)
rustc, = (Path.home() / ".rustup/toolchains").glob("*/bin/rustc")
binary = root / "dense-float-production-probe"
run([rustc, "--edition", "2024", "-O", file, "-o", binary], check=True)
run([binary, root / "q05-all-dense-value-frames.bin"], check=True)
