"""Build a codec-only executable from the experimental Mito linear codec."""
import subprocess
from pathlib import Path

root = Path(__file__).resolve().parent
repo = root.parents[1] / "narthex-e6784fbfb-setup/source"
codec = (repo / "src/mito2/src/series_index/samples/codec.rs").read_text()
start = codec.index("pub(super) fn try_append_linear_float")
end = codec.index("pub(super) fn encode_float", start)
source = (root / "linear-float-probe.rs").read_text()
source = source.replace("// INSERT LINEAR CODEC", codec[start:end].replace("pub(super) fn", "fn"))
output = root / "linear-float-probe-generated.rs"
output.write_text(source)
rustc = Path.home() / ".rustup/toolchains/1.98.1-x86_64-unknown-linux-gnu/bin/rustc"
subprocess.run([str(rustc), "--edition=2021", "-Copt-level=3", str(output),
                "-o", str(root / "linear-float-probe")], check=True)
subprocess.run([str(root / "linear-float-probe"), str(root / "q05-all-dense-value-frames.bin")],
               check=True)
