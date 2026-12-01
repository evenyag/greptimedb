"""Exercise the production range splitting function with the retained bytes crate."""
import json
from pathlib import Path
import subprocess

root = Path.cwd()
setup = root.parents[1] / "narthex-e6784fbfb-setup"
source = (setup / "source/src/mito2/src/series_index/samples/reader.rs").read_text()
split = source[source.index("fn split_fetched_ranges("):source.index("const MAX_READ_GAP")]
test = source[source.index("    #[test]\n    fn split_coalesced_sample_ranges"):
              source.index("    #[test]\n    fn prefetched_offsets_allow_skips_and_revisits")]
program = root / "dense-cache-coalesce-verifier.rs"
binary = root / "dense-cache-coalesce-verifier"
program.write_text("""type Result<T> = std::result::Result<T, &'static str>;
fn require(condition: bool, error: &'static str) -> Result<()> {
    condition.then_some(()).ok_or(error)
}
""" + split + test)
args = json.loads((setup / "ipc-tail-poc/cargo-rustc.json").read_text())["args"]
bytes_arg = next(x for x in args if x.startswith("bytes="))
subprocess.run([args[0], "--edition=2024", "-O", "--test", "--extern", bytes_arg.replace(".rmeta", ".rlib"),
                "-L", "dependency=target/release/deps", program, "-o", binary],
               cwd=setup / "source", check=True)
subprocess.run([binary], check=True)
