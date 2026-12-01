"""Run the exact planner's unit tests using the cached optimized Arrow dependencies."""
import json
import re
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

home = Path(__file__).resolve().parent
setup = home.parents[1] / "narthex-e6784fbfb-setup"
repo = setup / "source"
source = (repo / "src/mito2/src/read/series_scan/prepared/prefix_merge.rs").read_text()
flat = (repo / "src/mito2/src/sst/parquet/flat_format.rs").read_text()
headers = """
use std::cmp::Reverse;
use std::sync::Arc;
use api::v1::OpType;
use datatypes::arrow::array::{Array, BinaryArray, Float64Array, TimestampMillisecondArray, UInt8Array, UInt64Array};
use datatypes::arrow::record_batch::RecordBatch;
"""
indexes = "\n".join(re.search(r"pub\(crate\) fn " + name + r"\([^\n]+\n[^\n]+\n}", flat)[0]
                    for name in ("sequence_column_index", "time_index_column_index", "op_type_column_index"))
body = source[source.index("const MAX_RUNS:"):source.index("fn key(")]
body += source[source.index("struct Columns"):source.index("fn prepend(")]
body += source[source.index("#[cfg(test)]\nmod tests"):]
args = json.loads((setup / "ipc-tail-poc/cargo-rustc.json").read_text())["args"]
command = [args[0], "--edition=2024", "--test", "-Copt-level=3", "-Clink-arg=-fuse-ld=lld",
           "-L", "dependency=target/release/deps"]
for name in ("api", "datatypes", "smallvec"):
    dep = next(x for x in args if x.startswith(name + "="))
    command += ["--extern", dep.replace(".rmeta", ".rlib")]
for path in (repo / "target/release/build").glob("*/out"):
    command += ["-L", f"native={path}"]
with TemporaryDirectory(dir=home) as tmp_dir:
    test = Path(tmp_dir) / "prefix-tests.rs"
    test.write_text(headers + indexes + "\n" + body)
    binary = Path(tmp_dir) / "prefix-tests"
    subprocess.run(command + [str(test), "-o", str(binary)], cwd=repo, check=True)
    subprocess.run([str(binary)], check=True)
