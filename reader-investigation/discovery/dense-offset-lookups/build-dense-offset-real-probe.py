import json, os, subprocess
from pathlib import Path
root = Path(__file__).resolve().parent
setup = root.parents[1] / "narthex-e6784fbfb-setup"
import sys
arm = sys.argv[1]
assert arm in ("control", "ordered")
checkout = root / "dense-offset-probe-source"
spec = json.loads((setup / "ipc-tail-poc/cargo-rustc.json").read_text())
args = spec["args"].copy()
dest = root / f"dense-offset-{arm}-build"
dest.mkdir(exist_ok=True)
args[args.index("--out-dir")+1] = str(dest)
args.extend(["--extern", str("lz4=" + str(next((checkout/"target/release/deps").glob("liblz4-*.rlib"))))])
if not os.environ.get("NARTHEX_PROBE_REUSE_RLIB"):
    subprocess.run(args, cwd=checkout, env={**os.environ, **spec["env"]}, check=True)
library, = dest.glob("libmito2-*.rlib")
deps = Path("target/release/deps")
exact = [args[0], "--edition=2024", "-Copt-level=3", "-Cdebuginfo=0", "-Clink-arg=-fuse-ld=lld",
         "-L", f"dependency={deps}", "--extern", f"mito2={library}"]
for name in ("serde_json","tokio"):
    dep = next(x for x in args if x.startswith(name+"="))
    exact += ["--extern", dep.replace(".rmeta",".rlib")]
for path in (checkout/"target/release/build").glob("*/out"):
    exact += ["-L", f"native={path}"]
for name in ("datatypes", "futures"):
    dep = next(x for x in args if x.startswith(name+"="))
    exact += ["--extern", dep.replace(".rmeta",".rlib")]
subprocess.run(exact + [str(root/"dense-offset-real-probe.rs"), "-o", str(root/f"dense-offset-scan-{arm}")],
               cwd=checkout, check=True)
