import json, os, subprocess
from pathlib import Path
root = Path(__file__).resolve().parent
setup = root.parents[1] / "narthex-e6784fbfb-setup"
spec = json.loads((setup / "ipc-tail-poc/cargo-rustc.json").read_text())
args = spec["args"].copy()
dest = root / "prepared-final-prefix-stream-build"
dest.mkdir(exist_ok=True)
args[args.index("--out-dir")+1] = str(dest)
args.extend(["--extern", str("lz4=" + str(next((setup/"source"/"target/release/deps").glob("liblz4-*.rlib"))))])
subprocess.run(args, cwd=setup/"source", env={**os.environ, **spec["env"]}, check=True)
library, = dest.glob("libmito2-*.rlib")
deps = Path("target/release/deps")
exact = [args[0], "--edition=2024", "-Copt-level=3", "-Cdebuginfo=0", "-Clink-arg=-fuse-ld=lld",
         "-L", f"dependency={deps}", "--extern", f"mito2={library}"]
for name in ("serde_json","tokio","api","datatypes","futures"):
    dep = next(x for x in args if x.startswith(name+"="))
    exact += ["--extern", dep.replace(".rmeta",".rlib")]
for path in (setup/"source"/"target/release/build").glob("*/out"):
    exact += ["-L", f"native={path}"]
subprocess.run(exact + [str(root/"prepared-prefix-stream-probe.rs"), "-o", str(root/"prepared-final-prefix-stream-probe")],
               cwd=setup/"source", check=True)
