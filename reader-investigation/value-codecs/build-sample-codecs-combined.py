import json, os, subprocess
from pathlib import Path
root = Path(__file__).resolve().parent
setup = root.parents[1] / "narthex-e6784fbfb-setup"
spec = json.loads((setup / "ipc-tail-poc/cargo-rustc.json").read_text())
args = spec["args"].copy()
dest = root / "sample-codecs-combined-build"
dest.mkdir(exist_ok=True)
args[args.index("--out-dir")+1] = str(dest)
args.extend(["--extern", str("lz4=" + str(next((setup/"source"/"target/release/deps").glob("liblz4-*.rlib"))))])
subprocess.run(args, cwd=setup/"source", env={**os.environ, **spec["env"]}, check=True)
library, = dest.glob("libmito2-*.rlib")
deps = Path("target/release/deps")
exact = [args[0], "--edition=2024", "-Copt-level=3", "-Cdebuginfo=0", "-Clink-arg=-fuse-ld=lld",
         "-L", f"dependency={deps}", "--extern", f"mito2={library}"]
for name in ("serde_json","tokio"):
    dep = next(x for x in args if x.startswith(name+"="))
    exact += ["--extern", dep.replace(".rmeta",".rlib")]
for path in (setup/"source"/"target/release/build").glob("*/out"):
    exact += ["-L", f"native={path}"]
subprocess.run(exact + [str(root/"dense-reader-scan.rs"), "-o", str(root/"sample-codecs-combined-scan")],
               cwd=setup/"source", check=True)
subprocess.run(exact + [str(root/"rewrite-sst.rs"), "-o", str(root/"sample-codecs-combined-rewrite")],
               cwd=setup/"source", check=True)
