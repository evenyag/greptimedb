import json
import os
from pathlib import Path
import subprocess

root = Path(__file__).resolve().parent
setup = root.parents[1] / "narthex-e6784fbfb-setup"
source = root / "scalar-dense-merge-probe-source"
spec = json.loads((setup / "ipc-tail-poc/cargo-rustc.json").read_text())
args = spec["args"].copy()
dest = root / "scalar-dense-merge-retained-build"
dest.mkdir(exist_ok=True)
args[args.index("--out-dir") + 1] = str(dest)
deps = setup / "source/target/release/deps"
args += ["--extern", f"lz4={next(deps.glob('liblz4-*.rlib'))}"]
if not os.environ.get("NARTHEX_RETAINED_LINK_ONLY"):
    subprocess.run(args, cwd=source, env={**os.environ, **spec["env"]}, check=True)
library, = dest.glob("libmito2-*.rlib")
link = [args[0], "--edition=2024", "-Copt-level=3", "-Cdebuginfo=0",
        "-Clink-arg=-fuse-ld=lld", "-L", f"dependency={deps}", "--extern", f"mito2={library}"]
for name in ("serde_json", "tokio", "datatypes", "futures"):
    dependency = next(arg for arg in args if arg.startswith(name + "="))
    link += ["--extern", dependency.replace(".rmeta", ".rlib")]
for path in (setup / "source/target/release/build").glob("*/out"):
    link += ["-L", f"native={path}"]
subprocess.run(link + [str(root / "invariant-rate-fixture-parity.rs"),
                       "-o", str(root / "invariant-rate-fixture-parity")], cwd=source, check=True)
