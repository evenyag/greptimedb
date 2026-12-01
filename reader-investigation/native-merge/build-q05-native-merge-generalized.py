import json
import subprocess
from pathlib import Path

root = Path(__file__).resolve().parent
setup = root.parents[1] / "narthex-e6784fbfb-setup"
spec = json.loads((setup / "ipc-tail-poc/cargo-rustc.json").read_text())
args = spec["args"]
library, = (root/"flat-dedup-boundary-build").glob("libmito2-*.rlib")
command = [args[0], "--edition=2024", "-Copt-level=3", "-Cdebuginfo=0", "-Clink-arg=-fuse-ld=lld",
           "-L", "dependency=target/release/deps", "--extern", f"mito2={library}"]
for name in ("api", "datatypes", "futures", "tokio"):
    dep = next(x for x in args if x.startswith(name + "="))
    command += ["--extern", dep.replace(".rmeta", ".rlib")]
for path in (setup/"source"/"target/release/build").glob("*/out"):
    command += ["-L", f"native={path}"]
subprocess.run(command + [str(root/"q05-native-merge-generalized.rs"), "-o", str(root/"q05-native-merge-generalized")],
               cwd=setup/"source", check=True)
