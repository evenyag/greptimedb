"""Compile optimized PromQL tests against retained release dependency artifacts."""
import json
import os
import subprocess
from pathlib import Path

root = Path(__file__).resolve().parent
setup = root.parents[1] / "narthex-e6784fbfb-setup"
repo = setup / "source"
deps = repo / "target/release/deps"
output = root / "segmented-range-build"
output.mkdir(exist_ok=True)
spec = json.loads((setup / "ipc-tail-poc/cargo-rustc.json").read_text())
args = spec["args"]
existing = {value.split("=", 1)[0]: Path(value.split("=", 1)[1])
            for index, value in enumerate(args) if index and args[index - 1] == "--extern"}
rustc = args[0]
base = [rustc, "--edition=2024", "-Copt-level=3", "-Cdebuginfo=0", "-L", f"dependency={deps}",
        "-L", f"dependency={output}"]


def library(name):
    candidates = sorted(deps.glob(f"lib{name}-*.rlib"), key=lambda p: p.stat().st_mtime)
    if name in existing:
        candidate = existing[name]
        if candidate.suffix == ".rmeta":
            candidate = candidate.with_suffix(".rlib")
        assert candidate.is_file(), candidate
        return candidate
    assert candidates, name
    return candidates[0]


def compile_registry(name, version, imports, features=()):
    source, = Path.home().glob(f".cargo/registry/src/*/{name}-{version}/src/lib.rs")
    target = output / f"lib{name}.rlib"
    command = [*base, str(source), "--crate-name", name, "--crate-type", "rlib",
               "-C", f"metadata=segments-{name}", "-o", str(target)]
    for dep, file in imports.items():
        command += ["--extern", f"{dep}={file}"]
    for feature in features:
        command += ["--cfg", f'feature="{feature}"']
    subprocess.run(command, cwd=repo, check=True)
    return target


cobs = compile_registry("cobs", "0.3.0", {"thiserror": library("thiserror")})
postcard = compile_registry("postcard", "1.1.3", {"cobs": cobs, "serde": library("serde")}, ("alloc", "use-std"))
packages = """ahash async_trait bytemuck common_error common_macro common_query common_recordbatch
    common_runtime common_telemetry datafusion datafusion_common datafusion_expr datatypes futures
    greptime_proto lazy_static mito_codec prometheus prost regex serde snafu stacker store_api
    table tokio twox_hash api criterion rand""".split()
imports = {name: library(name) for name in packages}
imports["postcard"] = postcard
env = {**os.environ, **spec["env"]}
env.update(CARGO_PKG_NAME="promql", CARGO_CRATE_NAME="promql",
           CARGO_MANIFEST_DIR=str(repo / "src/promql"),
           CARGO_MANIFEST_PATH=str(repo / "src/promql/Cargo.toml"))
def dependency_flags():
    flags = []
    for name, file in imports.items():
        flags += ["--extern", f"{name}={file}"]
    for path in (repo / "target/release/build").glob("*/out"):
        flags += ["-L", f"native={path}"]
    return flags


def control_source():
    control = output / "control"
    control.mkdir(exist_ok=True)
    archive = subprocess.check_output(
        ["git", "archive", "7a6675d", "src/promql", "tests/compatibility/wire/raw_series_source"], cwd=repo)
    subprocess.run(["tar", "-xf", "-", "-C", control], input=archive, check=True)
    return control


def test(control=False):
    source = control_source() if control else repo
    binary = output / ("promql-tests-control" if control else "promql-tests")
    command = [*base, "--crate-name", "promql", "--test", "-Clink-arg=-fuse-ld=lld",
               str(source / "src/promql/src/lib.rs"), "-o", str(binary), *dependency_flags()]
    print(f"Compiling PromQL unit tests from {source}", flush=True)
    source_env = {**env, "CARGO_MANIFEST_DIR": str(source / "src/promql"),
                  "CARGO_MANIFEST_PATH": str(source / "src/promql/Cargo.toml")}
    subprocess.run(command, check=True, env=source_env, cwd=source)
    flags = ["--exact", "histogram_eval::legacy_bridge::tests::scale_and_divide_by_are_the_native_mul_and_div"] if control else ["range_eval::tests", "--test-threads", "2"]
    subprocess.run([binary, *flags], cwd=source, check=True)


def probe_library(name, source):
    library = output / f"lib{name}.rlib"
    print(f"Compiling {name}", flush=True)
    command = [*base, "--crate-name", name, "--crate-type", "rlib",
               str(source / "src/promql/src/lib.rs"), "-o", str(library),
               *dependency_flags()]
    source_env = {**env, "CARGO_MANIFEST_DIR": str(source / "src/promql"),
                  "CARGO_MANIFEST_PATH": str(source / "src/promql/Cargo.toml")}
    subprocess.run(command, check=True, env=source_env, cwd=source)
    return library


def bench(grid=False, instant=False, fragments=False, shape=False):
    if shape:
        control = output / "libpromql_instant_fragments.rlib"
        assert control.is_file()
        libraries = {"promql_control": control, "promql_candidate": probe_library("promql_rate_shape", repo)}
    elif fragments:
        control = output / "libpromql_instant_grid.rlib"
        assert control.is_file()
        libraries = {"promql_control": control, "promql_candidate": probe_library("promql_instant_fragments", repo)}
    elif instant:
        control = output / "libpromql_grid_batch.rlib"
        assert control.is_file()
        libraries = {"promql_control": control, "promql_candidate": probe_library("promql_instant_grid", repo)}
    elif grid:
        # This library was built from the previously verified bulk-ingest change.
        control = output / "libpromql_candidate.rlib"
        assert control.is_file()
        libraries = {"promql_control": control, "promql_candidate": probe_library("promql_grid_batch", repo)}
    else:
        libraries = {"promql_control": probe_library("promql_control", control_source()),
                     "promql_candidate": probe_library("promql_candidate", repo)}
    binary = output / ("rate-shape-probe" if shape else "instant-fragments-probe" if fragments else "instant-grid-probe" if instant else "grid-range-probe" if grid else "full-range-probe")
    source = root / ("rate-shape-full-probe.rs" if shape else "instant-grid-fragment-probe.rs" if fragments else "instant-grid-full-probe.rs" if instant else "segmented-range-full-probe.rs")
    command = [*base, "-Clink-arg=-fuse-ld=lld", str(source),
               "-o", str(binary), *dependency_flags()]
    for name, library in libraries.items():
        command += ["--extern", f"{name}={library}"]
    subprocess.run(command, check=True, cwd=repo)
    subprocess.run([binary], check=True, cwd=root)


if __name__ == "__main__":
    mito, = (root / "shared-sequence-probe-build").glob("libmito2-*.rlib")
    control = output / "libpromql_rate_shape.rlib"
    candidate = output / "libpromql_single_float_window.rlib"
    binary = output / "single-float-window-real-probe"
    cmd = [*base, "-Clink-arg=-fuse-ld=lld", str(root / "single-float-window-real-probe.rs"),
           "-o", str(binary), *dependency_flags(), "--extern", f"serde_json={library('serde_json')}", "--extern", f"mito2={mito}",
           "--extern", f"promql_control={control}", "--extern", f"promql_candidate={candidate}"]
    subprocess.run(cmd, check=True, cwd=repo)
