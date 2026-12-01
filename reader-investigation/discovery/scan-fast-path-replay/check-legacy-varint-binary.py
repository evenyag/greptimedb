"""Verify the compiled legacy varint loop has no out-of-line byte reads."""
import argparse
from pathlib import Path
import re
import subprocess

parser = argparse.ArgumentParser()
parser.add_argument("binary", type=Path)
parser.add_argument("--expected-calls", type=int, required=True)
parser.add_argument("--assembly", type=Path)
args = parser.parse_args()
prefix = "<mito2::series_index::columnar::codec::Cursor>::"
symbols = subprocess.check_output(["nm", "-S", "-C", "--defined-only", args.binary], text=True)
pattern = re.compile(r"^(\S+)\s+(\S+)\s+[tT]\s+" + re.escape(prefix) + r"varint(?:\..+)?$", re.M)
addresses = [(int(address, 16), int(size, 16)) for address, size in pattern.findall(symbols)]
if not addresses:
    print(f"{args.binary} has no standalone Cursor::varint symbol")
    if args.expected_calls != 0:
        raise SystemExit("expected direct-call evidence from the control")
    raise SystemExit(0)

chunks = [
    subprocess.check_output([
        "objdump", "-dC", f"--start-address={address:#x}",
        f"--stop-address={address + size:#x}", str(args.binary),
    ], text=True)
    for address, size in addresses
]
if args.assembly:
    args.assembly.write_text("\n".join(chunks))
calls = sum("call" in line and prefix + "u8" in line for chunk in chunks for line in chunk.splitlines())
print(f"{args.binary} contains {calls} direct checked byte-read call sites in Cursor::varint")
assert calls == args.expected_calls, (args.binary, calls, args.expected_calls)
