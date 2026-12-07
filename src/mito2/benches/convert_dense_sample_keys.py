#!/usr/bin/env python3
# Copyright 2023 Greptime Team
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Convert dense benchmark parts without re-encoding their sample columns."""
import argparse
import ctypes
import hashlib
import json
import mmap
from pathlib import Path
import struct
import time

TRAILER = struct.Struct("<8sQQ")
ROOT = struct.Struct("<40sQIIHHI")
GROUP = struct.Struct("<64sIQQQQQ")
BLOCK = struct.Struct("<IQQIqqQII")
COLUMN = struct.Struct("<IIQIIHHII")
PAGE = struct.Struct("<IQ")
FRAME_BYTES = 64 * 1024
ZSTD = ctypes.CDLL("libzstd.so.1")
for name, args in [
    ("decompress", [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_char_p, ctypes.c_size_t]),
    ("compress", [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_char_p, ctypes.c_size_t, ctypes.c_int]),
    ("compressBound", [ctypes.c_size_t]),
]:
    fn = getattr(ZSTD, f"ZSTD_{name}")
    fn.argtypes = args
    fn.restype = ctypes.c_size_t


def decompress(data, size):
    buffer = ctypes.create_string_buffer(size)
    if ZSTD.ZSTD_decompress(buffer, size, data, len(data)) != size:
        raise ValueError("invalid Zstd page")
    return buffer.raw


def unpack_page(source, ref):
    _, offset, stored, decoded, encoding, compression, _ = ROOT.unpack(ref)
    assert encoding == 1 and compression in (0, 1)
    body = source[offset:offset + stored]
    return decompress(body, decoded) if compression else body


def pack_page(output, bounds, raw):
    capacity = ZSTD.ZSTD_compressBound(len(raw))
    compressed = ctypes.create_string_buffer(capacity)
    size = ZSTD.ZSTD_compress(compressed, capacity, raw, len(raw), 1)
    assert size <= capacity
    stored, compression = (compressed.raw[:size], 1) if size < len(raw) else (raw, 0)
    ref = ROOT.pack(bounds, output.tell(), len(stored), len(raw), 1, compression, 0)
    output.write(stored)
    return ref


def keys(source, start, end, logical_end):
    logical = logical_end - start
    count = (logical + FRAME_BYTES - 1) // FRAME_BYTES
    sizes = struct.unpack_from(f"<{count}I", source, start)
    offset = start + 4 * count
    chunks = []
    for i, size in enumerate(sizes):
        decoded = min(logical - i * FRAME_BYTES, FRAME_BYTES)
        assert 0 < size <= decoded
        body = source[offset:offset + size]
        chunks.append(decompress(body, decoded) if size < decoded else body)
        offset += size
    assert offset == end
    return b"".join(chunks)


def rewrite_page(source, output, ref, depth, shift, payload, key_area, audit):
    raw = unpack_page(source, ref)
    kind, count = PAGE.unpack_from(raw)
    rewritten = bytearray(raw[:PAGE.size])
    at = PAGE.size
    if depth == 2:
        assert kind == 1
        for _ in range(count):
            child = raw[at:at + ROOT.size]
            rewritten.extend(rewrite_page(source, output, child, 1, shift, payload, key_area, audit))
            at += ROOT.size
    else:
        assert depth == 1 and kind == 0
        for _ in range(count):
            table, tsid, offset, length, *_rest, columns = BLOCK.unpack_from(raw, at)
            start = offset - payload[1]
            assert start >= 0 and length > 0 and start + length <= len(key_area)
            exact = key_area[start:start + length]
            previous = audit.setdefault((table, tsid), exact)
            if exact != previous:
                raise ValueError(f"ambiguous exact key for {(table, tsid)}")
            rewritten.extend(raw[at:at + 12])
            rewritten.extend(raw[at + 24:at + BLOCK.size])
            at += BLOCK.size
            for _ in range(columns):
                role, column, offset, stored, *rest = COLUMN.unpack_from(raw, at)
                assert payload[0] <= offset <= offset + stored <= payload[1]
                rewritten.extend(COLUMN.pack(role, column, offset + shift, stored, *rest))
                at += COLUMN.size
    assert at == len(raw)
    return pack_page(output, ref[:40], bytes(rewritten))


def convert(source, output, audit):
    magic, index_size, manifest_size = TRAILER.unpack_from(source, len(source) - TRAILER.size)
    assert magic == b"NXSAMPLE" and index_size % GROUP.size == 0
    manifest_start = len(source) - TRAILER.size - manifest_size
    manifest = json.loads(source[manifest_start:manifest_start + manifest_size])
    assert manifest["layout"] == "series_blocks"
    manifest["layout"] = "benchmark_id_only_blocks"
    directory = bytearray()
    start = 16
    output.write(source[:start])
    payload_hash = hashlib.sha256()
    for ref, depth, payload_end, key_end, logical_end, rows, blocks in GROUP.iter_unpack(
        source[manifest_start - index_size:manifest_start]
    ):
        shift = output.tell() - start
        payload = source[start:payload_end]
        payload_hash.update(payload)
        output.write(payload)
        new_payload_end = output.tell()
        new_ref = rewrite_page(
            source, output, ref, depth, shift, (start, payload_end),
            keys(source, payload_end, key_end, logical_end), audit,
        )
        directory.extend(GROUP.pack(new_ref, depth, new_payload_end, new_payload_end, new_payload_end, rows, blocks))
        _, offset, stored, *_ = ROOT.unpack(ref)
        start = offset + stored
    assert start == manifest_start - index_size
    descriptor = json.dumps(manifest, separators=(",", ":")).encode()
    output.write(directory)
    output.write(descriptor)
    output.write(TRAILER.pack(magic, len(directory), len(descriptor)))
    return len(directory) + len(descriptor) + TRAILER.size, payload_hash.hexdigest()


def verify_payload(path, expected_digest):
    digest = hashlib.sha256()
    with path.open("rb") as file, mmap.mmap(file.fileno(), 0, access=mmap.ACCESS_READ) as output:
        magic, index_size, manifest_size = TRAILER.unpack_from(output, len(output) - TRAILER.size)
        assert magic == b"NXSAMPLE"
        manifest_start = len(output) - TRAILER.size - manifest_size
        manifest = json.loads(output[manifest_start:manifest_start + manifest_size])
        assert manifest["layout"] == "benchmark_id_only_blocks"
        start = 16
        for ref, _, payload_end, key_end, logical_end, _, _ in GROUP.iter_unpack(
            output[manifest_start - index_size:manifest_start]
        ):
            assert start < payload_end == key_end == logical_end
            digest.update(output[start:payload_end])
            _, offset, stored, *_ = ROOT.unpack(ref)
            start = offset + stored
        assert start == manifest_start - index_size
    assert digest.hexdigest() == expected_digest, path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("parts", nargs="+", type=Path)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    audit = {}
    inventory = []
    start = time.monotonic()
    for part in args.parts:
        target = args.output / part.parent.name / part.name
        target.parent.mkdir(exist_ok=True)
        temporary = target.with_suffix(".samples.incomplete")
        try:
            with part.open("rb") as file, mmap.mmap(file.fileno(), 0, access=mmap.ACCESS_READ) as source:
                with temporary.open("xb") as output:
                    tail_size, digest = convert(source, output, audit)
            verify_payload(temporary, digest)
            temporary.rename(target)
        finally:
            temporary.unlink(missing_ok=True)
        inventory.append({"source": str(part.resolve()), "output": str(target.resolve()),
                          "source_bytes": part.stat().st_size, "file_size": target.stat().st_size,
                          "tail_size": tail_size, "payload_sha256": digest})
    summary = {"parts": inventory, "unique_ids": len(audit), "seconds": time.monotonic() - start}
    with (args.output / "keys.bin").open("xb") as output:
        for (table, tsid), exact in sorted(audit.items()):
            output.write(struct.pack("<IQI", table, tsid, len(exact)))
            output.write(exact)
    (args.output / "conversion.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
