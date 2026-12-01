"""Count retained dense blocks that can use scalar Put merge metadata."""
import argparse
from collections import Counter, defaultdict
import ctypes
import json
import mmap
from pathlib import Path
import struct

ZSTD = ctypes.CDLL("libzstd.so.1")
ZSTD.ZSTD_decompress.argtypes = (
    ctypes.c_void_p, ctypes.c_size_t, ctypes.c_char_p, ctypes.c_size_t,
)
ZSTD.ZSTD_decompress.restype = ctypes.c_size_t
REFERENCE = struct.Struct("<QIIQHHI")
BLOCK = struct.Struct("<IQQIqqQII")
COLUMN = struct.Struct("<IIQIIQHHII")
TABLES = (1038, 1036, 1126)


def descriptor_blocks(part, reference, depth):
    offset, stored, decoded, _, _, compression, _ = REFERENCE.unpack_from(reference, 40)
    data = part[offset:offset + stored]
    if compression:
        result = ctypes.create_string_buffer(decoded)
        assert ZSTD.ZSTD_decompress(result, decoded, data, stored) == decoded
        data = result.raw
    kind, count = struct.unpack_from("<IQ", data)
    pos = 12
    if depth == 2:
        assert kind == 1
        for _ in range(count):
            first, _, last = struct.unpack_from("<IQI", data, pos)
            if any(first <= table <= last for table in TABLES):
                yield from descriptor_blocks(part, data[pos:pos + 72], 1)
            pos += 72
    else:
        assert depth == 1 and kind == 0
        for _ in range(count):
            table, _, _, _, start, end, _, rows, columns = BLOCK.unpack_from(data, pos)
            pos += BLOCK.size
            if table in TABLES:
                refs = {}
                for index in range(columns):
                    col = COLUMN.unpack_from(data, pos + index * COLUMN.size)
                    refs[col[0]] = col
                yield table, rows, start, end, refs
            pos += columns * COLUMN.size
    assert pos == len(data)


def blocks(part):
    magic, size, _ = struct.unpack_from("<8sQQ", part, len(part) - 24)
    if magic != b"NARTGRP1":
        return
    assert size % 108 == 0
    base = len(part) - 24 - size
    for pos in range(base, base + size, 108):
        first, _, last = struct.unpack_from("<IQI", part, pos)
        if any(first <= table <= last for table in TABLES):
            depth, = struct.unpack_from("<I", part, pos + 72)
            yield from descriptor_blocks(part, part[pos:pos + 72], depth)


parser = argparse.ArgumentParser()
parser.add_argument("--region", type=Path, default=Path(
    "value-sequences-constant-fixture/db-data/data/greptime/public/1024/1024_0000000000/data"
))
parser.add_argument("--files", type=Path, default=Path("flat-raw-merge-constant-files.json"))
arguments = parser.parse_args()
root = arguments.region
inventory = json.loads(arguments.files.read_text())
for entry in inventory:
    path = root / entry["file_id"] / "part-0.samples"
    with path.open("rb") as file, mmap.mmap(file.fileno(), 0, access=mmap.ACCESS_READ) as part:
        for table, _, _, _, refs in blocks(part):
            for col in refs.values():
                print(table, entry["file_id"], col[2], col[3], col[5], sep="\t")
