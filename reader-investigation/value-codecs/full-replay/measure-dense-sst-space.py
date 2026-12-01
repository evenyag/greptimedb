"""Attribute every byte of the dense sample parts using the SST directory."""
import collections
import ctypes
import json
import struct
import sys
from pathlib import Path

ZSTD = ctypes.CDLL("libzstd.so.1")
ZSTD.ZSTD_decompress.argtypes = (
    ctypes.c_void_p, ctypes.c_size_t, ctypes.c_char_p, ctypes.c_size_t,
)
ZSTD.ZSTD_decompress.restype = ctypes.c_size_t
PAGE = struct.Struct("<QIIQHHI")
BLOCK = struct.Struct("<IQQIqqQII")
COLUMN = struct.Struct("<IIQIIQHHII")
ROLES = {1: "timestamp", 2: "sequence", 3: "operation", 4: "value"}


def page(file, reference, depth, totals, codecs):
    offset, stored, decoded, _, encoding, compression, _ = PAGE.unpack_from(reference, 40)
    assert encoding == 1 and compression in (0, 1)
    file.seek(offset)
    raw = file.read(stored)
    if compression:
        output = ctypes.create_string_buffer(decoded)
        assert ZSTD.ZSTD_decompress(output, decoded, raw, stored) == decoded
        raw = output.raw
    kind, count = struct.unpack_from("<IQ", raw)
    pos = 12
    if depth == 2:
        assert kind == 1
        for _ in range(count):
            page(file, raw[pos:pos + 72], 1, totals, codecs)
            pos += 72
    else:
        assert kind == 0
        for _ in range(count):
            *_, rows, columns = BLOCK.unpack_from(raw, pos)
            totals["rows"] += rows
            totals["blocks"] += 1
            pos += BLOCK.size
            for _ in range(columns):
                role, _, _, size, _, _, enc, comp, _, _ = COLUMN.unpack_from(raw, pos)
                label = ROLES[role]
                totals[label] += size
                codecs[f"{label}/{enc}/{comp}"] += size
                pos += COLUMN.size
    assert pos == len(raw), file.name


def inspect(path, totals, codecs):
    size = path.stat().st_size
    with path.open("rb") as file:
        assert file.read(12) == b"GTSAMPLE\x01\x00\x00\x00", path
        file.seek(-24, 2)
        magic, length, _ = struct.unpack("<8sQQ", file.read())
        assert magic == b"NARTGRP1" and length % 108 == 0
        file.seek(-24 - length, 2)
        directory = file.read(length)
        totals["sample_bytes"] += size
        totals["header_directory_footer"] += 16 + length + 24
        start = 16
        for pos in range(0, length, 108):
            entry = directory[pos:pos + 108]
            offset, stored, *_ = PAGE.unpack_from(entry, 40)
            depth, payload_end, key_end, rows, blocks = struct.unpack_from("<IQQQQ", entry, 72)
            next_start = offset + stored
            assert start < payload_end < key_end <= offset < next_start
            before = sum(totals[k] for k in ROLES.values())
            row_count, block_count = totals["rows"], totals["blocks"]
            page(file, entry, depth, totals, codecs)
            assert sum(totals[k] for k in ROLES.values()) - before == payload_end - start
            assert (totals["rows"] - row_count, totals["blocks"] - block_count) == (rows, blocks)
            totals["primary_key_area"] += key_end - payload_end
            totals["metadata_pages"] += next_start - key_end
            start = next_start
        assert start + length + 24 == size


for path in sys.argv[1:]:
    totals = collections.Counter()
    codecs = collections.Counter()
    parts = sorted(Path(path).glob("*/*samples"))
    for part in parts:
        with part.open("rb") as stream:
            if stream.read(12) != b"GTSAMPLE\x01\x00\x00\x00":
                continue
        inspect(part, totals, codecs)
    assert totals["sample_bytes"] == sum(totals[k] for k in [
        *ROLES.values(), "primary_key_area", "metadata_pages", "header_directory_footer"
    ])
    print(json.dumps({"path": path, "totals": totals, "stored_bytes_by_codec": codecs}, sort_keys=True))
