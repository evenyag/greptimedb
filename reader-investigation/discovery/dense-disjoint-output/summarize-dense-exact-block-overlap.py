"""Count retained dense blocks that can use scalar Put merge metadata."""
import argparse
from collections import Counter, defaultdict
from statistics import median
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
TABLES = (1036, 1126)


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
            table, tsid, key_at, key_len, start, end, ordinal, rows, columns = BLOCK.unpack_from(data, pos)
            pos += BLOCK.size
            if table in TABLES:
                key = part[key_at:key_at + key_len]
                assert len(key) == key_len
                yield table, tsid, key, ordinal, rows, start, end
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
parser.add_argument("--shapes", type=Path)

args = parser.parse_args()
inventory = json.loads(args.files.read_text())
series = defaultdict(lambda: defaultdict(list))
coarse = defaultdict(lambda: defaultdict(set))
for entry in inventory:
    path = args.region / entry["file_id"] / "part-0.samples"
    with path.open("rb") as file, mmap.mmap(file.fileno(), 0, access=mmap.ACCESS_READ) as part:
        for table, tsid, key, ordinal, n, start, end in blocks(part):
            series[table][key].append((start, end, ordinal, n))
            coarse[table][tsid].add(key)
print("| Metric table | Exact series | Blocks | Median blocks per series | Rows | Interval overlaps | Boundary ties | Strictly disjoint series | Coarse-key collisions |")
print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
for table, entries in sorted(series.items()):
    cnt = Counter()
    for ranges in entries.values():
        prior_end = None
        disjoint = True
        for start, end, _, rows in sorted(ranges):
            assert start <= end and rows > 0
            cnt["blocks"] += 1
            cnt["rows"] += rows
            if prior_end is not None:
                if start <= prior_end:
                    disjoint = False
                    cnt["ties" if start == prior_end else "overlaps"] += 1
                prior_end = max(end, prior_end)
            else:
                prior_end = end
        cnt["disjoint"] += disjoint
    collision = sum(len(keys) > 1 for keys in coarse[table].values())
    print(f"| {table} | {len(entries):,} | {cnt['blocks']:,} | {median(map(len, entries.values())):.0f} | "
          f"{cnt['rows']:,} | {cnt['overlaps']:,} | {cnt['ties']:,} | {cnt['disjoint']:,} | {collision:,} |")

if args.shapes:
    counts = {
        table: [(list(shape), count) for shape, count in sorted(
            Counter(tuple(record[3] for record in sorted(ranges)) for ranges in entries.values()).items()
        )]
        for table, entries in series.items()
    }
    args.shapes.write_text(json.dumps(counts) + "\n")
