"""Inspect dense SST metadata to quantify frame frequency without decoding sample data."""
import ctypes
import os
import struct
import sys
from collections import Counter, defaultdict
from pathlib import Path

zstd = ctypes.CDLL("libzstd.so.1")
zstd.ZSTD_decompress.argtypes = (ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p, ctypes.c_size_t)
zstd.ZSTD_decompress.restype = ctypes.c_size_t

page_ref = struct.Struct("<QIIQHHI")
block = struct.Struct("<IQQIqqQII")
column = struct.Struct("<IIQIIQHHII")
group_size = 108
target = int(sys.argv[1])
include_raw = os.environ.get("DENSE_FRAMES_INCLUDE_RAW") == "1"
frames = open(os.environ["DENSE_FRAMES"], "wb") if "DENSE_FRAMES" in os.environ else None
totals = defaultdict(lambda: [0, 0, 0, 0])
ops = Counter()
spans = defaultdict(list)

def inspect_page(part, reference, depth):
    offset, stored, decoded, _, encoding, compression, _ = page_ref.unpack_from(reference, 40)
    assert encoding == 1, (offset, stored, decoded, encoding, compression, depth, reference.hex())
    part.seek(offset)
    data = part.read(stored)
    if compression:
        output = ctypes.create_string_buffer(decoded)
        result = zstd.ZSTD_decompress(output, decoded, data, len(data))
        assert result == decoded
        data = output.raw
    kind, count = struct.unpack_from("<IQ", data)
    pos = 12
    if depth == 2:
        assert kind == 1
        for _ in range(count):
            first, _, last = struct.unpack_from("<IQI", data, pos)
            if first <= target <= last:
                inspect_page(part, data[pos:pos + 72], 1)
            pos += 72
    else:
        assert kind == 0
        for _ in range(count):
            table, tsid, _, _, minimum, maximum, _, rows, columns = block.unpack_from(data, pos)
            pos += block.size
            for _ in range(columns):
                if table == target:
                    role, _, offset, stored, decoded, _, encoding, compression, _, _ = column.unpack_from(data, pos)
                    if frames and role == int(os.environ.get("DENSE_FRAME_ROLE", "4")) and (compression == 1 or include_raw):
                        part.seek(offset)
                        header = (stored, decoded, compression) if include_raw else (stored, decoded)
                        frames.write(struct.pack("<" + "I" * len(header), *header))
                        frames.write(part.read(stored))
                    if role == 3:
                        assert encoding == 6 and compression == 0 and stored == 1
                        part.seek(offset)
                        ops[part.read(1).hex()] += rows
                    if role == 1:
                        assert encoding == 1 and compression == 0 and stored == 16
                        part.seek(offset)
                        start, step = struct.unpack("<qq", part.read(stored))
                        assert (start, start + step * (rows - 1)) == (minimum, maximum)
                        spans[tsid].append((Path(part.name).parent.name, start, step, rows))
                    stats = totals[(role, encoding, compression)]
                    stats[0] += 1
                    stats[1] += rows
                    stats[2] += stored
                    stats[3] += decoded
                pos += column.size
    assert pos == len(data)

for path in sys.argv[2:]:
    with open(path, "rb") as part:
        part.seek(-24, os.SEEK_END)
        magic, index_len, _ = struct.unpack("<8sQQ", part.read())
        assert magic == b"NARTGRP1" and index_len % group_size == 0
        part.seek(-24 - index_len, os.SEEK_END)
        index = part.read(index_len)
        for pos in range(0, index_len, group_size):
            first, _, last = struct.unpack_from("<IQI", index, pos)
            depth = struct.unpack_from("<I", index, pos + 72)[0]
            if first <= target <= last:
                inspect_page(part, index[pos:pos + 72], depth)

print("operation byte and rows", dict(ops))
print("role encoding compression frames rows stored_bytes decoded_bytes")
for key, stats in sorted(totals.items()):
    print(*key, *stats)

overlap = Counter()
for series, blocks in spans.items():
    points = defaultdict(list)
    for file, start, step, rows in blocks:
        for timestamp in range(start, start + rows * step, step) if step else [start] * rows:
            points[timestamp].append(file)
    overlap["series"] += 1
    overlap["blocks"] += len(blocks)
    overlap["rows"] += sum(b[3] for b in blocks)
    overlap["duplicate rows"] += sum(len(files) - 1 for files in points.values())
    intervals = [(start, start + step * (rows - 1)) for _, start, step, rows in blocks]
    overlap["cross-file overlapping pairs"] += sum(
        max(a,c) <= min(b,d)
        for i,(a,b) in enumerate(intervals)
        for j,(c,d) in enumerate(intervals[:i])
        if blocks[i][0] != blocks[j][0]
    )
    overlap["cross-file pairs"] += sum(blocks[i][0] != blocks[j][0]
        for i in range(len(blocks)) for j in range(i))
    overlap["merge switches"] += sum(
        a != b for a,b in zip(
            [files[0] for _, files in sorted(points.items())],
            [files[0] for _, files in sorted(points.items())][1:]
        )
    )
print(dict(overlap))
select = sorted(spans)
print("single", select[len(select)//2])
print("scattered", ",".join(str(select[i * len(select) // 32]) for i in range(32)))
