"""Count cache requests and over-read when coalescing dense sample suffix ranges."""
import ctypes
import json
from pathlib import Path
import struct

zstd = ctypes.CDLL("libzstd.so.1")
zstd.ZSTD_decompress.argtypes = (ctypes.c_void_p, ctypes.c_size_t, ctypes.c_char_p, ctypes.c_size_t)
zstd.ZSTD_decompress.restype = ctypes.c_size_t

reference = struct.Struct("<QIIQHHI")
block = struct.Struct("<IQQIqqQII")
column = struct.Struct("<IIQIIQHHII")

def windows(part, reference_bytes, depth, table):
    offset, stored, decoded, _, _, compression, _ = reference.unpack_from(reference_bytes, 40)
    part.seek(offset)
    data = part.read(stored)
    if compression:
        output = ctypes.create_string_buffer(decoded)
        assert zstd.ZSTD_decompress(output, decoded, data, stored) == decoded
        data = output.raw
    kind, count = struct.unpack_from("<IQ", data)
    cursor = 12
    if depth == 2:
        assert kind == 1
        for _ in range(count):
            first, _, last = struct.unpack_from("<IQI", data, cursor)
            if first <= table <= last:
                yield from windows(part, data[cursor:cursor + 72], 1, table)
            cursor += 72
    else:
        assert kind == 0
        selected = []
        for _ in range(count):
            row_table, _, _, _, _, _, _, _, columns = block.unpack_from(data, cursor)
            cursor += block.size
            ranges = []
            for _ in range(columns):
                role, _, start, size, _, _, _, _, _, _ = column.unpack_from(data, cursor)
                cursor += column.size
                if row_table == table and role in (1, 2, 3, 4):
                    ranges.append((start, start + size))
            selected.append(ranges)
        yield selected
    assert len(data) == cursor

def summarize(groups, gap_limit):
    ranges = merged = requested = covered = 0
    for blocks in groups:
        cursor = 0
        while cursor < len(blocks):
            aggregate = []
            used = 0
            start_block = cursor
            while cursor < min(len(blocks), start_block + 128):
                next_aggregate = aggregate.copy()
                next_used = used
                for start, end in blocks[cursor]:
                    if next_aggregate and 0 <= start - next_aggregate[-1][1] <= gap_limit and end - next_aggregate[-1][0] <= 256 * 1024:
                        next_used += end - next_aggregate[-1][1]
                        next_aggregate[-1] = (next_aggregate[-1][0], end)
                    else:
                        next_aggregate.append((start, end))
                        next_used += end - start
                if next_used > 256 * 1024 and cursor > start_block:
                    break
                aggregate, used = next_aggregate, next_used
                ranges += len(blocks[cursor])
                requested += sum(end - start for start, end in blocks[cursor])
                cursor += 1
            merged += len(aggregate)
            covered += used
    return ranges, merged, requested, covered

root = Path("value-sequences-constant-fixture/db-data/data/greptime/public/1024/1024_0000000000/data")
inventory = json.loads(Path("flat-raw-merge-constant-files.json").read_text())
for table in (1036, 1126):
    groups = []
    for file in inventory:
        with (root / file["file_id"] / "part-0.samples").open("rb") as part:
            part.seek(-24, 2)
            magic, count, _ = struct.unpack("<8sQQ", part.read())
            if magic != b"NARTGRP1":
                continue
            assert count % 108 == 0
            part.seek(-24 - count, 2)
            index = part.read(count)
            for at in range(0, count, 108):
                first, _, last = struct.unpack_from("<IQI", index, at)
                if first <= table <= last:
                    depth, = struct.unpack_from("<I", index, at + 72)
                    groups.extend(windows(part, index[at:at + 72], depth, table))
    assert groups
    for gap_limit in (0, 4096):
        ranges, merged, requested, covered = summarize(groups, gap_limit)
        print(f"{table=} {gap_limit=} {ranges=:,} {merged=:,} "
              f"requested={requested:,} overread={covered-requested:,}")
