"""Count cross-SST time-range overlaps per table using only dense block descriptors."""
import ctypes
import struct
from collections import Counter, defaultdict
from pathlib import Path

zstd = ctypes.CDLL("libzstd.so.1")
zstd.ZSTD_decompress.argtypes = (
    ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p, ctypes.c_size_t
)
zstd.ZSTD_decompress.restype = ctypes.c_size_t
page_reference = struct.Struct("<QIIQHHI")
block = struct.Struct("<IQQIqqQII")
group_size = 108
column_size = struct.calcsize("<IIQIIQHHII")
series = defaultdict(list)
sst_bounds = {}


def visit_page(part, entry, depth, sst):
    offset, stored, length, _, encoding, compression, _ = page_reference.unpack_from(entry, 40)
    assert encoding == 1
    part.seek(offset)
    data = part.read(stored)
    assert len(data) == stored
    if compression:
        output = ctypes.create_string_buffer(length)
        assert zstd.ZSTD_decompress(output, length, data, stored) == length
        data = output.raw
    kind, count = struct.unpack_from("<IQ", data)
    pos = 12
    if depth == 2:
        assert kind == 1
        for _ in range(count):
            visit_page(part, data[pos:pos + 72], 1, sst)
            pos += 72
    else:
        assert depth == 1 and kind == 0
        for _ in range(count):
            table, tsid, _, _, minimum, maximum, _, rows, columns = block.unpack_from(data, pos)
            series[table, tsid].append((minimum, maximum, sst, rows))
            lower, upper = sst_bounds.get(sst, (minimum, maximum))
            sst_bounds[sst] = min(lower, minimum), max(upper, maximum)
            pos += block.size + columns * column_size
    assert pos == len(data)


sst_ids = {}
for path in sorted(Path("mixed-index-coverage/db-data").rglob("*.samples")):
    with path.open("rb") as part:
        part.seek(-24, 2)
        magic, length, _ = struct.unpack("<8sQQ", part.read())
        if magic != b"NARTGRP1":
            assert magic == b"NXSAMP06", path
            continue
        sst = sst_ids.setdefault(path.parent, len(sst_ids))
        assert length % group_size == 0
        part.seek(-24 - length, 2)
        index = part.read(length)
        for pos in range(0, length, group_size):
            depth, = struct.unpack_from("<I", index, pos + 72)
            visit_page(part, index[pos:pos + 72], depth, sst)

totals = defaultdict(Counter)
for (table, _), intervals in series.items():
    row = totals[table]
    row["series"] += 1
    row["blocks"] += len(intervals)
    row["rows"] += sum(count for _, _, _, count in intervals)
    if len(set(sst for _, _, sst, _ in intervals)) <= 1:
        continue
    row["multi-SST series"] += 1
    row["overlapping series"] += any(
        sst != other_sst and max(lo, other_lo) <= min(hi, other_hi)
        for index, (lo, hi, sst, _) in enumerate(intervals)
        for other_lo, other_hi, other_sst, _ in intervals[:index]
    )

total = sum(totals.values(), Counter())
print(
    f"{len(totals)} tables, {total['series']:,} coarse series IDs, "
    f"{total['blocks']:,} blocks, {total['rows']:,} sample rows, "
    f"{total['overlapping series']:,} coarse series IDs with cross-SST overlap."
)
print()
print(f"Dense descriptor intervals across {len(sst_ids)} SSTs. Groups use table ID and TSID, so hash collisions can overcount overlaps. This excludes sparse IPC and memtables.")
print()
fields = ("series", "blocks", "rows", "multi-SST series", "overlapping series")
print("| Table | " + " | ".join(fields) + " |")
print("|---:" + "|---:" * len(fields) + "|")
for table, row in sorted(totals.items()):
    print(f"| {table} | " + " | ".join(f"{row[field]:,}" for field in fields) + " |")

print()
print("| SST | Minimum timestamp (ms) | Maximum timestamp (ms) | Gap after preceding SST (ms) |")
print("|---|---:|---:|---:|")
previous_end = None
for path, sst in sorted(sst_ids.items(), key=lambda item: sst_bounds[item[1]][0]):
    lo, hi = sst_bounds[sst]
    gap = lo - previous_end if previous_end is not None else "—"
    print(f"| {path.name} | {lo} | {hi} | {gap} |")
    previous_end = hi if previous_end is None else max(previous_end, hi)
print()
print(
    "Neighboring SSTs share a minimum/maximum boundary timestamp. Inclusive SST bounds "
    "therefore do not prove strict disjointness. A fast path should require a strict "
    "key-level time check or fall back at equal timestamps. Format readers must still "
    "preserve snapshot visibility and delete/dedup ordering."
)
