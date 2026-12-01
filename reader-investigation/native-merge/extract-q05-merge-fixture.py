"""Extract exact keys and typed columns for table 1036 from the six dense Q05 SSTs."""
import ctypes
import json
import struct
import sys
from pathlib import Path

zstd = ctypes.CDLL("libzstd.so.1")
zstd.ZSTD_decompress.argtypes = (ctypes.c_void_p, ctypes.c_size_t, ctypes.c_char_p, ctypes.c_size_t)
zstd.ZSTD_decompress.restype = ctypes.c_size_t
block = struct.Struct("<IQQIqqQII")
column = struct.Struct("<IIQIIQHHII")
page_ref = struct.Struct("<QIIQHHI")
value_cache = {}

def varints(raw):
    value = shift = 0
    for byte in raw:
        value |= (byte & 127) << shift
        if byte < 128:
            yield value
            value = shift = 0
        else:
            shift += 7
    assert shift == 0

def referenced(part, offset, stored, decoded, compression):
    part.seek(offset)
    raw = part.read(stored)
    if compression == 0:
        assert stored == decoded
        return raw
    assert compression == 1
    output = ctypes.create_string_buffer(decoded)
    assert zstd.ZSTD_decompress(output, decoded, raw, stored) == decoded
    return output.raw

def inspect(part, ref, level, records):
    offset, stored, decoded, _, encoding, compression, _ = page_ref.unpack_from(ref, 40)
    assert encoding == 1
    body = referenced(part, offset, stored, decoded, compression)
    kind, count = struct.unpack_from("<IQ", body)
    if level == 2:
        assert kind == 1
        for i in range(count):
            pos = 12 + i * 72
            first, _, last = struct.unpack_from("<IQI", body, pos)
            if first <= 1036 <= last:
                inspect(part, body[pos:pos + 72], 1, records)
        return
    assert kind == 0
    pos = 12
    for _ in range(count):
        table, tsid, key_offset, key_size, minimum, maximum, _, rows, cols = block.unpack_from(body, pos)
        pos += block.size
        if table == 1036:
            part.seek(key_offset)
            key = part.read(key_size)
            assert len(key) == key_size and len(key) > 16
            fields = {}
            for i in range(cols):
                role, _, at, stored, decoded, _, coding, comp, nulls, _ = column.unpack_from(body, pos + i * column.size)
                assert nulls == 0
                part.seek(at)
                data = part.read(stored)
                fields[role] = (coding, comp, data)
                if role == 4 and data not in value_cache:
                    raw = referenced(part, at, stored, decoded, comp)
                    assert coding == 5 and raw[0] == 0
                    value, = struct.unpack_from("<Q", raw, 1)
                    result = [value]
                    for delta in varints(raw[9:]):
                        value ^= delta
                        result.append(value)
                    value_cache[data] = struct.pack(f"<{len(result)}Q", *result)
            first, step = struct.unpack("<qq", fields[1][2])
            assert fields[1][:2] == (1, 0) and first == minimum and first + (rows-1)*step == maximum
            assert fields[3] == (6, 0, b"\x01") and step > 0
            coding, compression, seq = fields[2]
            assert compression == 0
            current, = struct.unpack_from("<Q", seq)
            sequences = [current]
            if coding == 3:
                sequences *= rows
            elif coding == 4:
                for delta in varints(seq[8:]):
                    current = (current + ((delta >> 1) ^ -(delta & 1))) & ((1 << 64) - 1)
                    sequences.append(current)
            else:
                raise AssertionError(coding)
            values = value_cache[fields[4][2]]
            assert len(sequences) == rows and len(values) == rows * 8
            records.append((key, struct.pack("<IIqq", len(key), rows, first, step)
                            + key + values + struct.pack(f"<{rows}Q", *sequences)))
        pos += cols * column.size
    assert pos == len(body)

files = sorted(Path(sys.argv[1]).glob("*/part-0.samples"))
files = [p for p in files if p.stat().st_size > 200_000_000]
assert len(files) == 6
with Path(sys.argv[2]).open("xb") as destination:
    destination.write(struct.pack("<I", len(files)))
    for path in files:
        assert json.loads(path.with_name("manifest.json").read_text())["version"] == 1
        runs = []
        with path.open("rb") as part:
            part.seek(-24, 2)
            magic, n, _ = struct.unpack("<8sQQ", part.read())
            assert magic == b"NARTGRP1"
            part.seek(-24 - n, 2)
            index = part.read(n)
            for i in range(0, n, 108):
                first, _, last = struct.unpack_from("<IQI", index, i)
                level, = struct.unpack_from("<I", index, i + 72)
                if first <= 1036 <= last:
                    inspect(part, index[i:i + 72], level, runs)
        assert len(runs) == 5120
        destination.write(struct.pack("<I", len(runs)))
        for _, run in sorted(runs):
            destination.write(run)
