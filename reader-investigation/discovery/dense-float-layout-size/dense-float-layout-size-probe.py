"""Compare compressed body sizes on captured null-free XOR float frames."""
import ctypes as c
from pathlib import Path
import struct
import sys

zstd = c.CDLL("libzstd.so.1")
zstd.ZSTD_decompress.argtypes = [c.c_void_p, c.c_size_t, c.c_void_p, c.c_size_t]
zstd.ZSTD_decompress.restype = c.c_size_t
zstd.ZSTD_compress.argtypes = [c.c_void_p, c.c_size_t, c.c_void_p, c.c_size_t, c.c_int]
zstd.ZSTD_compress.restype = c.c_size_t
zstd.ZSTD_compressBound.argtypes = [c.c_size_t]
zstd.ZSTD_compressBound.restype = c.c_size_t
zstd.ZSTD_isError.argtypes = [c.c_size_t]
zstd.ZSTD_isError.restype = c.c_uint

def compressed_size(body):
    buf = c.create_string_buffer(zstd.ZSTD_compressBound(len(body)))
    n = zstd.ZSTD_compress(buf, len(buf), body, len(body), 3)
    assert not zstd.ZSTD_isError(n)
    return n

def decode(body):
    assert body[0] == 0
    value, = struct.unpack_from("<Q", body, 1)
    out = bytearray(struct.pack("<Q", value))
    shift = delta = 0
    for byte in body[9:]:
        delta |= (byte & 127) << shift
        if byte < 128:
            value ^= delta
            out.extend(struct.pack("<Q", value))
            shift = delta = 0
        else:
            shift += 7
    assert not shift
    return bytes(out)

print("| Fixture | Frames | Rows | XOR + Zstd | Raw | Raw + Zstd | Byte shuffle + Zstd |")
print("|---|---:|---:|---:|---:|---:|---:|")
for path in map(Path, sys.argv[1:]):
    data = path.read_bytes()
    frames = rows = offset = 0
    totals = [0, 0, 0, 0]
    while offset < len(data):
        size, decoded = struct.unpack_from("<II", data, offset)
        offset += 8
        frame = data[offset:offset + size]
        assert len(frame) == size
        offset += size
        body = c.create_string_buffer(decoded)
        assert zstd.ZSTD_decompress(body, decoded, frame, size) == decoded
        raw = decode(body.raw)
        shuffled = b"".join(raw[byte::8] for byte in range(8))
        for i, n in enumerate((compressed_size(body.raw), len(raw),
                               compressed_size(raw), compressed_size(shuffled))):
            totals[i] += n
        frames += 1
        rows += len(raw) // 8
    print(f"| {path.stem} | {frames:,} | {rows:,} | " + " | ".join(f"{n:,}" for n in totals) + " |")
