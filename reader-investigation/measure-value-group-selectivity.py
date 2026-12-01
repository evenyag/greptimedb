"""Codec-only size and decode measurements on the retained Q05 value frames."""
import ctypes
import statistics
import struct
import sys
import time
from pathlib import Path

z = ctypes.CDLL("libzstd.so.1")
for name, args in {
    "decompress": [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_char_p, ctypes.c_size_t],
    "compress": [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_char_p, ctypes.c_size_t, ctypes.c_int],
}.items():
    call = getattr(z, f"ZSTD_{name}")
    call.argtypes = args
    call.restype = ctypes.c_size_t

def decode(stored, size, output):
    assert z.ZSTD_decompress(output, size, stored, len(stored)) == size

def encode(raw):
    capacity = len(raw) * 2 + 128
    output = ctypes.create_string_buffer(capacity)
    got = z.ZSTD_compress(output, capacity, raw, len(raw), 3)
    assert got <= capacity
    return output.raw[:got]

frames = []
data = Path(sys.argv[1]).read_bytes()
i = 0
while i < len(data):
    stored, decoded = struct.unpack_from("<II", data, i)
    i += 8
    frame = data[i:i+stored]
    output = ctypes.create_string_buffer(decoded)
    decode(frame, decoded, output)
    frames.append((frame, output.raw))
    i += stored
assert i == len(data)

for group in [1, 2, 4, 8, 16]:
    encoded = []
    frames_per_sst = 5120
    for part_start in range(0, len(frames), frames_per_sst):
        part = frames[part_start:part_start+frames_per_sst]
        for i in range(0, len(part), group):
            chunk = part[i:i+group]
            raw = b"".join(r for _, r in chunk)
            code = chunk[0][0] if group == 1 else encode(raw)
            encoded.append((code, raw))
    output = ctypes.create_string_buffer(max(len(r) for _, r in encoded))
    for code, raw in encoded:
        decode(code, len(raw), output)
        assert output[:len(raw)] == raw
    for count in [1, 8, 64, 512, len(frames)]:
        if count > len(frames):
            continue
        rng = __import__('random').Random(309)
        requested = sorted(rng.sample(range(len(frames)), count))
        selected = [encoded[i] for i in sorted({i // group for i in requested})]
        raw_requested = sum(len(frames[i][1]) for i in requested)
        samples = []
        for _ in range(7):
            start = time.perf_counter()
            for _ in range(max(1, 500 // len(selected))):
                for code, raw in selected:
                    decode(code, len(raw), output)
            samples.append((time.perf_counter() - start) * 1000 / max(1, 500 // len(selected)))
        print(group, count, len(selected), sum(len(c) for c, _ in selected),
              round(sum(len(r) for _, r in selected) / raw_requested, 2),
              round(statistics.median(samples), 4), flush=True)
