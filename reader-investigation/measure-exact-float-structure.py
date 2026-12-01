"""Inspect the lossless structure of retained Narthex XOR frames."""
import collections
import ctypes as c
import math
import struct
import sys
from pathlib import Path

zstd = c.CDLL('libzstd.so.1')
zstd.ZSTD_decompress.argtypes = [c.c_void_p, c.c_size_t, c.c_char_p, c.c_size_t]
zstd.ZSTD_decompress.restype = c.c_size_t

def values(buf):
    assert buf[0] == 0, 'this probe expects null-free sample blocks'
    bits, = struct.unpack_from('<Q', buf, 1)
    out = [struct.unpack('<d', struct.pack('<Q', bits))[0]]
    i = 9
    while i < len(buf):
        value = shift = 0
        while True:
            byte = buf[i]
            i += 1
            value |= (byte & 127) << shift
            if byte < 128:
                break
            shift += 7
            assert shift <= 63
        bits ^= value
        out.append(struct.unpack('<d', struct.pack('<Q', bits))[0])
    return out

for name in sys.argv[1:]:
    data = Path(name).read_bytes()
    i = 0
    cts = collections.Counter()
    shapes = {}
    while i < len(data):
        stored, decoded = struct.unpack_from('<II', data, i)
        i += 8
        code = data[i:i+stored]
        i += stored
        if code not in shapes:
            output = c.create_string_buffer(decoded)
            assert zstd.ZSTD_decompress(output, decoded, code, stored) == decoded
            if output[0] != b'\x00':
                shape = ('nullable', None, None)
            else:
                v = values(output.raw)
                if not all(math.isfinite(x) for x in v):
                    shape = ('non-finite', None, None)
                else:
                    deltas = [b - a for a, b in zip(v, v[1:])]
                    integer = all(x.is_integer() and abs(x) < 2**53 and math.copysign(1,x) > 0 for x in v)
                    scales = [s for s in range(0, 10) if all(abs(x) * 10**s < 2**53
                              and round(x * 10**s) / 10**s == x for x in v)]
                    shape = ('integer' if integer else 'finite float',
                             min(scales, default=None), len(set(deltas)))
            shapes[code] = shape
        cts[shapes[code]] += 1
    print(name, len(shapes), 'unique frames', sum(cts.values()), 'frames')
    for shape, n in cts.most_common(15):
        print(n, *shape)
