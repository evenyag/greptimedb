"""Inventory persisted VM v1.157.0 sample codecs from immutable part indexes."""
import collections
import ctypes
import pathlib
import struct
import sys

zstd = ctypes.CDLL('libzstd.so.1')
zstd.ZSTD_decompress.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_char_p, ctypes.c_size_t]
zstd.ZSTD_decompress.restype = ctypes.c_size_t
zstd.ZSTD_isError.argtypes = [ctypes.c_size_t]
zstd.ZSTD_isError.restype = ctypes.c_uint

def decompress(data, limit):
    out = ctypes.create_string_buffer(limit)
    size = zstd.ZSTD_decompress(out, limit, data, len(data))
    assert not zstd.ZSTD_isError(size)
    return out.raw[:size]

meta = struct.Struct('>24xI16xQI')
header = struct.Struct('>24x5Q3IH3B')
totals = collections.defaultdict(lambda: [0, 0, 0])
parts = [path for tier in ('small', 'big') for path in pathlib.Path(sys.argv[1]).glob(f'data/{tier}/*/*/metaindex.bin')]
assert parts
for path in sorted(parts):
    scope = path.parts[-4]
    with path.with_name('index.bin').open('rb') as index:
        decoded = decompress(path.read_bytes(), 16 << 20)
        assert len(decoded) % meta.size == 0, (path, len(decoded), decoded[:100].hex())
        for count, offset, size in meta.iter_unpack(decoded):
            index.seek(offset)
            rows = decompress(index.read(size), count * header.size)
            assert len(rows) == count * header.size
            for _, _, _, _, _, tbytes, vbytes, n, _, tcodec, vcodec, _ in header.iter_unpack(rows):
                assert tcodec in range(1, 7) and vcodec in range(1, 7) and n > 0
                for column, codec, stored in [('timestamp', tcodec, tbytes), ('value', vcodec, vbytes)]:
                    for group in [scope, 'all']:
                        entry = totals[group, column, codec]
                        entry[0] += 1
                        entry[1] += n
                        entry[2] += stored
print(f'{len(parts)} persisted parts')
print('part column codec blocks rows stored_bytes')
for key, counts in sorted(totals.items()):
    print(*key, *counts)
