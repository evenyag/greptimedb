"""Inventory persisted VM v1.157.0 sample codecs from immutable part indexes."""
import collections
import ctypes
import datetime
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
header = struct.Struct('>Q8xQ5Q3IH3B')
xxhash = ctypes.CDLL('libxxhash.so.0')
xxhash.XXH64.argtypes = [ctypes.c_char_p, ctypes.c_size_t, ctypes.c_uint64]
xxhash.XXH64.restype = ctypes.c_uint64
metrics = [b'container_network_receive_bytes_total', b'rest_client_requests_total']
scope_by_metric = {xxhash.XXH64(name, len(name), 0): name.decode() for name in metrics}
search_start = int(datetime.datetime.fromisoformat('2025-03-21T09:40:00+00:00').timestamp() * 1000)
search_end = int(datetime.datetime.fromisoformat('2025-03-21T14:55:00+00:00').timestamp() * 1000)
series = collections.defaultdict(set)

def unzigzag(value):
    return (value >> 1) ^ -(value & 1)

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
            for group_id, series_id, first, last, _, _, _, tbytes, vbytes, n, _, tcodec, vcodec, _ in header.iter_unpack(rows):
                assert tcodec in range(1, 7) and vcodec in range(1, 7) and n > 0
                scopes = [scope, 'all']
                if group_id in scope_by_metric and unzigzag(first) <= search_end and unzigzag(last) >= search_start:
                    metric_scope = scope_by_metric[group_id]
                    scopes.append(metric_scope)
                    series[metric_scope].add(series_id)
                for column, codec, stored in [('timestamp', tcodec, tbytes), ('value', vcodec, vbytes)]:
                    for group in scopes:
                        entry = totals[group, column, codec]
                        entry[0] += 1
                        entry[1] += n
                        entry[2] += stored
print(f'{len(parts)} persisted parts')
for group, ids in series.items():
    print(group, len(ids), 'candidate series by metric name and time')
print('part column codec blocks rows stored_bytes')
for key, counts in sorted(totals.items()):
    print(*key, *counts)
