"""Compare Zstd and LZ4 on byte-identical inner Narthex value payloads."""
import collections
import ctypes as c
import statistics
import struct
import sys
import time
from pathlib import Path

z = c.CDLL("libzstd.so.1")
z.ZSTD_decompress.argtypes = [c.c_void_p, c.c_size_t, c.c_char_p, c.c_size_t]
z.ZSTD_decompress.restype = c.c_size_t
lz = c.CDLL("liblz4.so.1")
lz.LZ4_compress_default.argtypes = [c.c_char_p, c.c_void_p, c.c_int, c.c_int]
lz.LZ4_compress_HC.argtypes = [c.c_char_p, c.c_void_p, c.c_int, c.c_int, c.c_int]
lz.LZ4_decompress_safe.argtypes = [c.c_char_p, c.c_void_p, c.c_int, c.c_int]

z.ZSTD_createCCtx.restype = c.c_void_p
z.ZSTD_freeCCtx.argtypes = [c.c_void_p]
z.ZSTD_compressCCtx.argtypes = [c.c_void_p, c.c_void_p, c.c_size_t, c.c_char_p, c.c_size_t, c.c_int]
z.ZSTD_compressCCtx.restype = c.c_size_t

def zstd_decode(code, size, output):
    return z.ZSTD_decompress(output, size, code, len(code))

def lz4_decode(code, size, output):
    return lz.LZ4_decompress_safe(code, output, len(code), size)

def lz4_encode(raw, high=False):
    output = c.create_string_buffer(len(raw) * 2 + 128)
    if high:
        size = lz.LZ4_compress_HC(raw, output, len(raw), len(output), 3)
    else:
        size = lz.LZ4_compress_default(raw, output, len(raw), len(output))
    assert size > 0
    return output[:size]

for path in sys.argv[1:]:
    frames = []
    data = Path(path).read_bytes()
    i = 0
    while i < len(data):
        stored, size = struct.unpack_from("<II", data, i)
        i += 8
        code = data[i:i+stored]
        i += stored
        out = c.create_string_buffer(size)
        assert zstd_decode(code, size, out) == size
        frames.append((code, out.raw))
    assert i == len(data)
    buffers = {}
    output = c.create_string_buffer(max(len(raw) for _, raw in frames))
    for mode, decoder in [('zstd', zstd_decode), ('lz4', lz4_decode), ('lz4hc', lz4_decode)]:
        payloads = [(code if mode == 'zstd' else lz4_encode(raw, mode == 'lz4hc'), len(raw)) for code,raw in frames]
        for (code,size), (_,raw) in zip(payloads, frames):
            assert decoder(code,size,output) == size and output[:size] == raw
        buffers[mode] = (decoder,payloads)
    samples = collections.defaultdict(list)
    for modes in [('zstd','lz4','lz4hc'), ('lz4hc','lz4','zstd')] * 4:
        for mode in modes:
            decoder,payloads = buffers[mode]
            start = time.perf_counter()
            for code, size in payloads:
                assert decoder(code, size, output) == size
            samples[mode].append((time.perf_counter() - start)*1000)
    for mode, (_,payloads) in buffers.items():
        print(Path(path).name, mode, len(frames), sum(len(code) for code,_ in payloads),
              round(statistics.median(samples[mode]), 2), flush=True)

    enc_times = collections.defaultdict(list)
    context = z.ZSTD_createCCtx()
    enc_buffer = c.create_string_buffer(max(len(raw) for _, raw in frames) * 2 + 128)
    for modes in [('zstd','lz4','lz4hc'), ('lz4hc','lz4','zstd')] * 3:
        for mode in modes:
            start = time.perf_counter()
            for _, raw in frames:
                if mode == "zstd":
                    written = z.ZSTD_compressCCtx(context, enc_buffer, len(enc_buffer), raw, len(raw), 3)
                elif mode == "lz4":
                    written = lz.LZ4_compress_default(raw, enc_buffer, len(raw), len(enc_buffer))
                else:
                    written = lz.LZ4_compress_HC(raw, enc_buffer, len(raw), len(enc_buffer), 3)
                assert 0 < written <= len(enc_buffer)
            enc_times[mode].append((time.perf_counter() - start) * 1000)
    z.ZSTD_freeCCtx(context)
    for mode, times in enc_times.items():
        print(Path(path).name, mode, "encode", round(statistics.median(times), 2), flush=True)
