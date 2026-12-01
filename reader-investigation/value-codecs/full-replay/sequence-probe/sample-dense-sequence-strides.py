"""Measure exact delta structure in a systematic sample of retained dense sequence blocks."""
from collections import Counter
import ctypes
import json
from pathlib import Path
import struct
import sys

scope = {}
source = Path(__file__).with_name('measure-dense-sst-space.py')
exec(compile(source.read_text().split('\nfor path in sys.argv[1:]:', 1)[0], str(source), 'exec'), scope)
PAGE, BLOCK, COLUMN, ZSTD = (scope[name] for name in ('PAGE', 'BLOCK', 'COLUMN', 'ZSTD'))
STRIDE = 613
fixture = open(sys.argv[2], 'wb') if len(sys.argv) > 2 else None


def load(file, offset, stored, decoded, compression):
    file.seek(offset)
    raw = file.read(stored)
    assert len(raw) == stored
    if compression:
        assert compression == 1
        output = ctypes.create_string_buffer(decoded)
        assert ZSTD.ZSTD_decompress(output, decoded, raw, stored) == decoded
        raw = output.raw
    return raw


def sample_page(file, ref, depth, counts):
    offset, stored, decoded, _, encoding, compression, _ = PAGE.unpack_from(ref, 40)
    assert encoding == 1
    raw = load(file, offset, stored, decoded, compression)
    kind, count = struct.unpack_from('<IQ', raw)
    if depth == 2:
        assert kind == 1
        for index in range(count):
            sample_page(file, raw[12 + index*72:12 + (index+1)*72], 1, counts)
        return
    assert kind == 0
    cursor = 12
    for _ in range(count):
        *_, rows, columns = BLOCK.unpack_from(raw, cursor)
        cursor += BLOCK.size
        counts['all_blocks'] += 1
        if counts['all_blocks'] % STRIDE == 1:
            role, _, offset, stored, decoded, _, enc, comp, _, _ = COLUMN.unpack_from(
                raw, cursor+ COLUMN.size,
            )
            assert role == 2 and enc in (3, 4)
            payload = load(file, offset, stored, decoded, comp)
            if fixture is not None:
                fixture.write(struct.pack('<III', rows, enc, len(payload)))
                fixture.write(payload)
            deltas = []
            varint = shift = 0
            for byte in payload[8:]:
                varint |= (byte & 127) << shift
                if byte & 128:
                    shift += 7
                else:
                    deltas.append(varint)
                    varint = shift = 0
            assert len(deltas) == (rows - 1 if enc == 4 else 0)
            distinct = len(set(deltas))
            counts['sampled_blocks'] += 1
            counts['sampled_rows'] += rows
            counts['sequence_bytes'] += stored
            counts['arithmetic_bytes'] += min(stored, 16) if distinct <= 1 else stored
            if deltas:
                signed = [(delta >> 1) ^ -(delta & 1) for delta in deltas]
                width = (max(signed) - min(signed)).bit_length()
                packed = 17 + (len(signed) * width + 7) // 8
                counts['frame_bytes'] += min(stored, packed)
                counts['frame_wins'] += packed < stored
                counts[f'frame_width_{width}'] += 1
            else:
                counts['frame_bytes'] += stored
            counts[f'distinct_deltas_{min(distinct, 9)}'] += 1
        cursor += columns*COLUMN.size


root = Path(sys.argv[1])
total = Counter()
for path in sorted(root.glob('*/*samples')):
    counts = Counter()
    with path.open('rb') as file:
        if file.read(12) != b'GTSAMPLE\x01\x00\x00\x00':
            continue
        file.seek(-24, 2)
        magic, length, _ = struct.unpack('<8sQQ', file.read(24))
        assert magic == b'NARTGRP1' and length % 108 == 0
        file.seek(-24-length, 2)
        directory = file.read(length)
        for pos in range(0, length, 108):
            ref = directory[pos:pos+108]
            depth, = struct.unpack_from('<I', ref, 72)
            sample_page(file, ref, depth, counts)
    total += counts
    print(json.dumps({'file': path.parent.name, **counts}, sort_keys=True))
assert total['all_blocks'] == 2439660
print(json.dumps({'file': 'all', **total}, sort_keys=True))
