"""Read Go pprof samples and attribute each CPU weight to the deepest matching frame."""
from collections import Counter, defaultdict
import gzip
from pathlib import Path
import re
import sys

def varint(data, start):
    value = shift = 0
    while True:
        byte = data[start]
        start += 1
        value |= (byte & 0x7f) << shift
        if byte < 0x80:
            return value, start
        shift += 7

def fields(data):
    pos = 0
    result = defaultdict(list)
    while pos < len(data):
        tag, pos = varint(data, pos)
        field, wire = tag >> 3, tag & 7
        if wire == 0:
            value, pos = varint(data, pos)
        elif wire == 2:
            size, pos = varint(data, pos)
            value = data[pos:pos+size]
            assert len(value) == size
            pos += size
        elif wire in (1,5):
            size = 8 if wire == 1 else 4
            value = data[pos:pos+size]
            pos += size
        else:
            raise ValueError(f"wire type {wire}")
        result[field].append(value)
    return result

def packed(items):
    output = []
    for data in items:
        if isinstance(data,int):
            output.append(data)
            continue
        pos = 0
        while pos < len(data):
            value,pos = varint(data,pos)
            output.append(value)
    return output

def sample_counts(path):
    profile = fields(gzip.decompress(path.read_bytes()))
    names = [s.decode() for s in profile[6]]
    sample_types = [names[fields(record)[1][0]] for record in profile[1]]
    selected = sample_types.index("cpu")

    functions = {}
    for record in map(fields,profile[5]):
        functions[record[1][0]] = names[record[2][0]]
    locations = {}
    for record in map(fields,profile[4]):
        locations[record[1][0]] = [functions.get(line[1][0],"") for line in map(fields,record[4]) if line[1]]

    patterns = [
        ( "Storage index search", r"/storage\..*(searchTSIDs|searchTag|searchMetric|searchBy|updateMetric)|/mergeset\."),
        ( "Sample decoding", r"/encoding\..*(Unmarshal|Decompress)|/decimal\..*(Calibrate|ToFloat)|/storage\..*(unmarshal|Unmarshal|Decode)"),
        ( "Rollup and aggregation", r"/promql\..*(rollup|Rollup|aggr|Aggr)"),
        ( "Other storage", r"/storage\.|/netstorage\."),
        ( "Other PromQL", r"/promql\."),
        ( "Runtime allocation and scheduling", r"^runtime\.(mallocgc|memclr|growslice|schedule|findRunnable|gc|scanobject)"),
    ]
    compiled = [(name,re.compile(pattern)) for name,pattern in patterns]
    shares, leaf = Counter(),Counter()
    for sample in map(fields,profile[2]):
        frames = [f for loc in packed(sample[1]) for f in locations[loc] if f]
        values = packed(sample[2])
        assert len(values) == len(sample_types)
        cpu = values[selected]
        leaf[frames[0] if frames else "(unknown)"] += cpu
        group = next((tag for frame in frames for tag,pattern in compiled if pattern.search(frame)),"Other")
        shares[group] += cpu
    return shares, leaf

if __name__ == "__main__":
    for path in map(Path,sys.argv[1:]):
        print(f"## {path.name}\n")
        shares, leaf = sample_counts(path)
        total = sum(shares.values())
        assert total == sum(leaf.values()) and total > 0
        print(f"Total attributed CPU time is {total / 1e9:.2f} s.\n")
        print("| Stack category | CPU share |\n|---|---:|")
        for name,weight in shares.most_common():
            print(f"| {name} | {weight/total:.1%} |")
        print("\n| Top leaf function | CPU share |\n|---|---:|")
        for name,weight in leaf.most_common(10):
            print(f"| `{name}` | {weight/total:.1%} |")
        print()
