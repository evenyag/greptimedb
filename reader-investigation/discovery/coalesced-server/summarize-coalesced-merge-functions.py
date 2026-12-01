from bisect import bisect_right
from collections import Counter, defaultdict
from pathlib import Path
import re
import sys
from xml.etree import ElementTree as ET

namespace = "{http://github.com/jonhoo/inferno}"
merge = re.compile(r"^(?:<)?(?:mito2::read::flat_(merge|dedup)::)|raw_output::merge_raw_float::\{closure|WinnerTree<mito2::read::flat_merge")
upstream = re.compile(r"ColumnarPreparedSource>::read_output|series_index::samples::")
focus = re.compile(r"mito2::read::flat_(merge|dedup)::|arrow_|bytes::|alloc::|memcpy|memcmp")

for name in sys.argv[1:]:
    path = Path(name)
    group = next(e for e in ET.parse(path).iter() if e.attrib.get("id") == "frames")
    depths = defaultdict(list)
    for frame in group:
        title, rect, *_ = frame
        x, width = (int(rect.attrib[namespace + key]) for key in ("x", "w"))
        depths[int(rect.attrib["y"])].append((x, x + width, title.text.rsplit(" (", 1)[0]))
    counts = Counter()
    weights = {}
    previous = []
    for height, nodes in sorted(depths.items(), reverse=True):
        starts = [frame[0] for frame in previous]
        active = []
        for x, end, symbol in sorted(nodes):
            at = bisect_right(starts, x) - 1
            parent = previous[at] if at >= 0 and previous[at][1] >= end else None
            inside = not upstream.search(symbol) and (bool(merge.search(symbol)) or (parent and parent[3]))
            nearest = symbol if inside and focus.search(symbol) else (parent[4] if parent else "")
            weights[height, x] = [end - x, nearest if inside else ""]
            if parent:
                weights[parent[2]][0] -= end - x
            active.append((x, end, (height, x), inside, nearest))
        previous = active
    total = int(group.attrib["total_samples"])
    assert sum(w for w, _ in weights.values()) == total and all(w >= 0 for w, _ in weights.values())
    for weight, symbol in weights.values():
        counts[symbol] += weight
    print(f"\n{path.stem} (all samples {total})")
    for symbol, count in [(s, c) for s, c in counts.most_common() if s][:18]:
        print(f"{count / total:6.1%} {symbol}")
