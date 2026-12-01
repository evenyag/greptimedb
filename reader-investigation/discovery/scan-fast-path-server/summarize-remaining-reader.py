"""Split the remaining sample-reader profile bucket by exclusive symbol."""
from collections import Counter
from pathlib import Path
from runpy import run_path

root = Path(__file__).resolve().parent
profile = run_path(str(root / "summarize-key-join-framing.py"))["profile"]

print("| Query | Reader stream | Block read | Payload checksum | Key decode | Other reader |")
print("|---|---:|---:|---:|---:|---:|")
for query in ("03", "11"):
    counts = profile(root / "raw" / "typed-scalar" / f"q{query}.svg.gz")
    total = sum(counts.values())
    reader = Counter()
    for (category, symbol), weight in counts.items():
        if category != "Other Narthex scan":
            continue
        if "::read_for_merge::" in symbol:
            reader["stream"] += weight
        elif "::read_block::" in symbol:
            reader["block"] += weight
        elif "::codec::checksum" in symbol:
            reader["checksum"] += weight
        elif "::decode_block_key" in symbol:
            reader["key"] += weight
        else:
            reader["other"] += weight
    shares = [reader[group] / total for group in ("stream", "block", "checksum", "key", "other")]
    print(f"| Q{query} | " + " | ".join(f"{share:.2%}" for share in shares) + " |")
