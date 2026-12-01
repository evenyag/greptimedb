# Dense float codec and PromQL counter cursor

The three-arm replay compares the existing server on the original fixture,
the candidate server on the original fixture, and that same candidate binary
on the isolated copy with six dense SSTs rewritten. All 12 exact outputs
match. See the pinned commits, [latency and stage timings](summary.md),
[CPU attribution](cpu-profile-summary.md), and raw evidence in this directory.

The rewritten files reduced the summed six-SST bundle size by 5.77% and
warm geometric-mean latency by 4.26% compared with the candidate on the
original fixture. The combined candidate was 1.06% faster than control.
First requests use fresh processes with the filesystem cache unflushed.
First-request run-order differences were larger than warm variation.

Q03 spent 128.49 / 188.00 / 124.22 CPU ms in sample scan and decode
across the three arms. The slow original-file candidate ran the legacy XOR
decoder and sampled heavily in its checked byte and varint readers. Q11
spent 161.48 / 133.98 / 138.98 CPU ms in PromQL range evaluation. The
profiles separate this from sample decode, merge and framing.
