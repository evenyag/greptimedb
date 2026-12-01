# CPU profiles with matched timer settings

The original CPU report combines flamegraphs captured with detailed scan
subtimers and CPU requests measured without them. This repeat captures
uninstrumented flamegraphs and measures per-request CPU with and without
subtimers. See [the paired stage table](summary.md).

Detailed scan timers added 8.94–16.21 total CPU ms on Q03 and
27.72–30.71 CPU ms on Q11 in these runs. Some of that work appears in
BTreeMap and timer symbols underneath the sample reader. The no-subtimer
rows are the better estimate for ordinary warm benchmark requests.

The main conclusions held under matched settings. Q03 sample and index CPU
was 125.70 / 182.54 / 124.87 ms in the control, original-file candidate and
rewritten-file candidate respectively. Q11 range-evaluation CPU was
169.09 / 136.57 / 149.13 ms. Both tables use approximate CPU attribution
from separate batches. No latency measurements were changed.
