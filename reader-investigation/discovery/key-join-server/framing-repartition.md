# Separate series framing from scheduler attribution

| Query | Framing and repartition | Remaining scheduler and blocking I/O |
|---|---:|---:|
| Q03 | 23.91% | 1.55% |
| Q11 | 18.72% | 0.47% |

Using the separately measured CPU totals, the refined framing/repartition bucket is about 69 CPU ms on Q03 and 110 CPU ms on Q11. The scheduler bucket is now approximately 4.5 and 2.8 CPU ms. These are inferred from sampled stacks, including allocations beneath series framing and repartition; they do not isolate encode and decode self time. The results supersede interpreting all of the older scheduler-labeled share as runtime overhead.

### Raw framing at the region boundary

The sampled region output path is `SeriesRepartitionExec::execute` → packed
handoff, with a raw encode/decode pair on its input. The cursor is above the
table stream's metric wrapper and beneath the consuming decoder. The planner
snapshot from the preceding direct-raw candidate shows
`SeriesRepartitionExec → RawSeriesSourceExec → CooperativeExec → SeriesScanExec`
on the region side, with a coordinator-side `MergeScanExec` consuming the
region output. The current router forces frame input when its caller requests
frame output. The router already has a separate typed-input path and can still
use its existing output packer at the region boundary.

The table counts cursor and raw decoder subtrees only, with each sample counted
once. It excludes upstream scan work and routing outside those subtrees.
| Query | Input frame cursor | Raw frame decoder | Region output frame cursor | Other frame cursor |
|---|---:|---:|---:|---:|
| Q03 | 4.37% | 1.33% | 1.74% | 2.07% |
| Q11 | 4.05% | 3.87% | 1.54% | 0.00% |

The input cursor plus raw decoder represent about 5.7% of sampled CPU in Q03
and 7.9% in Q11. These shares indicate the size of the observed work. A
same-fixture replay is needed to quantify the savings and check whether the
typed reader shifts validation, scheduling, or memory costs.
