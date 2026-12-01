# Framing after the typed scan handoff

Exclusive samples from the nightly run with scan subtimers disabled.
The typed-scalar arm and the varint arm use the same server binary and files.

## varint

| Query | Input frame cursor | Raw frame decoder | Region output frame cursor | Other frame cursor |
|---|---:|---:|---:|---:|
| Q03 | 3.75% | 1.88% | 1.88% | 2.70% |
| Q11 | 4.68% | 3.81% | 1.55% | 0.00% |

## typed-scalar

| Query | Input frame cursor | Raw frame decoder | Region output frame cursor | Other frame cursor |
|---|---:|---:|---:|---:|
| Q03 | 0.00% | 0.00% | 2.46% | 1.53% |
| Q11 | 0.00% | 2.37% | 1.54% | 0.00% |

The input encoder disappeared from both profiles. Q03 also lost the sampled
raw decoder, consistent with its region exporting evaluated data. Q11
continues to export raw frames at the region boundary. Its remaining raw
decoder accounted for about 12.4 CPU ms in the full candidate. The region
output cursor accounted for another 8.1 CPU ms. The broader 87.4 CPU ms
framing and repartition category includes routing, series assembly and memory
management. The remaining local region exchange is a separate target from
storage-to-operator framing.
