# Query stages before and after strict-window compaction

Timings are cumulative milliseconds across workers. The measurements use
one fresh-process first request or one warm request after three warmups.
The filesystem cache stayed in place. The merge pull timer includes input
work, so its value must not be added to the other timers.

| Query | Request | Blocks original / compacted | Sample readers original / compacted | Metadata ms original / compacted | Payload fetch ms original / compacted | Decode ms original / compacted |
|---|---|---:|---:|---:|---:|---:|
| Q10 | First | 23,040 / 3,840 | 8 / 1 | 75.05 / 24.33 | 52.67 / 41.21 | 23.55 / 102.69 |
| Q10 | Warm | 23,040 / 3,840 | 8 / 1 | 5.02 / 0.11 | 17.95 / 1.42 | 24.18 / 96.83 |
| Q11 | First | 30,720 / 5,120 | 8 / 1 | 172.61 / 30.26 | 146.27 / 84.13 | 32.81 / 125.12 |
| Q11 | Warm | 30,720 / 5,120 | 8 / 1 | 1.96 / 0.20 | 12.60 / 3.39 | 43.13 / 141.23 |

On the original fixture all the Q10 and Q11 dense blocks used scalar Put
merge. On the compacted fixture none did. The physical output keeps the
input row sequences. The code explicitly avoids changing precedence over
versions outside the compaction input. In the four-table descriptor audit,
compacted sequences use compressed delta encoding and Q10/Q11 values
change from uncompressed linear encoding to compressed encoding 5.
The output therefore changes both the number of blocks and decode work.

## Warm decode subtimers

| Query | Fixture | Total decode | Timestamp numbers | Sequence numbers | Operation values | Float numbers |
|---|---|---:|---:|---:|---:|---:|
| Q10 | Original | 30.18 | 5.11 | — | — | 5.86 |
| Q10 | Compacted | 105.69 | 2.59 | 13.93 | 0.41 | 26.85 |
| Q11 | Original | 43.59 | 6.52 | — | — | 11.11 |
| Q11 | Compacted | 149.69 | 4.07 | 20.91 | 0.59 | 47.30 |

The instrumented runs used one warm observation after three warmups.
The number timers cover the inner decoders. Compressed payload preparation,
checksumming, and remaining decode work are outside those inner timers.
