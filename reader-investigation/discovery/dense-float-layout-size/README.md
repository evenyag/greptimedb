# Dense float layout size on captured XOR frames

Body sizes in bytes. Both compressed alternatives and the XOR control are re-encoded with the same system Zstd library at level 3. The totals cover only captured null-free XOR bodies. They exclude descriptors, other codecs, and complete SST size. The probe compares sizes only.

| Fixture | Frames | Rows | XOR + Zstd | Raw | Raw + Zstd | Byte shuffle + Zstd |
|---|---:|---:|---:|---:|---:|---:|
| q05-all-dense-value-frames | 30,720 | 3,184,640 | 5,063,680 | 25,477,120 | 5,611,520 | 4,280,320 |
| table-1037-value-frames | 2,245 | 379,405 | 2,979,936 | 3,035,240 | 2,970,870 | 2,709,888 |
| table-1040-value-frames | 5,120 | 865,280 | 1,013,760 | 6,922,240 | 1,280,000 | 906,240 |

## Decode and allocation time

Each pass includes Zstd decompression at the same compression level and reconstruction into an allocated float-bit vector. The optimized probe verified equality for every row before timing. Four measurements per layout alternate order. The timer covers value bodies only.

| Fixture | XOR + Zstd (ms) | Byte shuffle + Zstd (ms) | Speedup |
|---|---:|---:|---:|
| q05-all-dense-value-frames | 88.94 | 23.33 | 3.81× |
| table-1037-value-frames | 9.79 | 1.67 | 5.85× |
| table-1040-value-frames | 12.72 | 5.88 | 2.16× |

## Encoding time

Optimized captures use the production encoding loops, reused output buffers and one reused Zstd context at level 3. This probe compresses every body and excludes write I/O and framing.

| Fixture | XOR only ms | Shuffle only ms | XOR + Zstd ms | Shuffle + Zstd ms |
|---|---:|---:|---:|---:|
| q05-all-dense-value-frames | 33.55 | 18.12 | 221.03 | 100.37 |
| table-1037-value-frames | 4.29 | 2.04 | 23.56 | 20.84 |
| table-1040-value-frames | 8.74 | 4.87 | 48.63 | 18.22 |
