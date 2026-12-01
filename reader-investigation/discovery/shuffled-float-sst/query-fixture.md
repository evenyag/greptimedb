# Dense SST fixture for the query replay

The fixture preserves the original regions and rewrites the six dense L1 SSTs
into an isolated database copy. The unchanged original remains the control
fixture for the PromQL counter change. The candidate runs on both fixtures.

| SSTs rewritten | Rows in rewritten SSTs | File bytes before | File bytes after | Byte change | Shuffled blocks | Rewrite elapsed total |
|---:|---:|---:|---:|---:|---:|---:|
| 6 | 252,600,000 | 1,981,828,958 | 1,867,474,590 | −5.77% | 937,164 | 45.99 s |

The bytes are the per-SST format bundle sizes reported by the rewriter. The
elapsed time sums the individual rewriter calls. Staging checked row counts,
time ranges, IDs, levels and sequences and checked both manifest inventories.
The full query replay separately checks response coverage.
