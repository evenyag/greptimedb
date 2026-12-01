# Q09 on the verified dense-window nightly

The 20 measured warm requests averaged 65.49 ms wall time and 137.75 CPU ms. The exclusive flamegraph places 21.4% of samples under scheduling and blocking I/O, 20.9% under other Narthex sample-reader functions, 16.1% under the native frame pipeline, and 3.8% under query planning. Scheduler attribution can include inlined work.

The captured execution plan shows two region scans emitting 256 and 512 series before the binary operation returns eight. Its result has 4,888 samples on the benchmark grid.
