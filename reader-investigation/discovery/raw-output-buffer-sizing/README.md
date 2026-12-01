# Raw merge output buffer sizing
The optimized allocation probe uses the release Arrow Float64Builder and the same Vec and Arrow bulk append operations as the raw merge writer. Inputs are synthetic run lengths. Each arm appends the same timestamps and values, and the probe verifies equality before timing.

At 622 rows over five runs, exact capacity reduced median chunk building time from 770 to 368 ns. Over variable runs, it reduced 837 to 342 ns. Over 26 short runs, it reduced 1,216 to 449 ns. Using only the first run length had a small or inconsistent effect. An exact final row count is generally unavailable to a streaming merge, so a bounded predictor needs actual scan measurements before integration.
