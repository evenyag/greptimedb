"""Explore partial-state and grid phase combinations against binary-search bounds."""
from pathlib import Path

root = Path(__file__).resolve().parent
base = (root / "regular-range-extracted-probe.rs").read_text()
base = base[:base.index("fn regular_spans")]
code = r'''
fn next(seed: &mut u64, bound: u64) -> u64 {
    *seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
    (*seed >> 32) % bound
}

fn main() {
    let mut seed = 20261202;
    let mut accepted = 0;
    let mut irregular = 0;
    for trial in 0..20_000 {
        let step = 1 + next(&mut seed, 30_000) as i64;
        let grid_len = 512 + next(&mut seed, 512) as usize;
        let shift = next(&mut seed, 1_000_000) as i64 - 500_000;
        let range = 1 + next(&mut seed, 2_000_000) as i128;
        let source_len = 2 + next(&mut seed, 900) as i64;
        let base = match trial % 3 {
            0 => i64::MIN + 1_000_000,
            1 => i64::MAX - 40_000_000,
            _ => 0,
        };
        let grid: Vec<_> = (0..grid_len as i64).map(|i| base + i * step).collect();
        let mut times: Vec<_> = (0..source_len).map(|i| base + shift + i * step).collect();
        let head = next(&mut seed, (source_len - 1) as u64) as usize;
        let mut cursor = next(&mut seed, (grid_len - 511) as u64) as usize;
        let initial_cursor = cursor;
        let has_gap = trial % 5 == 0 && times.len() > head + 2;
        if has_gap {
            times.remove(head + 1);
            irregular += 1;
        }
        let field = FieldSamples { timestamps: times, head };
        let spec = datatypes::series::time::GridSpec { step_ms: step };
        let Some(mut state) = RegularFloatWindows::try_new(&field, &mut cursor, &grid, spec, range) else {
            continue;
        };
        assert!(!has_gap, "gapped series reached fast path at trial {trial}");
        accepted += 1;
        let mut expected = Vec::new();
        for (i, &point) in grid.iter().enumerate().skip(initial_cursor) {
            let lo = field.timestamps[head..].partition_point(|&t| i128::from(t) <= i128::from(point) - range);
            let hi = field.timestamps[head..].partition_point(|&t| t <= point);
            if lo < hi {
                expected.push((i, point, head + lo..head + hi));
            }
        }
        let mut actual = Vec::new();
        let mut batch = PendingBatch::default();
        while cursor < grid_len {
            state.fill(&mut batch, &mut cursor, &grid);
            actual.extend(batch.indices.drain(..).zip(batch.eval_ts.drain(..))
                .zip(batch.spans[0].drain(..)).map(|((index, ts), span)| (index, ts, span)));
        }
        assert_eq!(actual, expected, "trial {trial}");
    }
    println!("{accepted} eligible states matched binary-search bounds across 20,000 trials. All {irregular} injected gaps bypassed the fast path");
}
'''
(root / "regular-window-resume-probe.rs").write_text(base + code)
