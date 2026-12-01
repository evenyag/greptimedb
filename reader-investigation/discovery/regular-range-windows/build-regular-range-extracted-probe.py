from pathlib import Path

root = Path(__file__).resolve().parent
source = root.parents[1] / "narthex-e6784fbfb-setup/regular-range-windows-source/src/promql/src/range_eval.rs"
production = source.read_text()
start = production.index("struct RegularFloatWindows")
end = production.index("/// Runs the batch kernel", start)
helper = production[start:end]
probe = (root / "regular-range-window-probe.rs").read_text()
start = probe.index("fn regular_spans")
end = probe.index("fn check", start)
types = """
mod datatypes {
    pub mod series {
        pub mod time {
            pub struct GridSpec { pub step_ms: i64 }
        }
    }
}
const EVALUATION_BATCH: usize = 512;
struct FieldSamples { timestamps: Vec<i64>, head: usize }
#[derive(Default)]
struct PendingBatch {
    indices: Vec<usize>,
    eval_ts: Vec<i64>,
    spans: [Vec<Range<usize>>; 1],
}
"""
wrapper = """
fn regular_spans(
    times: &[i64], grid: &[i64], range: i64, step: i64,
    out: &mut Vec<(usize, Range<usize>)>,
) {
    let field = FieldSamples { timestamps: times.to_vec(), head: 0 };
    let mut cursor = 0;
    let spec = datatypes::series::time::GridSpec { step_ms: step };
    let Some(mut regular) = RegularFloatWindows::try_new(&field, &mut cursor, grid, spec, range.into()) else {
        return cursor_spans(times, grid, range, out);
    };
    let mut pending = PendingBatch::default();
    while cursor < grid.len() {
        regular.fill(&mut pending, &mut cursor, grid);
        for (i, span) in pending.indices.drain(..).zip(pending.spans[0].drain(..)) {
            out.push((i, span));
        }
        pending.eval_ts.clear();
    }
}
"""
probe = probe[:start] + types + helper + wrapper + probe[end:]
s = probe.rindex("    let grid: Vec<_> = (0..611).map")
probe = probe[:s] + '''
    for base in [i64::MIN, i64::MAX - 630 * step] {
        let times: Vec<_> = (0..621).map(|i| base + i * step).collect();
        let grid: Vec<_> = (0..611).map(|i| base + i * step).collect();
        for range in [1, 30_000, 300_000, i64::MAX] {
            check(&times, &grid, range, step);
        }
    }
    let grid: Vec<_> = (0..611).map(|i| i * step).collect();
    let gap: Vec<_> = grid.iter().enumerate().filter_map(|(i, &t)| (i != 117).then_some(t)).collect();
    check(&gap, &grid, 300_000, step);
    println!("extracted production helper matched on 134 regular, gapped, and boundary cases");
}
'''
(root / "regular-range-extracted-probe.rs").write_text(probe)
