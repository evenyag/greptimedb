use std::ops::Range;
pub(crate) struct FloatWindows<'a> {
    /// The retained samples, in time order.
    pub timestamps: &'a [i64],
    pub values: &'a [f64],
    /// Counter resets over the retained samples, ascending by position.
    pub resets: &'a [CounterReset],
    /// Absolute position of `timestamps[0]`: a reset position is `base` plus a sample index.
    pub base: u64,
    /// One range per window, ascending. Each is a half-open index range `[start, end)`; the time
    /// window it was derived from is left-open, `(T - range_ms, T]`.
    pub windows: &'a [Range<usize>],
    /// The evaluation timestamp of each window.
    pub eval_ts: &'a [i64],
    pub range_ms: i64,
}

impl FloatWindows<'_> {
    /// The resets inside window `index`.
    ///
    /// `windows` index the retained arrays as they stand in this batch, not absolutely: each
    /// span is relative to `timestamps` and `values`, which is why `base` plus a span start is
    /// the absolute position of the sample the span starts at.
    pub(crate) fn resets_of(&self, index: usize) -> &[CounterReset] {
        let span = &self.windows[index];
        resets_between(
            self.resets,
            self.base + span.start as u64,
            self.base + span.end as u64,
        )
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct CounterReset {
    /// Position of the later sample, as an absolute sequence number. Its predecessor is
    /// `position - 1`, so a window holding the samples `[start, end)` contains this reset
    /// exactly when `start < position < end`.
    pub position: u64,
    /// The value the reset adds back: the sample at `position - 1`, which is inside the window
    /// whenever the reset is.
    pub previous_value: f64,
}

/// The resets inside the window over the absolute positions `[start, end)`.
///
/// Left-open: a reset at `start` would add back a sample behind the window.
fn resets_between(resets: &[CounterReset], start: u64, end: u64) -> &[CounterReset] {
    let first = resets.partition_point(|reset| reset.position <= start);
    let count = resets[first..].partition_point(|reset| reset.position < end);
    &resets[first..first + count]
}

fn extrapolated_rate_of(
    (first_t, last_t): (i64, i64),
    (first, last): (f64, f64),
    samples_minus_one: usize,
    resets: impl Iterator<Item = f64>,
    eval_ts: i64,
    range_ms: i64,
    (is_counter, is_rate): (bool, bool),
) -> Option<f64> {
    let mut result = last - first;
    if is_counter {
        // The same additions in the same order as scanning the window for resets, reached
        // through the evaluator's per-field reset index instead of the whole window.
        result = resets.fold(result, |result, previous_value| result + previous_value);
    }
    let zero_point = (is_counter && result > 0.0 && first >= 0.0).then(|| first / result);
    let factor = extrapolation_factor(
        ExtrapolationSpan {
            // A float sample carries no start timestamp, so both intervals start at the first
            // sample.
            sampled_from: first_t,
            average_from: first_t,
            last: last_t,
            samples_minus_one,
        },
        eval_ts,
        range_ms,
        is_counter,
        is_rate,
        zero_point,
    );
    Some(result * factor)
}

/// The batch form of [`extrapolated_rate`], over consecutive windows of one field at once.
///
/// Computes exactly what calling the per-window form once per point computes -- same arithmetic,
/// same order -- but reaches each window's endpoints straight out of the field's arrays. A rate
/// needs only the first and last sample, the sample count and the resets, so no per-window slice
/// is built and no window struct crosses a boxed call per grid point.
pub(crate) fn extrapolated_rate_batch<const IS_COUNTER: bool, const IS_RATE: bool>(
    batch: &FloatWindows<'_>,
    out: &mut Vec<Option<f64>>,
) {
    out.clear();
    out.reserve(batch.windows.len());
    let rate_unit = batch.range_ms as f64 / 1000.0;
    const MAX_SHAPE_MISSES: usize = 3;
    let mut prepared = None;
    let mut shape_misses = 0;
    for (index, span) in batch.windows.iter().enumerate() {
        let Some(samples_minus_one) = span.len().checked_sub(1).filter(|n| *n > 0) else {
            out.push(None);
            continue;
        };
        let (start, last) = (span.start, span.end - 1);
        if !IS_COUNTER || !IS_RATE || shape_misses == MAX_SHAPE_MISSES {
            out.push(extrapolated_rate_of(
                (batch.timestamps[start], batch.timestamps[last]),
                (batch.values[start], batch.values[last]),
                samples_minus_one,
                batch
                    .resets_of(index)
                    .iter()
                    .map(|reset| reset.previous_value),
                batch.eval_ts[index],
                batch.range_ms,
                (IS_COUNTER, IS_RATE),
            ));
            continue;
        }
        let first = batch.values[start];
        let mut increase = batch.values[last] - first;
        for reset in batch.resets_of(index) {
            increase += reset.previous_value;
        }
        let first_t = batch.timestamps[start];
        let last_t = batch.timestamps[last];
        let eval_t = batch.eval_ts[index];
        // A float window has one anchor for both spans. Adjacent scrape-aligned points have
        // the same differences, so reuse the factor unless extrapolation reaches zero first.
        let shape = FloatWindowShape {
            sampled_ms: last_t.wrapping_sub(first_t),
            start_gap_ms: first_t.wrapping_sub(eval_t.wrapping_sub(batch.range_ms)),
            end_gap_ms: eval_t.wrapping_sub(last_t),
            samples_minus_one,
        };
        if prepared
            .as_ref()
            .is_none_or(|(previous, _, _)| *previous != shape)
        {
            let geometry = ExtrapolationGeometry::new(
                shape.sampled_ms,
                shape.sampled_ms,
                shape.start_gap_ms,
                shape.end_gap_ms,
                shape.samples_minus_one,
            );
            let factor = geometry.factor(geometry.to_start) / rate_unit;
            prepared = Some((shape, geometry, factor));
            // After a short run of different shapes, the arithmetic is cheaper without
            // preparing and checking a factor for each irregular window.
            shape_misses += 1;
        } else {
            shape_misses = 0;
        }
        let (_, geometry, factor) = prepared.as_ref().unwrap();
        let factor = if increase > 0.0 && first >= 0.0 {
            let to_zero = geometry.sampled * (first / increase);
            if to_zero < geometry.to_start {
                geometry.factor(to_zero) / rate_unit
            } else {
                *factor
            }
        } else {
            *factor
        };
        out.push(Some(increase * factor));
    }
}

/// The span one window's extrapolation factor is measured over.
///
/// A float window has one anchor: its first sample starts both the interval the increase was
/// sampled over and the interval the average sample distance is measured over. A native histogram
/// counter can have two, because a `start_timestamp` inside the window is a synthetic zero the
/// sampled interval starts at, while the average sample distance still belongs to the real samples.
pub(crate) struct ExtrapolationSpan {
    /// The first sample, or a native histogram's synthetic zero.
    pub sampled_from: i64,
    /// The first sample, always.
    pub average_from: i64,
    /// The last sample.
    pub last: i64,
    /// Intervals between samples, i.e. the sample count minus one; `0` when the window has a
    /// single sample and so no average interval to measure.
    pub samples_minus_one: usize,
}

/// The factor `extrapolatedRate` scales the sampled increase by. `zero_point` is the first value
/// over the increase, given only when Prometheus extrapolates a counter to zero: it is the share of
/// the sampled interval that lies before `span.sampled_from`, so `0` says the counter's zero point
/// is `span.sampled_from` itself, which is what a synthetic zero is.
///
/// Floats and native histograms both come through here, and this is the only place the factor is
/// computed; the two routes differ in the anchors they read, never in the arithmetic. The one
/// deliberate difference is not in the formula: a zero `sampled_interval` makes this function
/// answer `1.0` (`1 / range` for a rate), which is the identity a float window wants to multiply
/// its increase by, while the histogram caller answers no value at all before calling this. Its
/// buckets are all zero there, and an `Inf` or `NaN` rate would only poison what consumes it
/// downstream; a float window has no such leftovers to hand on.
pub(crate) fn extrapolation_factor(
    span: ExtrapolationSpan,
    eval_ts: i64,
    range_ms: i64,
    is_counter: bool,
    is_rate: bool,
    zero_point: Option<f64>,
) -> f64 {
    let ExtrapolationSpan {
        sampled_from,
        average_from,
        last,
        samples_minus_one,
    } = span;
    // Millisecond differences in 64-bit arithmetic: widening to `i128` and narrowing back with
    // `as f64` compiles to a call to the `__floattidf` builtin instead of an instruction, once per
    // grid point per series. The subtractions wrap, which is what Go's `int64` arithmetic does, so
    // an out-of-range window start produces the same value Prometheus computes rather than a
    // clamped one; real timestamps are nowhere near that range, where both agree.
    let range_start = eval_ts.wrapping_sub(range_ms);
    let geometry = ExtrapolationGeometry::new(
        last.wrapping_sub(sampled_from),
        last.wrapping_sub(average_from),
        average_from.wrapping_sub(range_start),
        eval_ts.wrapping_sub(last),
        samples_minus_one,
    );
    let mut to_start = geometry.to_start;
    if is_counter && let Some(zero_point) = zero_point {
        let to_zero = geometry.sampled * zero_point;
        if to_zero < to_start {
            to_start = to_zero;
        }
    }
    let mut factor = geometry.factor(to_start);
    if is_rate {
        factor /= range_ms as f64 / 1000.0;
    }
    factor
}

#[derive(PartialEq, Eq)]
struct FloatWindowShape {
    sampled_ms: i64,
    start_gap_ms: i64,
    end_gap_ms: i64,
    samples_minus_one: usize,
}

struct ExtrapolationGeometry {
    sampled: f64,
    to_start: f64,
    to_end: f64,
}

impl ExtrapolationGeometry {
    fn new(sampled: i64, average: i64, to_start: i64, to_end: i64, intervals: usize) -> Self {
        let sampled = sampled as f64 / 1000.0;
        let mut to_start = to_start as f64 / 1000.0;
        let mut to_end = to_end as f64 / 1000.0;
        let average = if intervals == 0 {
            0.0
        } else {
            average as f64 / 1000.0 / intervals as f64
        };
        let threshold = average * 1.1;
        if to_start >= threshold {
            to_start = average / 2.0;
        }
        if to_end >= threshold {
            to_end = average / 2.0;
        }
        Self {
            sampled,
            to_start,
            to_end,
        }
    }

    fn factor(&self, to_start: f64) -> f64 {
        if self.sampled == 0.0 {
            1.0
        } else {
            (self.sampled + to_start + self.to_end) / self.sampled
        }
    }
}

pub(crate) fn extrapolated_rate_cursor<const IS_COUNTER: bool, const IS_RATE: bool>(
    batch: &FloatWindows<'_>,
    out: &mut Vec<Option<f64>>,
) {
    out.clear();
    out.reserve(batch.windows.len());
    let rate_unit = batch.range_ms as f64 / 1000.0;
    const MAX_SHAPE_MISSES: usize = 3;
    let mut prepared = None;
    let mut shape_misses = 0;
    let mut reset_start = 0;
    let mut reset_end = 0;
    for (index, span) in batch.windows.iter().enumerate() {
        let Some(samples_minus_one) = span.len().checked_sub(1).filter(|n| *n > 0) else {
            out.push(None);
            continue;
        };
        let (start, last) = (span.start, span.end - 1);
        // Consecutive windows advance both endpoints. Keep the same reset order
        // while moving each cursor forward at most once per reset in this batch.
        let resets = if IS_COUNTER && !batch.resets.is_empty() {
            let start = batch.base + start as u64;
            let end = batch.base + span.end as u64;
            while reset_start < batch.resets.len() && batch.resets[reset_start].position <= start {
                reset_start += 1;
            }
            reset_end = reset_end.max(reset_start);
            while reset_end < batch.resets.len() && batch.resets[reset_end].position < end {
                reset_end += 1;
            }
            &batch.resets[reset_start..reset_end]
        } else {
            &[]
        };
        if !IS_COUNTER || !IS_RATE || shape_misses == MAX_SHAPE_MISSES {
            out.push(extrapolated_rate_of(
                (batch.timestamps[start], batch.timestamps[last]),
                (batch.values[start], batch.values[last]),
                samples_minus_one,
                resets.iter().map(|reset| reset.previous_value),
                batch.eval_ts[index],
                batch.range_ms,
                (IS_COUNTER, IS_RATE),
            ));
            continue;
        }
        let first = batch.values[start];
        let mut increase = batch.values[last] - first;
        for reset in resets {
            increase += reset.previous_value;
        }
        let first_t = batch.timestamps[start];
        let last_t = batch.timestamps[last];
        let eval_t = batch.eval_ts[index];
        // A float window has one anchor for both spans. Adjacent scrape-aligned points have
        // the same differences, so reuse the factor unless extrapolation reaches zero first.
        let shape = FloatWindowShape {
            sampled_ms: last_t.wrapping_sub(first_t),
            start_gap_ms: first_t.wrapping_sub(eval_t.wrapping_sub(batch.range_ms)),
            end_gap_ms: eval_t.wrapping_sub(last_t),
            samples_minus_one,
        };
        if prepared
            .as_ref()
            .is_none_or(|(previous, _, _)| *previous != shape)
        {
            let geometry = ExtrapolationGeometry::new(
                shape.sampled_ms,
                shape.sampled_ms,
                shape.start_gap_ms,
                shape.end_gap_ms,
                shape.samples_minus_one,
            );
            let factor = geometry.factor(geometry.to_start) / rate_unit;
            prepared = Some((shape, geometry, factor));
            // After a short run of different shapes, the arithmetic is cheaper without
            // preparing and checking a factor for each irregular window.
            shape_misses += 1;
        } else {
            shape_misses = 0;
        }
        let (_, geometry, factor) = prepared.as_ref().unwrap();
        let factor = if increase > 0.0 && first >= 0.0 {
            let to_zero = geometry.sampled * (first / increase);
            if to_zero < geometry.to_start {
                geometry.factor(to_zero) / rate_unit
            } else {
                *factor
            }
        } else {
            *factor
        };
        out.push(Some(increase * factor));
    }
}

fn main() {
    use std::hint::black_box;
    use std::time::Instant;

    let timestamps: Vec<i64> = (0..641).map(|i| i * 15_000).collect();
    let windows: Vec<_> = (0..611).map(|start| start..start + 20).collect();
    let eval_ts = timestamps[19..630].to_vec();
    for reset_period in [641, 50, 9, 2] {
        let values: Vec<_> = (0..641)
            .map(|i| f64::from(i % reset_period) * 1.37)
            .collect();
        let resets: Vec<_> = values
            .windows(2)
            .enumerate()
            .filter_map(|(i, pair)| {
                (pair[0] > pair[1]).then_some(CounterReset {
                    position: 101 + i as u64,
                    previous_value: pair[0],
                })
            })
            .collect();
        let batch = FloatWindows {
            timestamps: &timestamps,
            values: &values,
            resets: &resets,
            base: 100,
            windows: &windows,
            eval_ts: &eval_ts,
            range_ms: 300_000,
        };
        let mut result = Vec::new();
        let mut candidate = Vec::new();
        extrapolated_rate_batch::<true, true>(&batch, &mut result);
        extrapolated_rate_cursor::<true, true>(&batch, &mut candidate);
        assert!(
            result
                .iter()
                .zip(&candidate)
                .all(|(a, b)| a.map(f64::to_bits) == b.map(f64::to_bits))
        );
        for new in [false, true, true, false] {
            let start = Instant::now();
            for _ in 0..5000 {
                if new {
                    extrapolated_rate_cursor::<true, true>(black_box(&batch), &mut candidate);
                } else {
                    extrapolated_rate_batch::<true, true>(black_box(&batch), &mut candidate);
                }
                black_box(&candidate);
            }
            println!(
                "resets={} cursor={new} {:.3} us per batch",
                resets.len(),
                start.elapsed().as_secs_f64() * 200.0
            );
        }
    }
}
