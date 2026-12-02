use std::{hint::black_box, time::Instant};
#[derive(Clone,Copy)]
enum AggregateOp { Count, Group, Min, Max, Sum, Stddev, Stdvar, Avg }
impl AggregateOp { pub(crate) const fn state_words(self) -> usize {
        match self {
            Self::Count | Self::Group => 1,
            Self::Min | Self::Max => 2,
            Self::Sum | Self::Stddev | Self::Stdvar => 3,
            Self::Avg => 5,
        }
    }}
struct FloatState<'a> {
    words: &'a mut [f64],
    op: AggregateOp,
}

/// Whether the state in `words` has seen a sample: its presence word is set.
///
/// The presence word is the last one, which is the op's count where its state carries one - a
/// state that has folded nothing has no count - and a `0`/`1` flag where it does not.
fn state_seen(words: &[f64], op: AggregateOp) -> bool {
    words[op.state_words() - 1] != 0.0
}

/// The value the state in `words` finishes to, or `None` if it has seen no sample.
fn state_finish(words: &[f64], op: AggregateOp) -> Option<f64> {
    if !state_seen(words, op) {
        return None;
    }
    Some(match op {
        // `value`, its compensation, then the presence flag.
        AggregateOp::Sum => words[0] + words[1],
        // `value`, `compensation`, `mean`, the incremental flag, then the count.
        AggregateOp::Avg if words[3] != 0.0 => words[2] + words[1],
        AggregateOp::Avg => words[0] / words[4] + words[1] / words[4],
        AggregateOp::Count => words[0],
        AggregateOp::Min | AggregateOp::Max => words[0],
        AggregateOp::Group => 1.0,
        // `value`, `mean`, then the count.
        AggregateOp::Stdvar => words[0] / words[2],
        AggregateOp::Stddev => (words[0] / words[2]).sqrt(),
    })
}

impl<'a> FloatState<'a> {
    /// The state at `words`, which is `op`'s layout: [`AggregateOp::state_words`] words.
    fn new(words: &'a mut [f64], op: AggregateOp) -> Self {
        debug_assert_eq!(words.len(), op.state_words());
        Self { words, op }
    }

    /// Folds one sample in, initializing the state if it had seen none.
    fn update(self, sample: f64) {
        let (op, words) = (self.op, self.words);
        if !state_seen(words, op) {
            match op {
                // The count is the presence word.
                AggregateOp::Count => words[0] = 1.0,
                // Presence alone: `group` answers 1 for any kind of sample, NaN included, so the
                // sample itself is not kept - a zero sample would read as unseen.
                AggregateOp::Group => words[0] = 1.0,
                // `value`, then the presence flag.
                AggregateOp::Min | AggregateOp::Max => {
                    words[0] = sample;
                    words[1] = 1.0;
                }
                // `value`, its compensation, then the presence flag.
                AggregateOp::Sum => {
                    words[0] = sample;
                    words[1] = 0.0;
                    words[2] = 1.0;
                }
                // The running sum of squared deviations, which Prometheus starts at NaN for a
                // non-finite first sample; then `mean` and the count that says it is seen.
                AggregateOp::Stddev | AggregateOp::Stdvar => {
                    words[0] = if sample.is_finite() { 0.0 } else { f64::NAN };
                    words[1] = sample;
                    words[2] = 1.0;
                }
                // `value`, `compensation`, `mean`, the incremental flag, then the count.
                AggregateOp::Avg => {
                    words[0] = sample;
                    words[1] = 0.0;
                    words[2] = sample;
                    words[3] = 0.0;
                    words[4] = 1.0;
                }
            }
            return;
        }
        match op {
            AggregateOp::Sum => {
                (words[0], words[1]) = kahan_inc(sample, words[0], words[1]);
            }
            AggregateOp::Avg => update_avg(words, sample),
            AggregateOp::Count => words[0] += 1.0,
            AggregateOp::Max => {
                if words[0] < sample || words[0].is_nan() {
                    words[0] = sample;
                }
            }
            AggregateOp::Min => {
                if words[0] > sample || words[0].is_nan() {
                    words[0] = sample;
                }
            }
            AggregateOp::Group => {}
            // Welford's update, uncompensated as in Prometheus.
            AggregateOp::Stddev | AggregateOp::Stdvar => {
                let count = words[2] + 1.0;
                let delta = sample - words[1];
                words[1] += delta / count;
                words[0] += delta * (sample - words[1]);
                words[2] = count;
            }
        }
    }
}

/// `avg`'s update: sums directly until the running sum would overflow, then switches to an
/// incremental mean, whose flag is the fourth word.
fn update_avg(words: &mut [f64], sample: f64) {
    let count = words[4] + 1.0;
    words[4] = count;
    if words[3] == 0.0 {
        let (value, compensation) = kahan_inc(sample, words[0], words[1]);
        if !value.is_infinite() {
            words[0] = value;
            words[1] = compensation;
            return;
        }
        words[3] = 1.0;
        words[2] = words[0] / (count - 1.0);
        words[1] /= count - 1.0;
    }
    let q = (count - 1.0) / count;
    (words[2], words[1]) = kahan_inc(sample / count, q * words[2], q * words[1]);
}

/// Prometheus `kahansum.Inc`, with the Neumaier swap.
fn kahan_inc(inc: f64, sum: f64, compensation: f64) -> (f64, f64) {
    let t = sum + inc;
    let compensation = if t.is_infinite() {
        0.0
    } else if sum.abs() >= inc.abs() {
        compensation + ((sum - t) + inc)
    } else {
        compensation + ((inc - t) + sum)
    };
    (t, compensation)
}
#[inline(never)]
fn baseline(states: &mut [f64], first: usize, samples: &[f64], op: AggregateOp) {
    let words = op.state_words();
    for (index, &sample) in samples.iter().enumerate() {
        let start = first.saturating_add(index).saturating_mul(words);
        FloatState::new(&mut states[start..start + words], op).update(sample);
    }
}

#[inline(never)]
fn candidate(states: &mut [f64], first: usize, samples: &[f64]) {
    for ([sum, compensation, seen], &sample) in states[first * 3..][..samples.len() * 3]
        .as_chunks_mut::<3>().0.iter_mut().zip(samples)
    {
        if *seen == 0.0 {
            *sum = sample;
            *compensation = 0.0;
            *seen = 1.0;
        } else {
            (*sum, *compensation) = kahan_inc(sample, *sum, *compensation);
        }
    }
}

fn main() {
    const WIDTH: usize = 256;
    for (offset, count) in [(0, 256), (17, 222), (0, 99)] {
        let inputs: Vec<Vec<f64>> = (0..128).map(|series| {
            (0..count).map(|point| ((series * 83 + point * 19) % 1234) as f64 / 7.0).collect()
        }).collect();
        let mut a = vec![0.; WIDTH * 3];
        let mut b = a.clone();
        for input in &inputs {
            baseline(&mut a, offset, input, AggregateOp::Sum);
            candidate(&mut b, offset, input);
        }
        let extremes = [0., -0., f64::INFINITY, f64::NEG_INFINITY, f64::MAX, f64::NAN, -1., f64::MIN];
        for _ in 0..3 {
            for (i, _) in extremes.iter().enumerate() {
                let input: Vec<_> = (0..count).map(|point| extremes[(point + i) % extremes.len()]).collect();
                baseline(&mut a, offset, &input, AggregateOp::Sum);
                candidate(&mut b, offset, &input);
                assert!(a.iter().zip(&b).all(|(a,b)| a.to_bits() == b.to_bits() || a.is_nan() && b.is_nan()));
            }
        }
        let mut samples = [Vec::new(), Vec::new()];
        for trial in 0..11 {
            for arm in [trial % 2, 1 - trial % 2] {
                let mut state = vec![0.0; WIDTH * 3];
                let start = Instant::now();
                for _ in 0..550 {
                    for input in &inputs {
                        if arm == 0 {
                            baseline(black_box(&mut state), offset, black_box(input), black_box(AggregateOp::Sum));
                        } else {
                            candidate(black_box(&mut state), offset, black_box(input));
                        }
                    }
                }
                samples[arm].push(start.elapsed().as_nanos() as f64 / (550 * inputs.len() * count) as f64);
            }
        }
        for arm in &mut samples { arm.sort_by(f64::total_cmp); }
        println!("{count} samples, offset {offset}: {:.3} -> {:.3} ns/sample", samples[0][5], samples[1][5]);
    }
}
