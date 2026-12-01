use std::hint::black_box;
use std::time::Instant;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Row { time: i64, sequence: u64, value: i64, delete: bool }

fn merge_rows(runs: &[&[Row]], output: &mut Vec<Row>) {
    let mut positions = [0; 7];
    loop {
        let winner = runs.iter().zip(&positions).enumerate()
            .filter_map(|(run, (rows, &pos))| rows.get(pos).map(|row| (run, row)))
            .min_by_key(|(_, row)| (row.time, std::cmp::Reverse(row.sequence)));
        let Some((run, row)) = winner else { break };
        let time = row.time;
        if !row.delete { output.push(*row); }
        positions[run] += 1;
        for (rows, pos) in runs.iter().zip(&mut positions) {
            while rows.get(*pos).is_some_and(|row| row.time == time) { *pos += 1; }
        }
    }
}

fn merge_ordered_runs(runs: &[&[Row]], output: &mut Vec<Row>) {
    let mut remaining = [&[][..]; 7];
    remaining[..runs.len()].copy_from_slice(runs);
    let remaining = &mut remaining[..runs.len()];
    loop {
        let Some((winner, row)) = remaining.iter().enumerate()
            .filter_map(|(i, rows)| rows.first().map(|row| (i, row)))
            .min_by_key(|(_, row)| (row.time, std::cmp::Reverse(row.sequence))) else { break };
        let next = remaining.iter().enumerate()
            .filter(|(i, _)| *i != winner)
            .filter_map(|(_, rows)| rows.first().map(|next| next.time)).min();
        let rows = remaining[winner];
        let take = match next {
            None => rows.len(),
            Some(time) if rows.last().unwrap().time < time => rows.len(),
            Some(time) => rows.partition_point(|r| r.time < time),
        };
        if take > 0 {
            output.extend_from_slice(&rows[..take]);
            remaining[winner] = &rows[take..];
        } else {
            let time = row.time;
            output.push(*row);
            for rows in remaining.iter_mut() {
                if rows.first().is_some_and(|r| r.time == time) { *rows = &rows[1..]; }
            }
        }
    }
}

fn merge_runs<'a>(runs: &[&'a [Row]], append_safe: &[bool], output: &mut Vec<Row>) -> bool {
    let mut sorted = [&[][..]; 7];
    sorted[..runs.len()].copy_from_slice(runs);
    let sorted = &mut sorted[..runs.len()];
    sorted.sort_unstable_by_key(|rows| rows[0].time);
    if append_safe.iter().all(|safe| *safe) {
        if sorted.windows(2).all(|pair| pair[0].last().unwrap().time < pair[1][0].time) {
            for rows in sorted { output.extend_from_slice(rows); }
        } else if sorted.windows(2).all(|pair| pair[0].last().unwrap().time <= pair[1][0].time) {
            merge_ordered_runs(runs, output);
        } else {
            merge_rows(runs, output);
            return false;
        }
        true
    } else {
        merge_rows(runs, output);
        false
    }
}

fn main() {
    const SERIES: usize = 5120;
    const FILES: usize = 6;
    const POINTS: usize = 104;
    for kind in ["ordered", "overlap", "delete", "boundary"] {
        let fixture: Vec<Vec<Vec<Row>>> = (0..SERIES).map(|series| {
            (0..FILES + usize::from(kind == "boundary")).map(|file| {
                if file == FILES {
                    return vec![Row{time: (FILES * POINTS - 1) as i64, sequence: 0, value: -1, delete: false}];
                }
                (0..POINTS).map(|i| Row {
                    time: (if kind == "overlap" { i * FILES + file } else { file * POINTS + i }) as i64,
                    sequence: (series * FILES + file + 1) as u64,
                    value: (series + i) as i64,
                    delete: kind == "delete" && file == 0 && i == 0 && series % 100 == 0,
                }).collect()
            }).collect()
        }).collect();
        // These flags model metadata obtained once at decode, outside the merge timer.
        let safe: Vec<Vec<bool>> = fixture.iter().map(|runs| runs.iter().map(|rows| {
            rows.iter().all(|r| !r.delete) && rows.windows(2).all(|p| p[0].time < p[1].time)
        }).collect()).collect();
        let inputs: Vec<Vec<&[Row]>> = fixture.iter()
            .map(|runs| runs.iter().map(Vec::as_slice).collect()).collect();
        let mut expected = Vec::new();
        let mut actual = Vec::new();
        for (runs, safe) in inputs.iter().zip(&safe) {
            merge_rows(runs, &mut expected);
            merge_runs(runs, safe, &mut actual);
            assert_eq!(expected, actual, "case {kind}");
            expected.clear();
            actual.clear();
        }
        for candidate in [false, true, true, false] {
            let mut times = vec![];
            let mut fast = 0;
            let mut count = 0;
            for _ in 0..5 {
                let start = Instant::now();
                fast = 0;
                count = 0;
                for (runs, safe) in inputs.iter().zip(&safe) {
                    if candidate { fast += usize::from(merge_runs(runs, safe, &mut actual)); }
                    else { merge_rows(runs, &mut actual); }
                    count += actual.len();
                    black_box(&actual);
                    actual.clear();
                }
                times.push(start.elapsed().as_secs_f64() * 1000.);
            }
            println!("{kind} candidate={candidate} fast={fast} rows={count} {times:?}");
        }
    }
}
