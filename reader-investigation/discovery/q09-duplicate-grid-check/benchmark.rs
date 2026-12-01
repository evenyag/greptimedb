use std::hint::black_box;
use std::time::Instant;

fn current(points: &[usize], groups: &[usize]) -> Option<(usize, bool)> {
    let mut start = 0;
    while start < points.len() {
        let point = points[start];
        let end = start + points[start..].partition_point(|&p| p == point);
        if end - start > 1 {
            let mut duplicate_groups = groups[start..end].to_vec();
            duplicate_groups.sort_unstable();
            return Some((point, duplicate_groups.windows(2).any(|pair| pair[0] == pair[1])));
        }
        start = end;
    }
    None
}

fn adjacent(points: &[usize], groups: &[usize]) -> Option<(usize, bool)> {
    let start = points.windows(2).position(|pair| pair[0] == pair[1])?;
    let point = points[start];
    let end = start + points[start..].partition_point(|&p| p == point);
    let mut duplicate_groups = groups[start..end].to_vec();
    duplicate_groups.sort_unstable();
    Some((point, duplicate_groups.windows(2).any(|pair| pair[0] == pair[1])))
}

fn main() {
    let mut rng = 41u64;
    for size in 0..128 {
        for _ in 0..100 {
            let mut points = Vec::new();
            let mut groups = Vec::new();
            let mut point = 0;
            for _ in 0..size {
                rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
                point += ((rng >> 32) % 5) as usize;
                points.push(point);
                groups.push(((rng >> 40) % 7) as usize);
            }
            assert_eq!(current(&points, &groups), adjacent(&points, &groups));
        }
    }
    let points = (0..611).collect::<Vec<usize>>();
    let groups = vec![0; points.len()];
    for (name, check) in [("current", current as fn(&[usize], &[usize]) -> _), ("adjacent", adjacent)] {
        let iterations = 50_000;
        let start = Instant::now();
        for _ in 0..iterations {
            black_box(check(black_box(&points), black_box(&groups)));
        }
        println!("{name} {:.2} ns per series", start.elapsed().as_nanos() as f64 / iterations as f64);
    }
}
