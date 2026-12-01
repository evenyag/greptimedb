use std::collections::{BTreeMap, HashMap};
use std::fs::{File, read_to_string};
use std::hint::black_box;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::time::Instant;
use twox_hash::XxHash64;

fn main() {
    let args: Vec<_> = std::env::args_os().collect();
    let region = Path::new(&args[1]);
    let inventory = read_to_string(&args[2]).unwrap();
    let mut files = HashMap::new();
    let mut payloads: BTreeMap<u32, Vec<Vec<u8>>> = BTreeMap::new();
    for row in inventory.lines() {
        let fields: Vec<_> = row.split('\t').collect();
        let [table, file, offset, size, expected] = fields.try_into().unwrap();
        let source = files
            .entry(file)
            .or_insert_with(|| File::open(region.join(file).join("part-0.samples")).unwrap());
        let mut bytes = vec![0u8; size.parse().unwrap()];
        source
            .read_exact_at(&mut bytes, offset.parse().unwrap())
            .unwrap();
        assert_eq!(
            XxHash64::oneshot(0, &bytes),
            expected.parse::<u64>().unwrap()
        );
        payloads
            .entry(table.parse().unwrap())
            .or_default()
            .push(bytes);
    }

    for (table, blocks) in payloads {
        let bytes = blocks.iter().map(Vec::len).sum::<usize>();
        println!("table={table} ranges={} bytes={bytes}", blocks.len());
        for _ in 0..5 {
            let start = Instant::now();
            let mut digest = 0;
            for _ in 0..10 {
                for payload in black_box(&blocks) {
                    digest ^= black_box(XxHash64::oneshot(0, payload));
                }
            }
            black_box(digest);
            println!(
                "table={table} {:.3} ms/pass",
                start.elapsed().as_secs_f64() * 100.0
            );
        }
    }
}
