use std::hint::black_box;
use std::sync::Arc;
use std::time::Instant;

use datatypes::arrow::array::{ArrayRef, Float64Array};
use datatypes::arrow::compute::cast;
use datatypes::arrow::datatypes::DataType;
use datatypes::series::samples::{Samples, SeriesFields};

#[inline(never)]
fn control(column: &ArrayRef, start: usize, len: usize) -> SeriesFields {
    let array = column.slice(start, len);
    let values = cast(&array, &DataType::Float64).unwrap();
    let values = values.as_any().downcast_ref::<Float64Array>().unwrap();
    let mut fields = Vec::with_capacity(black_box(1));
    fields.push(Samples::from_float(values.clone()));
    SeriesFields::try_from_vec(fields).unwrap()
}

#[inline(never)]
fn candidate(column: &ArrayRef, start: usize, len: usize) -> SeriesFields {
    let values = column.as_any().downcast_ref::<Float64Array>().unwrap();
    SeriesFields::one(Samples::from_float(values.slice(start, len)))
}

fn main() {
    let column: ArrayRef = Arc::new(Float64Array::from(
        (0..1024).map(|i| (i % 13 != 0).then_some(i as f64)).collect::<Vec<_>>(),
    ));
    for (name, prepare) in [
        ("control", control as fn(&ArrayRef, usize, usize) -> SeriesFields),
        ("candidate", candidate),
        ("candidate", candidate),
        ("control", control),
    ] {
        let start = Instant::now();
        for i in 0..300_000 {
            black_box(prepare(black_box(&column), black_box(i % 818), 200));
        }
        println!("{name} {:.2} ns per conversion", start.elapsed().as_nanos() as f64 / 300_000.);
    }
}
