
/// Scans all columns in a staged dense SST with optional bitwise result fingerprinting.
pub async fn bench_shuffled_float_scan(
    root: &std::path::Path,
    file: crate::sst::file::FileMeta,
    verify: bool,
) -> crate::error::Result<(u64, u64, u64)> {
    use std::hash::{Hash, Hasher};

    use datatypes::arrow::array::Array;
    use datatypes::arrow::array::ArrayData;
    use futures::TryStreamExt;
    use snafu::ResultExt;

    use crate::error::OpenDalSnafu;
    use crate::series_index::format::{SamplesFormatReader, SamplesReadRequest};
    use crate::series_index::samples::reader::SamplesReader;
    use crate::sst::file::FileHandle;
    use crate::sst::file_purger::NoopFilePurger;

    fn fingerprint(data: &ArrayData, hasher: &mut impl Hasher) {
        data.len().hash(hasher);
        data.offset().hash(hasher);
        data.nulls().map(|nulls| nulls.validity()).hash(hasher);
        for buffer in data.buffers() {
            buffer.as_slice().hash(hasher);
        }
        for child in data.child_data() {
            fingerprint(child, hasher);
        }
    }

    let store =
        ObjectStore::new(Fs::default().root(root.to_str().unwrap())).context(OpenDalSnafu)?;
    let expected_rows = file.num_rows;
    let reader = SamplesReader::open(
        store,
        FileHandle::new(file, Arc::new(NoopFilePurger)),
        "",
    )
    .await?;
    let projection = reader
        .schema()
        .fields()
        .iter()
        .filter(|field| field.name() != "__primary_key")
        .map(|field| field.name().clone())
        .collect();
    let mut stream = reader.read(SamplesReadRequest {
        projection,
        ..Default::default()
    })?;
    let mut rows = 0;
    let mut blocks = 0;
    let mut hash = std::hash::DefaultHasher::new();
    while let Some(batch) = stream.try_next().await? {
        rows += batch.num_rows() as u64;
        blocks += 1;
        if verify {
            batch.key().bytes().hash(&mut hash);
            for array in batch.columns() {
                fingerprint(&array.to_data(), &mut hash);
            }
        }
        std::hint::black_box(batch);
    }
    assert_eq!(rows, expected_rows);
    Ok((rows, blocks, hash.finish()))
}
