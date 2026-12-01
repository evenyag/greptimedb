| Profile | Category | Symbol | Share of CPU samples |
|---|---|---|---:|
| Q05 | Direct raw cursor merge and dedup | `<async_stream::async_stream::AsyncStream<core::result::Result<datatypes::series::raw::RawSeriesChunk, mito2::error::Error>, mito2::read::flat_merge::raw_output::merge_raw_float::{closure#0}> as futures_core::stream::Stream>::poll_next` | 5.88% |
| Q05 | Other Narthex scan | `<mito2::series_index::samples::reader::SamplesReader as mito2::series_index::format::SamplesFormatReader>::read::{closure#9}` | 3.36% |
| Q05 | Other Narthex scan | `mito2::series_index::samples::reader::read_block::{closure#0}` | 3.11% |
| Q05 | Other Narthex scan | `<std::hash::random::RandomState as core::hash::BuildHasher>::hash_one::<&u64>` | 1.11% |
| Q05 | Mito merge | `<async_stream::async_stream::AsyncStream<core::result::Result<mito2::read::flat_merge::raw_output::RawInput, mito2::error::Error>, <mito2::read::series_scan::prepared::ColumnarPreparedSource>::read_output::{closure#3}::{closure#3}> as futures_core::stream::Stream>::poll_next` | 1.06% |
| Q05 | Other Narthex scan | `mito2::series_index::columnar::codec::checksum` | 0.69% |
| Q05 | Other Narthex scan | `<core::hash::sip::Hasher<core::hash::sip::Sip13Rounds> as core::hash::Hasher>::write` | 0.62% |
| Q05 | Other Narthex scan | `<arrow_array::record_batch::RecordBatch>::try_new_impl` | 0.52% |
| Q05 | Direct raw cursor merge and dedup | `do_rallocx` | 0.49% |
| Q05 | Other Narthex scan | `<hashbrown::map::HashMap<u64, bytes::bytes::Bytes, std::hash::random::RandomState>>::insert` | 0.49% |
| Q05 | Other Narthex scan | `<core::iter::adapters::filter::Filter<core::slice::iter::Iter<mito2::series_index::samples::metadata::Column>, mito2::series_index::samples::reader::read_block::{closure#0}::{closure#3}> as core::iter::traits::iterator::Iterator>::next` | 0.49% |
| Q05 | Other Narthex scan | `<hashbrown::raw::RawTable<(u64, bytes::bytes::Bytes)>>::reserve_rehash::<hashbrown::map::make_hasher<u64, bytes::bytes::Bytes, std::hash::random::RandomState>::{closure#0}>` | 0.47% |
| Q05 | Mito merge | `<mito2::read::flat_merge::MergeAlgo<mito2::read::flat_merge::GenericNode<core::pin::Pin<alloc::boxed::Box<dyn futures_core::stream::Stream<Item = core::result::Result<mito2::read::flat_merge::raw_output::RawInput, mito2::error::Error>> + core::marker::Send>>>>>::refill_hot` | 0.42% |
| Q05 | Mito merge | `<mito2::read::flat_merge::RowCursor as core::cmp::Ord>::cmp` | 0.42% |
| Q05 | Mito merge | `mito2::read::flat_merge::raw_output::advance::{closure#0}` | 0.35% |
| Q05 | Direct raw cursor merge and dedup | `_rjem_je_malloc_dispatch_ralloc` | 0.35% |
| Q05 | Other Narthex scan | `mito2::series_index::samples::reader::load_column_chunk` | 0.35% |
| Q05 | Other Narthex scan | `malloc` | 0.32% |
| Q11 | Direct raw cursor merge and dedup | `<async_stream::async_stream::AsyncStream<core::result::Result<datatypes::series::raw::RawSeriesChunk, mito2::error::Error>, mito2::read::flat_merge::raw_output::merge_raw_float::{closure#0}> as futures_core::stream::Stream>::poll_next` | 5.62% |
| Q11 | Other Narthex scan | `<mito2::series_index::samples::reader::SamplesReader as mito2::series_index::format::SamplesFormatReader>::read::{closure#9}` | 3.14% |
| Q11 | Other Narthex scan | `mito2::series_index::samples::reader::read_block::{closure#0}` | 2.91% |
| Q11 | Other Narthex scan | `<std::hash::random::RandomState as core::hash::BuildHasher>::hash_one::<&u64>` | 0.95% |
| Q11 | Mito merge | `<async_stream::async_stream::AsyncStream<core::result::Result<mito2::read::flat_merge::raw_output::RawInput, mito2::error::Error>, <mito2::read::series_scan::prepared::ColumnarPreparedSource>::read_output::{closure#3}::{closure#3}> as futures_core::stream::Stream>::poll_next` | 0.88% |
| Q11 | Other Narthex scan | `<core::hash::sip::Hasher<core::hash::sip::Sip13Rounds> as core::hash::Hasher>::write` | 0.85% |
| Q11 | Other Narthex scan | `mito2::series_index::columnar::codec::checksum` | 0.75% |
| Q11 | Direct raw cursor merge and dedup | `do_rallocx` | 0.65% |
| Q11 | Other Narthex scan | `<core::iter::adapters::filter::Filter<core::slice::iter::Iter<mito2::series_index::samples::metadata::Column>, mito2::series_index::samples::reader::read_block::{closure#0}::{closure#3}> as core::iter::traits::iterator::Iterator>::next` | 0.58% |
| Q11 | Other Narthex scan | `<std::hash::random::RandomState as core::hash::BuildHasher>::hash_one::<&(u64, u32)>` | 0.50% |
| Q11 | Mito merge | `mito2::read::flat_merge::raw_output::advance::{closure#0}` | 0.45% |
| Q11 | Other Narthex scan | `mito2::series_index::samples::reader::decode_block_key` | 0.43% |
| Q11 | Other Narthex scan | `mito2::series_index::samples::reader::load_column_chunk` | 0.43% |
| Q11 | Mito merge | `<mito2::read::flat_merge::GenericNode<core::pin::Pin<alloc::boxed::Box<dyn futures_core::stream::Stream<Item = core::result::Result<arrow_array::record_batch::RecordBatch, mito2::error::Error>> + core::marker::Send>>> as mito2::read::flat_merge::NodeCmp>::is_behind` | 0.38% |
| Q11 | Other Narthex scan | `<hashbrown::map::HashMap<u64, bytes::bytes::Bytes, std::hash::random::RandomState>>::insert` | 0.38% |
| Q11 | Direct raw cursor merge and dedup | `<alloc::sync::Arc<dyn arrow_array::array::Array>>::drop_slow` | 0.35% |
| Q11 | Other Narthex scan | `<arrow_array::record_batch::RecordBatch>::try_new_impl` | 0.35% |
| Q11 | Other Narthex scan | `malloc` | 0.35% |
| Q11 | Other Narthex scan | `<hashbrown::raw::RawTable<(u64, bytes::bytes::Bytes)>>::reserve_rehash::<hashbrown::map::make_hasher<u64, bytes::bytes::Bytes, std::hash::random::RandomState>::{closure#0}>` | 0.33% |
| Q11 | Mito merge | `<mito2::read::flat_merge::RowCursor as core::cmp::Ord>::cmp` | 0.30% |
