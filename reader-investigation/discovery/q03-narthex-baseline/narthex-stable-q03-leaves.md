| Profile | Category | Symbol | Share of CPU samples |
|---|---|---|---:|
| Q03 | Other Narthex scan | `<mito2::series_index::samples::reader::SamplesReader as mito2::series_index::format::SamplesFormatReader>::read::{closure#9}` | 4.37% |
| Q03 | Direct raw cursor merge and dedup | `<async_stream::async_stream::AsyncStream<core::result::Result<datatypes::series::raw::RawSeriesChunk, mito2::error::Error>, mito2::read::flat_merge::raw_output::merge_raw_float::{closure#0}> as futures_core::stream::Stream>::poll_next` | 4.26% |
| Q03 | Other Narthex scan | `mito2::series_index::samples::reader::read_block::{closure#0}` | 4.23% |
| Q03 | Other Narthex scan | `mito2::series_index::columnar::codec::checksum` | 1.78% |
| Q03 | Other Narthex scan | `<std::hash::random::RandomState as core::hash::BuildHasher>::hash_one::<&usize>` | 1.38% |
| Q03 | Other Narthex scan | `<core::hash::sip::Hasher<core::hash::sip::Sip13Rounds> as core::hash::Hasher>::write` | 0.89% |
| Q03 | Other Narthex scan | `malloc` | 0.78% |
| Q03 | Other Narthex scan | `<std::hash::random::RandomState as core::hash::BuildHasher>::hash_one::<&(u64, u32)>` | 0.67% |
| Q03 | Mito merge | `<mito2::read::series_scan::prepared::ColumnarPreparedSource>::read_output::{closure#3}::{closure#3}` | 0.60% |
| Q03 | Mito merge | `mito2::read::flat_merge::raw_output::advance::{closure#0}` | 0.57% |
| Q03 | Other Narthex scan | `<hashbrown::map::HashMap<u64, bytes::bytes::Bytes, std::hash::random::RandomState>>::insert` | 0.57% |
| Q03 | Other Narthex scan | `<mito2::metrics::ColumnarReadMetrics>::timer` | 0.57% |
| Q03 | Direct raw cursor merge and dedup | `do_rallocx` | 0.53% |
| Q03 | Other Narthex scan | `<arrow_array::record_batch::RecordBatch>::try_new_impl` | 0.53% |
| Q03 | Other Narthex scan | `mito2::series_index::samples::reader::load_column_chunk` | 0.53% |
| Q03 | Direct raw cursor merge and dedup | `_rjem_je_malloc_dispatch_ralloc` | 0.50% |
| Q03 | Other Narthex scan | `<alloc::collections::btree::map::BTreeMap<&str, core::time::Duration>>::entry` | 0.50% |
| Q03 | Mito merge | `<alloc::collections::binary_heap::BinaryHeap<mito2::read::flat_merge::GenericNode<core::pin::Pin<alloc::boxed::Box<dyn futures_core::stream::Stream<Item = core::result::Result<mito2::read::flat_merge::raw_output::RawInput, mito2::error::Error>> + core::marker::Send>>>>>::pop` | 0.46% |
| Q03 | Other Narthex scan | `<core::iter::adapters::filter::Filter<core::slice::iter::Iter<mito2::series_index::samples::metadata::Column>, mito2::series_index::samples::reader::read_block::{closure#0}::{closure#3}> as core::iter::traits::iterator::Iterator>::next` | 0.46% |
| Q03 | Mito merge | `<winner_tree::WinnerTree<mito2::read::flat_merge::GenericNode<core::pin::Pin<alloc::boxed::Box<dyn futures_core::stream::Stream<Item = core::result::Result<mito2::read::flat_merge::raw_output::RawInput, mito2::error::Error>> + core::marker::Send>>>>>::replay` | 0.39% |
| Q03 | Mito merge | `<mito2::read::flat_merge::RowCursor as core::cmp::Ord>::cmp` | 0.39% |
| Q03 | Other Narthex scan | `<hashbrown::raw::RawTable<(u64, bytes::bytes::Bytes)>>::reserve_rehash::<hashbrown::map::make_hasher<u64, bytes::bytes::Bytes, std::hash::random::RandomState>::{closure#0}>` | 0.39% |
| Q03 | Direct raw cursor merge and dedup | `_rjem_je_arena_ralloc_no_move` | 0.36% |
| Q03 | Other Narthex scan | `<arrow_buffer::buffer::scalar::ScalarBuffer<u64>>::new` | 0.32% |
