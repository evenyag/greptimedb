// Copyright 2023 Greptime Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Independently decodable pages for the logical sample key area.

use std::ops::Range;

use crate::error::Result;
use crate::series_index::samples::codec::{Cursor, checksum, put_u32, put_u64};
use crate::series_index::samples::{invalid, require};

const PAGE_BYTES: usize = 64 * 1024;
const ENTRY_BYTES: usize = 12;
const MAGIC: &[u8; 8] = b"NARTKEY2";
pub(super) const HEADER_BYTES: u64 = 24;

#[derive(Debug)]
pub(super) struct KeyPages {
    pub(super) logical_bytes: u64,
    pages: Vec<KeyPage>,
}

#[derive(Debug)]
pub(super) struct KeyPage {
    pub(super) physical: Range<u64>,
    pub(super) decoded_bytes: usize,
    checksum: u64,
}

impl KeyPages {
    /// Reads the fixed section first so a region-backed reader can fetch the directory
    /// without reading any of the compressed key frames.
    pub(super) fn read_header(header: &[u8], physical_bytes: u64) -> Result<(u64, usize, u64)> {
        let mut cursor = Cursor::new(header);
        require(cursor.take(8)? == MAGIC, "invalid sample key page magic")?;
        let logical_bytes = cursor.u64()?;
        let directory_checksum = cursor.u64()?;
        cursor.end()?;
        // Every page occupies at least one stored byte as well as a directory entry.
        let count = logical_bytes.div_ceil(PAGE_BYTES as u64);
        let directory_bytes = count
            .checked_mul(ENTRY_BYTES as u64)
            .filter(|size| {
                count != 0
                    && *size <= 8 * 1024 * 1024
                    && HEADER_BYTES
                        .checked_add(*size)
                        .and_then(|prefix| prefix.checked_add(count))
                        .is_some_and(|minimum| minimum <= physical_bytes)
            })
            .ok_or_else(|| invalid("invalid sample key page directory size"))?;
        let directory_bytes = usize::try_from(directory_bytes)
            .map_err(|_| invalid("sample key page directory exceeds platform size"))?;
        Ok((logical_bytes, directory_bytes, directory_checksum))
    }

    pub(super) fn decode_directory(
        logical_bytes: u64,
        directory_checksum: u64,
        bytes: &[u8],
        physical: Range<u64>,
    ) -> Result<Self> {
        require(
            checksum(bytes) == directory_checksum,
            "sample key page directory checksum mismatch",
        )?;
        let count = logical_bytes.div_ceil(PAGE_BYTES as u64);
        require(
            count.checked_mul(ENTRY_BYTES as u64) == Some(bytes.len() as u64),
            "sample key page directory length mismatch",
        )?;
        let mut cursor = Cursor::new(bytes);
        let mut offset = physical.start + HEADER_BYTES + bytes.len() as u64;
        let mut remaining = logical_bytes;
        let mut pages = Vec::with_capacity(bytes.len() / ENTRY_BYTES);
        for _ in 0..count {
            let stored_bytes = cursor.u32()? as u64;
            let checksum = cursor.u64()?;
            let decoded_bytes = remaining.min(PAGE_BYTES as u64);
            require(
                stored_bytes != 0 && stored_bytes <= decoded_bytes,
                "invalid stored sample key page size",
            )?;
            let end = offset
                .checked_add(stored_bytes)
                .filter(|end| *end <= physical.end)
                .ok_or_else(|| invalid("sample key page exceeds its area"))?;
            pages.push(KeyPage {
                physical: offset..end,
                decoded_bytes: decoded_bytes as usize,
                checksum,
            });
            offset = end;
            remaining -= decoded_bytes;
        }
        require(
            offset == physical.end,
            "trailing bytes in sample key page area",
        )?;
        cursor.end()?;
        Ok(Self {
            logical_bytes,
            pages,
        })
    }

    pub(super) fn page(&self, index: usize) -> Result<&KeyPage> {
        self.pages
            .get(index)
            .ok_or_else(|| invalid("sample key page index outside directory"))
    }

    pub(super) fn page_position(offset: u64) -> (usize, usize) {
        (
            (offset / PAGE_BYTES as u64) as usize,
            (offset % PAGE_BYTES as u64) as usize,
        )
    }
}

impl KeyPage {
    pub(super) fn decode(&self, bytes: &[u8]) -> Result<Vec<u8>> {
        require(
            bytes.len() as u64 == self.physical.end - self.physical.start
                && checksum(bytes) == self.checksum,
            "sample key page length or checksum mismatch",
        )?;
        if bytes.len() == self.decoded_bytes {
            return Ok(bytes.to_vec());
        }
        let result = zstd::bulk::decompress(bytes, self.decoded_bytes)
            .map_err(|error| invalid(format!("sample key page decompression: {error}")))?;
        require(
            result.len() == self.decoded_bytes,
            "sample key page decoded length mismatch",
        )?;
        Ok(result)
    }
}

pub(super) fn encode(keys: &[u8], compressor: &mut zstd::bulk::Compressor<'_>) -> Result<Vec<u8>> {
    require(!keys.is_empty(), "empty sample key area")?;
    let mut frames = Vec::new();
    let mut directory = Vec::with_capacity(keys.len().div_ceil(PAGE_BYTES) * ENTRY_BYTES);
    for page in keys.chunks(PAGE_BYTES) {
        let compressed = compressor
            .compress(page)
            .map_err(|error| invalid(format!("sample key page compression: {error}")))?;
        let stored = if compressed.len() < page.len() {
            compressed.as_slice()
        } else {
            page
        };
        put_u32(&mut directory, stored.len() as u32);
        put_u64(&mut directory, checksum(stored));
        frames.extend_from_slice(stored);
    }
    let mut output = Vec::with_capacity(HEADER_BYTES as usize + directory.len() + frames.len());
    output.extend_from_slice(MAGIC);
    put_u64(&mut output, keys.len() as u64);
    put_u64(&mut output, checksum(&directory));
    output.extend_from_slice(&directory);
    output.extend_from_slice(&frames);
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_pages_round_trip_and_reject_corruption() {
        let mut data = vec![b'a'; PAGE_BYTES * 2 + 17];
        data[PAGE_BYTES - 1..PAGE_BYTES + 1].copy_from_slice(b"bc");
        let mut compressor = zstd::bulk::Compressor::new(1).unwrap();
        let mut encoded = encode(&data, &mut compressor).unwrap();
        let (logical, directory_bytes, checksum) =
            KeyPages::read_header(&encoded[..HEADER_BYTES as usize], encoded.len() as u64).unwrap();
        assert_eq!(data.len() as u64, logical);
        let directory = HEADER_BYTES as usize..HEADER_BYTES as usize + directory_bytes;
        let pages = KeyPages::decode_directory(
            logical,
            checksum,
            &encoded[directory.clone()],
            0..encoded.len() as u64,
        )
        .unwrap();
        for (index, expected) in data.chunks(PAGE_BYTES).enumerate() {
            let page = pages.page(index).unwrap();
            let range = page.physical.start as usize..page.physical.end as usize;
            assert_eq!(expected, page.decode(&encoded[range.clone()]).unwrap());
            encoded[range.start] ^= 1;
            assert!(page.decode(&encoded[range]).is_err());
        }
        encoded[directory.start] ^= 1;
        assert!(
            KeyPages::decode_directory(
                logical,
                checksum,
                &encoded[directory],
                0..encoded.len() as u64,
            )
            .is_err()
        );
    }
}
