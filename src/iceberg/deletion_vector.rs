//! Deletion vectors (format v3): the deleted row positions of one data
//! file, as a blob in a Puffin file.
//!
//! The blob is a big-endian length, the magic bytes `D1 D3 39 64`, a 64-bit
//! Roaring bitmap in its portable form, and a big-endian CRC-32 of the
//! magic and bitmap.

use datafusion::common::{Result, exec_datafusion_err};
use roaring::RoaringTreemap;

const MAGIC: [u8; 4] = [0xD1, 0xD3, 0x39, 0x64];

/// The row positions a deletion-vector blob deletes, in order.
pub fn positions(blob: &[u8]) -> Result<Vec<u64>> {
    let invalid = |why: &str| exec_datafusion_err!("invalid Iceberg deletion vector: {why}");
    let (length, rest) = blob
        .split_first_chunk::<4>()
        .ok_or_else(|| invalid("too short"))?;
    let length = u32::from_be_bytes(*length) as usize;
    // The length covers the magic and the bitmap; the CRC follows.
    if length < MAGIC.len() || rest.len() < length {
        return Err(invalid("length past the blob"));
    }
    let (magic, bitmap) = rest[..length].split_at(MAGIC.len());
    if magic != MAGIC {
        return Err(invalid("wrong magic bytes"));
    }
    let bitmap =
        RoaringTreemap::deserialize_from(bitmap).map_err(|error| invalid(&error.to_string()))?;
    Ok(bitmap.iter().collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn blob(positions: &[u64]) -> Vec<u8> {
        let bitmap: RoaringTreemap = positions.iter().copied().collect();
        let mut body = MAGIC.to_vec();
        bitmap.serialize_into(&mut body).unwrap();
        let mut blob = (body.len() as u32).to_be_bytes().to_vec();
        blob.extend_from_slice(&body);
        // The CRC, which is not checked.
        blob.extend_from_slice(&[0; 4]);
        blob
    }

    #[test]
    fn reads_the_positions_of_a_vector() {
        let deleted = [0, 7, 8, 1 << 33];
        assert_eq!(positions(&blob(&deleted)).unwrap(), deleted);
    }

    #[test]
    fn rejects_blobs_that_are_not_vectors() {
        assert!(positions(&[0, 0, 0, 9, 1, 2]).is_err());
        let mut wrong = blob(&[1]);
        wrong[4] = 0;
        assert!(positions(&wrong).is_err());
    }
}
