//! Which partition a key goes to.
//!
//! The sink decides this itself and gives every record its partition, so that the answer
//! does not depend on the client library or its settings: the changes of one row have to
//! stay in one partition for as long as the topic lives.
//!
//! The rule is the one of Kafka's own Java client for a record with a key
//! (`murmur2(key) & 0x7fffffff) % partitions`), so a producer that uses that client's
//! default sends the same key bytes to the same partition.

/// Kafka's variant of MurmurHash2 (32 bits, seed 0x9747b28c).
fn murmur2(data: &[u8]) -> u32 {
    const M: u32 = 0x5bd1_e995;
    let mut h: u32 = 0x9747_b28c ^ data.len() as u32;
    let (chunks, rest) = data.as_chunks::<4>();
    for chunk in chunks {
        let mut k = u32::from_le_bytes(*chunk);
        k = k.wrapping_mul(M);
        k ^= k >> 24;
        k = k.wrapping_mul(M);
        h = h.wrapping_mul(M);
        h ^= k;
    }
    if !rest.is_empty() {
        for (i, byte) in rest.iter().enumerate().rev() {
            h ^= u32::from(*byte) << (8 * i);
        }
        h = h.wrapping_mul(M);
    }
    h ^= h >> 13;
    h = h.wrapping_mul(M);
    h ^= h >> 15;
    h
}

/// The partition of a record with this key in a topic of `partitions` partitions.
pub fn partition_of(key: &[u8], partitions: i32) -> i32 {
    ((murmur2(key) & 0x7fff_ffff) % partitions.max(1) as u32) as i32
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The values of the test of Kafka's Java client (`UtilsTest.testMurmur2`).
    #[test]
    fn the_hash_is_the_one_of_the_java_client() {
        let cases: [(&[u8], i32); 6] = [
            (b"21", -973_932_308),
            (b"foobar", -790_332_482),
            (b"a-little-bit-long-string", -985_981_536),
            (b"a-little-bit-longer-string", -1_486_304_829),
            (
                b"lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8",
                -58_897_971,
            ),
            (b"abc", 479_470_107),
        ];
        for (data, hash) in cases {
            assert_eq!(
                murmur2(data) as i32,
                hash,
                "{:?}",
                String::from_utf8_lossy(data)
            );
        }
    }

    #[test]
    fn a_key_has_one_partition() {
        let key = br#"{"line":1,"order_id":5}"#;
        for partitions in [1, 3, 12] {
            let partition = partition_of(key, partitions);
            assert!((0..partitions).contains(&partition));
            assert_eq!(partition, partition_of(key, partitions));
        }
        assert_eq!(partition_of(key, 1), 0);
        // Keys spread: 1,000 keys leave no partition of 12 empty.
        let mut used = [false; 12];
        for id in 0..1000 {
            used[partition_of(format!("{{\"id\":{id}}}").as_bytes(), 12) as usize] = true;
        }
        assert!(used.iter().all(|used| *used));
    }
}
