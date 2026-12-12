use crc32fast::Hasher;

#[inline]
pub fn crc32(data: &[u8]) -> u32 {
    crc32fast::hash(data)
}

#[inline]
pub fn crc32_parts(parts: &[&[u8]]) -> u32 {
    let mut hasher = Hasher::new();
    for part in parts {
        hasher.update(part);
    }
    hasher.finalize()
}

#[cfg(test)]
mod tests {
    use super::{crc32, crc32_parts};

    #[test]
    fn multipart_crc_matches_contiguous() {
        assert_eq!(crc32(b"rustmq-segment"), crc32_parts(&[b"rustmq", b"-", b"segment"]));
    }
}
