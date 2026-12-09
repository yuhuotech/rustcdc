//! Pure-Rust Microsoft SQL Server `hierarchyid` binary decoder.
//!
//! Decodes the compact bit-packed representation of `Microsoft.SqlServer.Types.SqlHierarchy`
//! (both positive and negative node ordinals, multi-level paths, and dotted sub-nodes)
//! into canonical slash-delimited string paths such as `"/"`, `"/1/2/3/"`, or `"/1.2/-1/"`.

use anyhow::{anyhow, Result};

struct BitReader<'a> {
    bytes: &'a [u8],
    bit_pos: usize,
}

impl<'a> BitReader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, bit_pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.bytes.len().saturating_mul(8).saturating_sub(self.bit_pos)
    }

    fn read(&mut self, num_bits: usize) -> Result<u64> {
        let v = self.peek(num_bits)?;
        self.bit_pos += num_bits;
        Ok(v)
    }

    fn peek(&self, num_bits: usize) -> Result<u64> {
        if num_bits == 0 {
            return Ok(0);
        }
        if num_bits > 63 {
            return Err(anyhow!("hierarchyid peek bit count > 63: {}", num_bits));
        }
        if num_bits > self.remaining() {
            return Err(anyhow!(
                "hierarchyid unexpected EOF: requested {} bits, remaining {}",
                num_bits,
                self.remaining()
            ));
        }
        let cur_byte = self.bit_pos / 8;
        let end_byte = (self.bit_pos + num_bits - 1) / 8;
        if cur_byte == end_byte {
            let offset = (8 - (self.bit_pos % 8)) - num_bits;
            let mask = (0xFFu8 >> (8 - num_bits)) << offset;
            return Ok(((self.bytes[cur_byte] & mask) >> offset) as u64);
        }

        let mut result = 0u64;
        let start_offset = self.bit_pos % 8;
        let first_complete = if start_offset == 0 {
            cur_byte
        } else {
            cur_byte + 1
        };
        let end_offset = (self.bit_pos + num_bits) % 8;
        let last_complete = if end_offset == 0 {
            end_byte + 1
        } else {
            end_byte
        };

        if start_offset > 0 {
            let start_mask = 0xFFu8 >> start_offset;
            result = (self.bytes[cur_byte] & start_mask) as u64;
        }
        for b in &self.bytes[first_complete..last_complete] {
            result = (result << 8) | (*b as u64);
        }
        if end_offset > 0 {
            let end_mask = (0xFFu8 >> (8 - end_offset)) << (8 - end_offset);
            let tail = ((self.bytes[end_byte] & end_mask) >> (8 - end_offset)) as u64;
            result = (result << end_offset) | tail;
        }
        Ok(result)
    }
}

struct BitPattern {
    min_value: i64,
    bit_length: usize,
    pattern_mask: u64,
    prefix_ones: u64,
    prefix_bit_length: usize,
}

impl BitPattern {
    const fn new(min_value: i64, pattern: &'static str) -> Self {
        let bytes = pattern.as_bytes();
        let bit_length = bytes.len();
        let mut pattern_mask = 0u64;
        let mut i = 0;
        while i < bit_length {
            pattern_mask = (pattern_mask << 1) | if bytes[i] == b'x' { 1 } else { 0 };
            i += 1;
        }
        let mut prefix_bit_length = bit_length;
        let mut j = 0;
        while j < bit_length {
            if bytes[j] == b'x' {
                prefix_bit_length = j;
                break;
            }
            j += 1;
        }
        let mut prefix_ones = 0u64;
        let mut k = 0;
        while k < prefix_bit_length {
            prefix_ones = (prefix_ones << 1) | if bytes[k] == b'1' { 1 } else { 0 };
            k += 1;
        }
        Self {
            min_value,
            bit_length,
            pattern_mask,
            prefix_ones,
            prefix_bit_length,
        }
    }

    fn decode(&self, encoded: u64) -> (i64, bool) {
        let decoded = compress_bits(encoded, self.pattern_mask) as i64;
        let is_last = (encoded & 1) == 1;
        let val = (if is_last { decoded } else { decoded - 1 }) + self.min_value;
        (val, is_last)
    }
}

fn compress_bits(mut value: u64, mut mask: u64) -> u64 {
    let mut out = 0u64;
    let mut shift = 0u32;
    while mask != 0 {
        if (mask & 1) != 0 {
            out |= (value & 1) << shift;
            shift += 1;
        }
        value >>= 1;
        mask >>= 1;
    }
    out
}

const POSITIVE_PATTERNS: &[BitPattern] = &[
    BitPattern::new(0, "01xx1"),
    BitPattern::new(4, "100xx1"),
    BitPattern::new(8, "101xxx1"),
    BitPattern::new(16, "110xx0x1xxx1"),
    BitPattern::new(80, "1110xxx0xxx0x1xxx1"),
    BitPattern::new(1104, "11110xxxxx0xxx0x1xxx1"),
    BitPattern::new(5200, "111110xxxxxxxxxxxxxxxxxxx0xxxxxx0xxx0x1xxx1"),
    BitPattern::new(
        4_294_972_496,
        "111111xxxxxxxxxxxxxx0xxxxxxxxxxxxxxxxxxxxx0xxxxxx0xxx0x1xxx1",
    ),
];

const NEGATIVE_PATTERNS: &[BitPattern] = &[
    BitPattern::new(-8, "00111xxx1"),
    BitPattern::new(-72, "0010xx0x1xxx1"),
    BitPattern::new(-4168, "000110xxxxx0xxx0x1xxx1"),
    BitPattern::new(-4_294_971_464, "000101xxxxxxxxxxxxxxxxxxx0xxxxxx0xxx0x1xxx1"),
    BitPattern::new(
        -281_479_271_682_120,
        "000100xxxxxxxxxxxxxx0xxxxxxxxxxxxxxxxxxxxx0xxxxxx0xxx0x1xxx1",
    ),
];

fn match_pattern(reader: &BitReader<'_>) -> Result<Option<&'static BitPattern>> {
    let remaining = reader.remaining();
    if remaining == 0 {
        return Ok(None);
    }
    if remaining < 8 && reader.peek(remaining)? == 0 {
        return Ok(None);
    }
    let table = if (reader.peek(2)? & 0x3) == 0 {
        NEGATIVE_PATTERNS
    } else {
        POSITIVE_PATTERNS
    };
    for pat in table {
        if pat.bit_length > remaining {
            break;
        }
        if pat.prefix_bit_length > remaining {
            continue;
        }
        if pat.prefix_ones == reader.peek(pat.prefix_bit_length)? {
            return Ok(Some(pat));
        }
    }
    Err(anyhow!("unrecognized SQL Server hierarchyid bit prefix"))
}

/// Decodes SQL Server `hierarchyid` binary bytes to canonical path string (e.g. `"/1/2/"`).
pub fn decode_hierarchyid(bytes: &[u8]) -> Result<String> {
    if bytes.is_empty() {
        return Ok("/".to_string());
    }
    let mut reader = BitReader::new(bytes);
    let mut levels: Vec<Vec<i64>> = Vec::new();
    'outer: loop {
        let mut step = Vec::new();
        loop {
            let Some(pat) = match_pattern(&reader)? else {
                break 'outer;
            };
            let encoded = reader.read(pat.bit_length)?;
            let (val, is_last) = pat.decode(encoded);
            step.push(val);
            if is_last {
                break;
            }
        }
        levels.push(step);
    }
    if levels.is_empty() {
        return Ok("/".to_string());
    }
    let mut out = String::new();
    for step in &levels {
        out.push('/');
        for (i, v) in step.iter().enumerate() {
            if i > 0 {
                out.push('.');
            }
            out.push_str(&v.to_string());
        }
    }
    out.push('/');
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_root_positive_multilevel_and_negative_hierarchyids() {
        // Root `/` = empty bytes
        assert_eq!(decode_hierarchyid(&[]).unwrap(), "/");
        // `/1/` => 01 01 1 + 000 = 0x58
        assert_eq!(decode_hierarchyid(&[0x58]).unwrap(), "/1/");
        // `/1/1/` => 01011 01011 + 000000 = 0x5A, 0xC0
        assert_eq!(decode_hierarchyid(&[0x5A, 0xC0]).unwrap(), "/1/1/");
        // `/1/2/3/` => 01011 01101 01111 0 = 0x5B, 0x5E
        assert_eq!(decode_hierarchyid(&[0x5B, 0x5E]).unwrap(), "/1/2/3/");
        // `/1.2/` => node 1 (not last: 01100 => value 1+1-1=1, last=0), node 2 (last: 01101)
        // 01100 01101 000000 = 0x63, 0x40
        assert_eq!(decode_hierarchyid(&[0x63, 0x40]).unwrap(), "/1.2/");
        // `/-1/` => 00111 111 1 + 0000000 = 0x3F, 0x80
        assert_eq!(decode_hierarchyid(&[0x3F, 0x80]).unwrap(), "/-1/");
    }
}
