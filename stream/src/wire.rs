use crate::Error;

pub(crate) const HEADER: &[u8; 8] = b"ANKENV\0\x02";
// Different magic prevents a signed reader from exposing even the first
// unsigned write. The caller selects the profile before reading the header.
pub(crate) const UNSIGNED_HEADER: &[u8; 8] = b"ANKENU\0\x02";
pub(crate) const UNSIGNED_TRAILER_LEN: u64 = (2 * 5 + END_LEN) as u64;
pub(crate) const DICTIONARY: u8 = 1;
pub(crate) const WRITE: u8 = 2;
pub(crate) const REPEAT: u8 = 3;
pub(crate) const END: u8 = 4;
pub(crate) const ENTRY_POINT: u8 = 5;
pub(crate) const STREAM_ID: u8 = 6;
pub(crate) const SIGNATURE: u8 = 128;
pub(crate) const TERMINATOR: u8 = 255;

pub(crate) const END_LEN: usize = 24;
pub(crate) const SIGNATURE_LEN: usize = 146;
// Three frame headers, End, one signature and the empty terminator.
pub(crate) const TRAILER_LEN: u64 = (3 * 5 + END_LEN + SIGNATURE_LEN) as u64;

/// Limits apply to the entire stream as well as each allocation-sized frame.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub frame_bytes: usize,
    pub total_bytes: u64,
    pub definitions: usize,
    /// Maximum entity writes, counting repeated writes to the same target.
    pub entities: usize,
    pub components: usize,
    pub properties: usize,
    pub signatures: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            frame_bytes: 16 * 1024 * 1024,
            total_bytes: 256 * 1024 * 1024,
            definitions: 100_000,
            entities: 100_000,
            components: 1_000_000,
            properties: 1_000_000,
            signatures: 1024,
        }
    }
}
pub(crate) fn frame(tag: u8, payload: &[u8], limits: &Limits) -> Result<Vec<u8>, Error> {
    let mut frame = frame_header(tag, payload.len(), limits)?;
    frame.extend_from_slice(payload);
    Ok(frame)
}

/// Reserve the complete frame so a large write can be encoded directly after its header.
pub(crate) fn frame_header(tag: u8, payload_len: usize, limits: &Limits) -> Result<Vec<u8>, Error> {
    if payload_len > limits.frame_bytes {
        return Err(Error::Limit("frame bytes"));
    }
    let len = u32::try_from(payload_len).map_err(|_| Error::Limit("frame bytes"))?;
    let mut frame = Vec::with_capacity(5usize.checked_add(payload_len).ok_or(Error::Limit("frame bytes"))?);
    frame.push(tag);
    frame.extend_from_slice(&len.to_be_bytes());
    Ok(frame)
}
/// Unsigned LEB128 for counts, dictionary indexes and value lengths.
/// Outer frame lengths and targets stay fixed-width.
pub(crate) fn compact(out: &mut Vec<u8>, mut value: u32) {
    while value >= 128 {
        out.push((value as u8) | 128);
        value >>= 7;
    }
    out.push(value as u8);
}

pub(crate) fn compact_len(value: u32) -> usize { ((u32::BITS - (value | 1).leading_zeros()).div_ceil(7)) as usize }

pub(crate) struct Input<'a> {
    bytes: &'a [u8],
    at: usize,
}
impl<'a> Input<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self { Self { bytes, at: 0 } }
    pub(crate) fn take(&mut self, len: usize) -> Result<&'a [u8], Error> {
        let end = self.at.checked_add(len).ok_or(Error::Invalid("length overflow"))?;
        let bytes = self.bytes.get(self.at..end).ok_or(Error::Invalid("short record"))?;
        self.at = end;
        Ok(bytes)
    }
    pub(crate) fn array<const N: usize>(&mut self) -> Result<[u8; N], Error> { Ok(self.take(N)?.try_into().expect("exact width")) }
    pub(crate) fn u8(&mut self) -> Result<u8, Error> { Ok(self.array::<1>()?[0]) }
    pub(crate) fn flag(&mut self) -> Result<bool, Error> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(Error::Invalid("boolean flag")),
        }
    }
    pub(crate) fn u32(&mut self) -> Result<u32, Error> { Ok(u32::from_be_bytes(self.array()?)) }
    pub(crate) fn u64(&mut self) -> Result<u64, Error> { Ok(u64::from_be_bytes(self.array()?)) }
    pub(crate) fn compact(&mut self) -> Result<u32, Error> {
        let mut value = 0;
        for shift in (0..=28).step_by(7) {
            let b = self.u8()?;
            if (shift == 28 && b > 15) || (shift != 0 && b == 0) {
                return Err(Error::Invalid("invalid compact integer"));
            }
            value |= u32::from(b & 127) << shift;
            if b < 128 {
                return Ok(value);
            }
        }
        unreachable!("the fifth byte was checked above")
    }
    pub(crate) fn len(&self) -> usize { self.bytes.len() }
    pub(crate) fn remaining(&self) -> usize { self.bytes.len() - self.at }
    pub(crate) fn end(&self) -> Result<(), Error> {
        if self.remaining() == 0 {
            Ok(())
        } else {
            Err(Error::Invalid("trailing record bytes"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_integers_use_the_shortest_encoding() {
        for n in [0, 1, 127, 128, 16_383, 16_384, (1 << 21) - 1, 1 << 21, (1 << 28) - 1, 1 << 28, u32::MAX] {
            let mut bytes = vec![];
            compact(&mut bytes, n);
            assert_eq!(bytes.len(), compact_len(n));
            let mut input = Input::new(&bytes);
            assert_eq!(input.compact().unwrap(), n);
            input.end().unwrap();
            for cut in 0..bytes.len() {
                assert!(Input::new(&bytes[..cut]).compact().is_err());
            }
        }
        for bytes in [&[128, 0][..], &[129, 128, 0], &[255, 255, 255, 255, 16], &[128, 128, 128, 128, 128, 1]] {
            assert!(Input::new(bytes).compact().is_err());
        }
    }
}
