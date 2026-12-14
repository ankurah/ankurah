use crate::Error;

pub(crate) const HEADER: &[u8; 8] = b"ANKENV\0\x01";
pub(crate) const DICTIONARY: u8 = 1;
pub(crate) const WRITE: u8 = 2;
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
    if payload.len() > limits.frame_bytes {
        return Err(Error::Limit("frame bytes"));
    }
    let len = u32::try_from(payload.len()).map_err(|_| Error::Limit("frame bytes"))?;
    let mut frame = Vec::with_capacity(5 + payload.len());
    frame.push(tag);
    frame.extend_from_slice(&len.to_be_bytes());
    frame.extend_from_slice(payload);
    Ok(frame)
}
pub(crate) fn count(value: usize) -> Result<[u8; 4], Error> {
    Ok(u32::try_from(value).map_err(|_| Error::Limit("record elements"))?.to_be_bytes())
}
pub(crate) fn sized(out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), Error> {
    out.extend_from_slice(&count(bytes.len())?);
    out.extend_from_slice(bytes);
    Ok(())
}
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
    pub(crate) fn sized(&mut self) -> Result<&'a [u8], Error> {
        let len = self.u32()? as usize;
        self.take(len)
    }
    pub(crate) fn remaining(&self) -> usize { self.bytes.len() - self.at }
    pub(crate) fn end(&self) -> Result<(), Error> {
        if self.remaining() == 0 {
            Ok(())
        } else {
            Err(Error::Invalid("trailing record bytes"))
        }
    }
}
