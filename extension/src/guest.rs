//! Experimental buffer ABI. The extension yields a capability slot and opaque
//! continuation to make a nested call. The host resumes it after validating both replies.
use crate::{wire::MAX_MESSAGE, EntityId, Error, Result};

pub const ABI: &str = "ankurah-extension/wasm32-buffer-v1";
pub const MAX_FRAME: usize = 3 * MAX_MESSAGE + 128;

pub struct Request<'a> {
    pub kind: EntityId,
    pub verb: EntityId,
    pub config: &'a [u8],
    pub input: &'a [u8],
    pub resume: Option<&'a [u8]>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Step {
    Return(Vec<u8>),
    Call { slot: u32, input: Vec<u8>, state: Vec<u8> },
}

fn take<'a>(bytes: &mut &'a [u8], len: usize) -> Result<&'a [u8]> {
    if len > MAX_MESSAGE {
        return Err(Error::Budget);
    }
    let (v, rest) = bytes.split_at_checked(len).ok_or(Error::Message("truncated call"))?;
    *bytes = rest;
    Ok(v)
}
fn word(bytes: &mut &[u8]) -> Result<u32> { Ok(u32::from_le_bytes(take(bytes, 4)?.try_into().unwrap())) }
fn block<'a>(bytes: &mut &'a [u8]) -> Result<&'a [u8]> {
    let len = word(bytes)?;
    take(bytes, len as usize)
}
fn append(bytes: &mut Vec<u8>, val: &[u8]) -> Result<()> {
    if val.len() > MAX_MESSAGE {
        return Err(Error::Budget);
    }
    bytes.extend_from_slice(&(val.len() as u32).to_le_bytes());
    bytes.extend_from_slice(val);
    Ok(())
}
fn tail<'a>(bytes: &mut &'a [u8]) -> Result<&'a [u8]> { take(bytes, bytes.len()) }

impl<'a> Request<'a> {
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut bytes = vec![u8::from(self.resume.is_some())];
        bytes.extend_from_slice(&self.kind.to_bytes());
        bytes.extend_from_slice(&self.verb.to_bytes());
        append(&mut bytes, self.config)?;
        if let Some(state) = self.resume {
            append(&mut bytes, state)?
        }
        if self.input.len() > MAX_MESSAGE {
            return Err(Error::Budget);
        }
        bytes.extend_from_slice(self.input);
        Ok(bytes)
    }
    pub fn decode(mut bytes: &'a [u8]) -> Result<Self> {
        let tag = take(&mut bytes, 1)?[0];
        let kind = EntityId::from_bytes(take(&mut bytes, 32)?.try_into().unwrap());
        let verb = EntityId::from_bytes(take(&mut bytes, 32)?.try_into().unwrap());
        let config = block(&mut bytes)?;
        let resume = match tag {
            0 => None,
            1 => Some(block(&mut bytes)?),
            _ => return Err(Error::Message("bad request tag")),
        };
        Ok(Self { kind, verb, config, input: tail(&mut bytes)?, resume })
    }
}
impl Step {
    pub fn encode(&self) -> Result<Vec<u8>> {
        let (mut bytes, input) = match self {
            Self::Return(data) => (vec![0], data),
            Self::Call { slot, input, state } => {
                let mut bytes = vec![1];
                bytes.extend_from_slice(&slot.to_le_bytes());
                append(&mut bytes, state)?;
                (bytes, input)
            }
        };
        if input.len() > MAX_MESSAGE {
            return Err(Error::Budget);
        }
        bytes.extend_from_slice(input);
        Ok(bytes)
    }
    pub fn decode(mut bytes: &[u8]) -> Result<Self> {
        match take(&mut bytes, 1)?[0] {
            0 => Ok(Self::Return(tail(&mut bytes)?.to_vec())),
            1 => Ok(Self::Call { slot: word(&mut bytes)?, state: block(&mut bytes)?.to_vec(), input: tail(&mut bytes)?.to_vec() }),
            _ => Err(Error::Message("bad response tag")),
        }
    }
}

/// Export a synchronous Rust function with signature fn(Request) -> Result<Step>.
/// The host writes only between reserve and invoke and copies the result before reuse.
#[macro_export]
macro_rules! export_guest {
    ($function:path) => {
        #[cfg(target_arch = "wasm32")]
        mod extension_exports {
            std::thread_local! { static BUFFER:std::cell::RefCell<Vec<u8>>=const{std::cell::RefCell::new(Vec::new())}; }
            #[unsafe(no_mangle)]
            pub extern "C" fn reserve(len: u32) -> u32 {
                if len as usize > $crate::guest::MAX_FRAME {
                    return 0;
                }
                BUFFER.with_borrow_mut(|b| {
                    b.resize(len as usize, 0);
                    b.as_mut_ptr() as u32
                })
            }
            #[unsafe(no_mangle)]
            pub extern "C" fn invoke() -> u64 {
                BUFFER.with_borrow_mut(|b| {
                    let response = $crate::guest::Request::decode(b).and_then($function).and_then(|s| s.encode());
                    let Ok(response) = response else { return 0 };
                    *b = response;
                    ((b.len() as u64) << 32) | (b.as_ptr() as u64)
                })
            }
        }
    };
}
