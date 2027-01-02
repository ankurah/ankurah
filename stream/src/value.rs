use crate::{target::SlotScope, wire::Input, Error};
use ankurah_core_types::{EntityId, RefTarget, Value};

const ENTITY: u8 = 6;
const SLOT: u8 = 10;

/// Keep the tag separate so an owned binary or string can move directly
/// into the encoder without making room for a prefix in its allocation.
#[derive(Clone)]
pub(crate) struct Encoded<B> {
    pub tag: u8,
    pub body: B,
}

impl<B> Encoded<B> {
    // The same reference property can point to a named or anonymous entity.
    pub fn property_kind(&self) -> u8 {
        match self.tag {
            SLOT => ENTITY,
            kind => kind,
        }
    }
}

/// All fixed-width values, including a full entity ID, fit inline.
/// The first occurrence of a shared property carries its final value.
/// Later occurrences record only the length charged to the decoded frame.
#[derive(Clone)]
pub(crate) enum Body {
    Fixed { bytes: [u8; 32], len: usize },
    Buffer(Vec<u8>),
    Alias(usize),
}

impl Default for Body {
    fn default() -> Self { Self::Buffer(Vec::new()) }
}

impl Body {
    fn fixed<const N: usize>(input: [u8; N]) -> Self {
        let mut bytes = [0; 32];
        bytes[..N].copy_from_slice(&input);
        Self::Fixed { bytes, len: N }
    }
}

impl AsRef<[u8]> for Body {
    fn as_ref(&self) -> &[u8] {
        match self {
            Self::Fixed { bytes, len } => &bytes[..*len],
            Self::Buffer(bytes) => bytes,
            Self::Alias(_) => &[],
        }
    }
}

/// Variable-width values carry a length even when the layout is reused.
pub(crate) fn width(tag: u8) -> Option<usize> {
    match tag {
        0 => Some(2),
        1 | SLOT => Some(4),
        2 | 3 => Some(8),
        4 => Some(1),
        ENTITY => Some(32),
        _ => None,
    }
}

/// Float facts preserve exact IEEE bits, including NaN payloads and signed zero.
pub(crate) fn encode(value: Value, scope: SlotScope, entities: usize) -> Result<Encoded<Body>, Error> {
    let (tag, body) = match value {
        Value::LocalRef { scope: local, index } => {
            scope.check(RefTarget::Local { scope: local, index })?;
            slot(index, entities)?
        }
        Value::StreamRef { id, index } => {
            scope.check(RefTarget::IdentifiedStream { id, index })?;
            slot(index, entities)?
        }
        Value::I16(n) => (0, Body::fixed(n.to_be_bytes())),
        Value::I32(n) => (1, Body::fixed(n.to_be_bytes())),
        Value::I64(n) => (2, Body::fixed(n.to_be_bytes())),
        Value::F64(n) => (3, Body::fixed(n.to_bits().to_be_bytes())),
        Value::Bool(n) => (4, Body::fixed([u8::from(n)])),
        Value::String(s) => (5, Body::Buffer(s.into_bytes())),
        Value::Ref(id) => (ENTITY, Body::fixed(id.to_bytes())),
        Value::Object(bytes) => (7, Body::Buffer(bytes)),
        Value::Binary(bytes) => (8, Body::Buffer(bytes)),
        Value::Json(json) => {
            let mut body = Vec::new();
            json_bytes(&json, &mut body, 0)?;
            (9, Body::Buffer(body))
        }
    };
    Ok(Encoded { tag, body })
}

fn slot(index: u32, entities: usize) -> Result<(u8, Body), Error> {
    if index as usize >= entities {
        return Err(Error::MissingEntity);
    }
    Ok((SLOT, Body::fixed(index.to_be_bytes())))
}

fn json_bytes(value: &serde_json::Value, out: &mut Vec<u8>, depth: usize) -> Result<(), Error> {
    if depth >= 64 && matches!(value, serde_json::Value::Array(_) | serde_json::Value::Object(_)) {
        return Err(Error::Limit("JSON depth"));
    }
    match value {
        serde_json::Value::Array(values) => {
            out.push(b'[');
            for (i, v) in values.iter().enumerate() {
                if i != 0 {
                    out.push(b',');
                }
                json_bytes(v, out, depth + 1)?;
            }
            out.push(b']');
        }
        serde_json::Value::Object(values) => {
            out.push(b'{');
            let mut entries: Vec<_> = values.iter().collect();
            entries.sort_unstable_by(|a, b| a.0.cmp(b.0));
            for (i, (k, v)) in entries.into_iter().enumerate() {
                if i != 0 {
                    out.push(b',');
                }
                out.extend_from_slice(&serde_json::to_vec(k).map_err(|_| Error::Invalid("JSON key"))?);
                out.push(b':');
                json_bytes(v, out, depth + 1)?;
            }
            out.push(b'}');
        }
        // Cargo can enable serde_json's arbitrary_precision feature through
        // another crate. Never sign the original spelling of a JSON number.
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_u64() {
                out.extend_from_slice(i.to_string().as_bytes());
            } else if let Some(i) = n.as_i64() {
                out.extend_from_slice(i.to_string().as_bytes());
            } else {
                let value = n.as_f64().filter(|f| f.is_finite()).ok_or(Error::Invalid("JSON number"))?;
                out.extend_from_slice(ryu::Buffer::new().format_finite(value).as_bytes());
            }
        }
        scalar => out.extend_from_slice(&serde_json::to_vec(scalar).map_err(|_| Error::Invalid("JSON scalar"))?),
    }
    Ok(())
}
pub(crate) fn decode(tag: u8, bytes: &[u8], scope: SlotScope, entity_limit: usize) -> Result<Value, Error> {
    let mut input = Input::new(bytes);
    let value = match tag {
        0 => Value::I16(i16::from_be_bytes(input.array()?)),
        1 => Value::I32(i32::from_be_bytes(input.array()?)),
        2 => Value::I64(i64::from_be_bytes(input.array()?)),
        3 => Value::F64(f64::from_bits(input.u64()?)),
        4 => Value::Bool(input.flag()?),
        5 => Value::String(std::str::from_utf8(input.take(input.remaining())?).map_err(|_| Error::Invalid("UTF-8 value"))?.to_owned()),
        ENTITY => Value::Ref(EntityId::from_bytes(input.array()?)),
        7 => Value::Object(input.take(input.remaining())?.to_vec()),
        8 => Value::Binary(input.take(input.remaining())?.to_vec()),
        9 => {
            let json: serde_json::Value =
                serde_json::from_slice(input.take(input.remaining())?).map_err(|_| Error::Invalid("JSON value"))?;
            let mut canonical = Vec::new();
            json_bytes(&json, &mut canonical, 0)?;
            if canonical != bytes {
                return Err(Error::Invalid("noncanonical JSON"));
            }
            Value::Json(json)
        }
        SLOT => {
            let index = input.u32()?;
            if index as usize >= entity_limit {
                return Err(Error::Limit("entities"));
            }
            scope.target(index).into()
        }
        _ => return Err(Error::Invalid("value tag")),
    };
    input.end()?;
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binary_buffers_keep_their_allocation() {
        let bytes = vec![42; 8192];
        let source = bytes.as_ptr();
        let encoded = encode(Value::Binary(bytes), SlotScope::default(), 0).unwrap();
        assert_eq!(encoded.body.as_ref().as_ptr(), source);
    }

    #[test]
    fn canonical_numbers_do_not_depend_on_serde_json_features() {
        let value = serde_json::from_str("[1.2300,1e-8,1.000,-0.0,-9223372036854775808,18446744073709551615]").unwrap();
        let encoded = encode(Value::Json(value), SlotScope::default(), 0).unwrap();
        let bytes = [&[encoded.tag][..], encoded.body.as_ref()].concat();
        assert_eq!(bytes, b"\x09[1.23,1e-8,1.0,-0.0,-9223372036854775808,18446744073709551615]");
        decode(bytes[0], &bytes[1..], SlotScope::default(), 0).unwrap();
    }
}
