use crate::{target::SlotScope, wire::Input, Error};
use ankurah_core_types::{EntityId, NodeId, RefTarget, Value};

const ENTITY: u8 = 6;
const SLOT: u8 = 10;
const NODE_ID: u8 = 11;

// The same reference property can point to a named or anonymous entity.
pub(crate) fn property_kind(encoded: &[u8]) -> u8 {
    match encoded[0] {
        SLOT => ENTITY,
        kind => kind,
    }
}

/// Float facts compare their exact IEEE bits, including NaN payloads and signed zero.
pub(crate) fn encode(value: &Value, scope: SlotScope, entities: usize) -> Result<Vec<u8>, Error> {
    let mut out = Vec::new();
    match value {
        Value::LocalRef { scope: local, index } => {
            scope.check(RefTarget::Local { scope: *local, index: *index })?;
            slot(&mut out, *index, entities)?;
        }
        Value::StreamRef { id, index } => {
            scope.check(RefTarget::IdentifiedStream { id: *id, index: *index })?;
            slot(&mut out, *index, entities)?;
        }
        Value::I16(n) => {
            out.push(0);
            out.extend_from_slice(&n.to_be_bytes());
        }
        Value::I32(n) => {
            out.push(1);
            out.extend_from_slice(&n.to_be_bytes());
        }
        Value::I64(n) => {
            out.push(2);
            out.extend_from_slice(&n.to_be_bytes());
        }
        Value::F64(n) => {
            out.push(3);
            out.extend_from_slice(&n.to_bits().to_be_bytes());
        }
        Value::Bool(n) => {
            out.push(4);
            out.push(u8::from(*n));
        }
        Value::String(s) => {
            out.push(5);
            out.extend_from_slice(s.as_bytes());
        }
        Value::Ref(id) => {
            out.push(ENTITY);
            out.extend_from_slice(&id.to_bytes());
        }
        Value::NodeId(id) => {
            out.push(NODE_ID);
            out.extend_from_slice(&id.to_bytes());
        }
        Value::Object(bytes) => {
            out.push(7);
            out.extend_from_slice(bytes);
        }
        Value::Binary(bytes) => {
            out.push(8);
            out.extend_from_slice(bytes);
        }
        Value::Json(json) => {
            out.push(9);
            json_bytes(json, &mut out, 0)?;
        }
    }
    Ok(out)
}

fn slot(out: &mut Vec<u8>, index: u32, entities: usize) -> Result<(), Error> {
    if index as usize >= entities {
        return Err(Error::MissingEntity);
    }
    out.push(SLOT);
    out.extend_from_slice(&index.to_be_bytes());
    Ok(())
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
pub(crate) fn decode(bytes: &[u8], scope: SlotScope, entity_limit: usize) -> Result<Value, Error> {
    let mut input = Input::new(bytes);
    let value = match input.u8()? {
        0 => Value::I16(i16::from_be_bytes(input.array()?)),
        1 => Value::I32(i32::from_be_bytes(input.array()?)),
        2 => Value::I64(i64::from_be_bytes(input.array()?)),
        3 => Value::F64(f64::from_bits(input.u64()?)),
        4 => Value::Bool(input.flag()?),
        5 => Value::String(std::str::from_utf8(input.take(input.remaining())?).map_err(|_| Error::Invalid("UTF-8 value"))?.to_owned()),
        ENTITY => Value::Ref(EntityId::from_bytes(input.array()?)),
        NODE_ID => Value::NodeId(NodeId::from_bytes(input.array()?)),
        7 => Value::Object(input.take(input.remaining())?.to_vec()),
        8 => Value::Binary(input.take(input.remaining())?.to_vec()),
        9 => {
            let json: serde_json::Value =
                serde_json::from_slice(input.take(input.remaining())?).map_err(|_| Error::Invalid("JSON value"))?;
            let mut canonical = vec![9];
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
    fn node_ids_keep_their_own_value_kind_and_fixed_width() {
        let value = Value::NodeId(NodeId::from_bytes([7; 32]));
        let bytes = encode(&value, SlotScope::default(), 0).unwrap();
        assert_eq!(bytes, [&[11][..], &[7; 32]].concat());
        assert_ne!(property_kind(&bytes), ENTITY);
        assert_eq!(decode(&bytes, SlotScope::default(), 0).unwrap(), value);
        assert!(decode(&bytes[..32], SlotScope::default(), 0).is_err());
    }

    #[test]
    fn canonical_numbers_do_not_depend_on_serde_json_features() {
        let value = serde_json::from_str("[1.2300,1e-8,1.000,-0.0,-9223372036854775808,18446744073709551615]").unwrap();
        let bytes = encode(&Value::Json(value), SlotScope::default(), 0).unwrap();
        assert_eq!(bytes, b"\x09[1.23,1e-8,1.0,-0.0,-9223372036854775808,18446744073709551615]");
        decode(&bytes, SlotScope::default(), 0).unwrap();
    }
}
