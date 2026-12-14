use crate::{
    facts::SlotScope,
    wire::{self, Input},
    Error,
};
use ankurah_core_types::{EntityId, RefTarget, Value};

const ENTITY: u8 = 6;
const SLOT: u8 = 10;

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
pub(crate) fn append(out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), Error> { wire::sized(out, bytes) }
