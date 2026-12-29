//! A bounded in-memory Stream profile for method arguments and replies.
//! Message signatures are codec integrity checks only. Authority belongs to the host.
use crate::{Contract, Error, Payload, Result};
use ankurah_stream::{ComponentTuple, Event, Graph, Limits, ReadEntity, Reader, SigningKey, Writer};
use futures::FutureExt;
use std::future::Future;

pub const MAX_MESSAGE: usize = 1024 * 1024;

fn limits() -> Limits {
    Limits {
        entities: 1,
        components: 32,
        properties: 256,
        definitions: 288,
        signatures: 1,
        total_bytes: MAX_MESSAGE as u64,
        frame_bytes: MAX_MESSAGE,
    }
}

/// All I/O here is over memory slices. Avoid nesting an executor in the caller's runtime.
pub(crate) fn ready<T>(f: impl Future<Output = Result<T>>) -> Result<T> {
    f.now_or_never().ok_or(Error::Message("in-memory operation suspended"))?
}

pub fn encode<C: ComponentTuple>(key: &SigningKey, value: C) -> Result<Vec<u8>> {
    ready(async {
        let writer = Writer::in_memory(key).with_limits(limits())?;
        writer.insert_entry_point(value).await?;
        writer.finish().await.map_err(|e| e.error.into())
    })
}

pub fn decode(input: &[u8]) -> Result<Graph> {
    ready(async {
        let reader = Reader::new(input).with_limits(limits())?;
        let mut entry = false;
        while let Some(event) = reader.events().next().await? {
            match event {
                Event::Write { entity, entry_point: true, .. } if !entry && entity.entity_id().is_none() => entry = true,
                Event::Complete(_) | Event::Signature(_) => (),
                _ => return Err(Error::Message("expected one anonymous entry")),
            }
        }
        let (graph, rest) = reader.read_all().await?;
        if !entry || !rest.is_empty() || !graph.signatures().iter().any(|s| s.boundary().finality) {
            return Err(Error::Message("incomplete or trailing data"));
        }
        Ok(graph)
    })
}

impl Contract {
    /// Check the exact negotiated projection, including actual field types. Opacity is
    /// explicit and never inferred from a failed parse.
    pub fn check(&self, bytes: &[u8]) -> Result<()> {
        if bytes.len() > MAX_MESSAGE {
            return Err(Error::Budget);
        }
        let Payload::Components(expected) = &self.payload else { return Ok(()) };
        decode(bytes)?.entry_point()?.with_entity(|entity| {
            let mut seen = std::collections::BTreeSet::new();
            for component in entity.components() {
                let member = expected.get(&component.id).ok_or(Error::Message("unexpected component"))?;
                seen.insert(component.id);
                for (id, value) in &component.properties {
                    if !member.properties.get(id).is_some_and(|f| f.value_type == value.value_type()) {
                        return Err(Error::Message("unexpected property or type"));
                    }
                }
                if member.properties.iter().any(|(key, f)| !f.optional && !component.properties.contains_key(key)) {
                    return Err(Error::Message("missing property"));
                }
            }
            if expected.iter().any(|(key, m)| !m.optional && !seen.contains(key)) {
                return Err(Error::Message("missing component"));
            }
            Ok(())
        })
    }
}
