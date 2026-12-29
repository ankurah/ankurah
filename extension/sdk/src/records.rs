//! Nested, ordered Stream records for descriptions and batches. Distinct
//! anonymous writes prevent one record from rewriting an earlier answer.
use crate::{
    runtime::wire::{ready, MAX_MESSAGE},
    Error, ExtensionResult,
};
use ankurah::{
    stream::{ComponentData, Event, Limits, ReadAccess, Reader, SigningKey, StreamEntity, Writer},
    BaseComponent,
};
use std::collections::HashSet;

fn limits() -> Limits {
    Limits {
        frame_bytes: MAX_MESSAGE,
        total_bytes: MAX_MESSAGE as u64,
        entities: 1152,
        components: 2304,
        properties: 8192,
        definitions: 256,
        signatures: 1,
    }
}

pub fn writer(key: &SigningKey) -> ExtensionResult<Writer<Vec<u8>>> { Ok(Writer::in_memory(key).with_limits(limits())?) }

pub struct Record {
    entity: StreamEntity<ReadAccess<'static>>,
    pub parts: Vec<ComponentData>,
}
impl Record {
    pub fn is<C: BaseComponent>(&self) -> bool { self.parts.iter().any(|p| p.id == crate::id::<C>()) }
    pub fn get<C: BaseComponent>(&self) -> ExtensionResult<C> {
        let part = self.parts.iter().find(|p| p.id == crate::id::<C>()).ok_or(Error::Incompatible)?;
        if part.properties.keys().any(|k| !C::descriptor().properties.iter().any(|p| p.explicit_id == Some(*k))) {
            return Err(Error::Incompatible);
        }
        Ok(self.entity.get::<C>()?)
    }
}

pub fn read(data: &[u8]) -> ExtensionResult<Vec<Record>> {
    ready(async {
        let reader = Reader::new(data).with_limits(limits())?;
        let mut seen = HashSet::new();
        let mut order = vec![];
        while let Some(event) = reader.events().next().await? {
            match event {
                Event::Write { entity, components, entry_point: false }
                    if entity.entity_id().is_none() && seen.insert(entity) && (1..=2).contains(&components.len()) =>
                {
                    order.push((entity, components))
                }
                Event::Signature(_) | Event::Complete(_) => (),
                _ => return Err(Error::Message("unexpected batch record")),
            }
        }
        let (graph, rest) = reader.read_all().await?;
        if !rest.is_empty() || !graph.signatures().iter().any(|s| s.boundary().finality) {
            return Err(Error::Message("invalid record boundary"));
        }
        order.into_iter().map(|(entity, parts)| Ok(Record { entity: graph.resolve(&entity.reference::<()>())?, parts })).collect()
    })
}
