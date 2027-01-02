use crate::{
    component::ComponentData,
    target::SlotScope,
    value,
    wire::{self, Input, Limits},
    EntityId, Error,
};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default)]
pub(crate) struct Dictionary {
    ids: Vec<EntityId>,
    indices: BTreeMap<EntityId, u32>,
}
pub(crate) struct PreparedWrite {
    pub frames: Vec<Vec<u8>>,
    pub definitions: BTreeMap<EntityId, u32>,
}

impl Dictionary {
    /// Assign new dictionary indices in canonical ID order without changing the
    /// live dictionary. A rejected write must leave every index available.
    pub(crate) fn prepare_write(
        &self,
        prefix: &[u8],
        components: &mut [EncodedComponent],
        component_bytes: usize,
        limits: &Limits,
    ) -> Result<PreparedWrite, Error> {
        let mut definitions = BTreeMap::new();
        for component in components.iter() {
            for id in std::iter::once(&component.id).chain(component.properties.iter().map(|(id, _)| id)) {
                if !self.indices.contains_key(id) {
                    definitions.insert(*id, 0);
                }
            }
        }
        let max = limits.definitions.min(u32::MAX as usize);
        if definitions.len() > max - self.ids.len() {
            return Err(Error::Limit("definitions"));
        }
        let mut frames = Vec::with_capacity(definitions.len() + 1);
        for (offset, (id, index)) in definitions.iter_mut().enumerate() {
            *index = (self.ids.len() + offset) as u32;
            frames.push(wire::frame(wire::DICTIONARY, &id.to_bytes(), limits)?);
        }
        let len = prefix.len().checked_add(component_bytes).ok_or(Error::Limit("frame bytes"))?;
        let mut frame = wire::frame_header(wire::WRITE, len, limits)?;
        frame.extend_from_slice(prefix);
        EncodedComponent::write_all(components, |id| self.indices.get(&id).copied().unwrap_or_else(|| definitions[&id]), &mut frame)?;
        debug_assert_eq!(frame.len(), len + 5);
        frames.push(frame);
        Ok(PreparedWrite { frames, definitions })
    }

    pub(crate) fn commit(&mut self, definitions: BTreeMap<EntityId, u32>) {
        for (id, index) in definitions {
            debug_assert_eq!(index as usize, self.ids.len());
            self.indices.insert(id, index);
            self.ids.push(id);
        }
    }
    pub(crate) fn id(&self, index: u32) -> Result<EntityId, Error> {
        self.ids.get(index as usize).copied().ok_or(Error::Invalid("undefined dictionary entry"))
    }
    pub(crate) fn insert(&mut self, id: EntityId, limits: &Limits) -> Result<(), Error> {
        if self.ids.len() >= limits.definitions || self.ids.len() >= u32::MAX as usize {
            return Err(Error::Limit("dictionary definitions"));
        }
        if self.indices.contains_key(&id) {
            return Err(Error::Invalid("duplicate dictionary definition"));
        }
        self.indices.insert(id, self.ids.len() as u32);
        self.ids.push(id);
        Ok(())
    }
}
pub(crate) struct EncodedComponent<B = value::Body> {
    pub id: EntityId,
    pub must_understand: bool,
    pub properties: Vec<(EntityId, value::Encoded<B>)>,
}
impl EncodedComponent {
    pub(crate) fn encode_all(
        components: Vec<ComponentData>,
        scope: SlotScope,
        allocated: u32,
        limits: &Limits,
    ) -> Result<(Vec<Self>, usize), Error> {
        if components.len() > limits.components {
            return Err(Error::Limit("components"));
        }
        let mut bytes = 4usize;
        let mut properties = 0usize;
        // Resolve last-supplied fields first. Only shared fields need to
        // refer to another occurrence. Restore caller order for the wire.
        let mut out: Vec<Self> = Vec::with_capacity(components.len());
        for component in components.into_iter().rev() {
            bytes = bytes.checked_add(9).ok_or(Error::Limit("frame bytes"))?;
            properties = properties.checked_add(component.properties.len()).ok_or(Error::Limit("properties"))?;
            if properties > limits.properties {
                return Err(Error::Limit("properties"));
            }
            let mut values = Vec::with_capacity(component.properties.len());
            for (id, value) in component.properties {
                let mut encoded = value::encode(value, scope, allocated as usize)?;
                if let Some(winner) = out.iter_mut().find_map(|c| c.property_mut(id)) {
                    if encoded.property_kind() != winner.property_kind() {
                        return Err(Error::ConflictingProperty(id));
                    }
                    encoded = winner.share();
                }
                bytes = bytes.checked_add(9).and_then(|n| n.checked_add(encoded.body.as_ref().len())).ok_or(Error::Limit("frame bytes"))?;
                if bytes > limits.frame_bytes {
                    return Err(Error::Limit("frame bytes"));
                }
                values.push((id, encoded));
            }
            out.push(Self { id: component.id, must_understand: component.must_understand, properties: values });
        }
        out.reverse();
        Ok((out, bytes))
    }

    fn property_mut(&mut self, id: EntityId) -> Option<&mut value::Encoded<value::Body>> {
        // Properties come from a BTreeMap, in ID order.
        let i = self.properties.binary_search_by_key(&id, |(key, _)| *key).ok()?;
        Some(&mut self.properties[i].1)
    }

    pub(crate) fn write_all(components: &mut [Self], index: impl Fn(EntityId) -> u32, payload: &mut Vec<u8>) -> Result<(), Error> {
        payload.extend_from_slice(&wire::count(components.len())?);
        for component in components {
            payload.extend_from_slice(&index(component.id).to_be_bytes());
            payload.push(u8::from(component.must_understand));
            payload.extend_from_slice(&wire::count(component.properties.len())?);
            for (id, value) in &mut component.properties {
                payload.extend_from_slice(&index(*id).to_be_bytes());
                // Only the tag is needed to commit the schema after the write.
                let body = std::mem::replace(&mut value.body, value::Body::Buffer(Vec::new()));
                let body = body.as_ref();
                payload.extend_from_slice(&wire::count(1 + body.len())?);
                payload.push(value.tag);
                payload.extend_from_slice(body);
            }
        }
        Ok(())
    }
}

impl EncodedComponent<()> {
    pub(crate) fn read_all(
        input: &mut Input<'_>,
        dictionary: &Dictionary,
        scope: SlotScope,
        limits: &Limits,
    ) -> Result<(Vec<Self>, Vec<ComponentData>), Error> {
        let count = input.u32()? as usize;
        if count > limits.components || count > input.remaining() / 9 {
            return Err(Error::Limit("record components"));
        }
        let mut encoded = Vec::new();
        let mut decoded = Vec::new();
        let mut component_ids = BTreeSet::new();
        let mut shared = BTreeMap::new();
        let multiple_components = count > 1;
        let mut total_properties = 0usize;
        for _ in 0..count {
            let id = dictionary.id(input.u32()?)?;
            if !component_ids.insert(id) {
                return Err(Error::DuplicateComponent(id));
            }
            let must_understand = input.flag()?;
            let count = input.u32()? as usize;
            total_properties = total_properties.checked_add(count).ok_or(Error::Limit("properties"))?;
            if total_properties > limits.properties || count > input.remaining() / 9 {
                return Err(Error::Limit("record properties"));
            }
            let mut properties = BTreeMap::new();
            let mut raw = Vec::new();
            for _ in 0..count {
                let property = dictionary.id(input.u32()?)?;
                let bytes = input.sized()?;
                if properties.contains_key(&property) {
                    return Err(Error::DuplicateProperty(property));
                }
                // A writer resolves overwrites before transmission. All copies
                // of the same field on the wire must agree, including the tag.
                if multiple_components && shared.insert(property, bytes).is_some_and(|prior| prior != bytes) {
                    return Err(Error::ConflictingProperty(property));
                }
                let value = value::decode(bytes, scope, limits.entities)?;
                properties.insert(property, value);
                raw.push((property, value::Encoded { tag: bytes[0], body: () }));
            }
            encoded.push(Self { id, must_understand, properties: raw });
            decoded.push(ComponentData { id, must_understand, properties });
        }
        Ok((encoded, decoded))
    }
}
