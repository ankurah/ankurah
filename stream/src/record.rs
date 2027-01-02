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
    // Only metadata survives a write. Multi-component or empty layouts
    // clear this slot. No dictionary of previously observed combinations.
    pub previous: Option<EncodedComponent<()>>,
}
pub(crate) struct PreparedWrite {
    pub frames: Vec<Vec<u8>>,
    pub definitions: BTreeMap<EntityId, u32>,
    pub repeated: bool,
}

impl Dictionary {
    /// Assign new dictionary indices in canonical ID order without changing the
    /// live dictionary. A rejected write must leave every index available.
    pub(crate) fn prepare_write(
        &self,
        prefix: &[u8],
        components: &mut [EncodedComponent],
        limits: &Limits,
    ) -> Result<PreparedWrite, Error> {
        if let ([one], Some(layout)) = (&mut *components, &self.previous) {
            if layout.matches(one) {
                let frame = one.repeat(prefix, limits)?;
                return Ok(PreparedWrite { frames: vec![frame], definitions: BTreeMap::new(), repeated: true });
            }
        }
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
        let index = |id: &EntityId| self.indices.get(id).copied().unwrap_or_else(|| definitions[id]);
        frames.push(EncodedComponent::write_all(components, index, prefix, limits)?);
        Ok(PreparedWrite { frames, definitions, repeated: false })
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
/// Only single, nonempty components qualify. Each reused field still
/// consumes at least one input byte. Never replay a shared expansion.
pub(crate) fn reusable<B>(components: &[EncodedComponent<B>]) -> Option<&EncodedComponent<B>> {
    match components {
        [one] if !one.properties.is_empty() => Some(one),
        _ => None,
    }
}

impl EncodedComponent {
    pub(crate) fn encode_all(
        components: Vec<ComponentData>,
        scope: SlotScope,
        allocated: u32,
        limits: &Limits,
    ) -> Result<Vec<Self>, Error> {
        if components.len() > limits.components {
            return Err(Error::Limit("components"));
        }
        let mut properties = 0usize;
        // Resolve last-supplied fields first. Only shared fields need to
        // refer to another occurrence. Restore caller order for the wire.
        let mut out: Vec<Self> = Vec::with_capacity(components.len());
        for component in components.into_iter().rev() {
            properties = properties.checked_add(component.properties.len()).ok_or(Error::Limit("properties"))?;
            if properties > limits.properties {
                return Err(Error::Limit("properties"));
            }
            let mut values = Vec::with_capacity(component.properties.len());
            for (id, value) in component.properties {
                let mut encoded = value::encode(value, scope, allocated as usize)?;
                if let Some(winner) = out.iter_mut().rev().find_map(|c| c.property_mut(id)) {
                    if encoded.property_kind() != winner.property_kind() {
                        return Err(Error::ConflictingProperty(id));
                    }
                    // Walk backwards, moving the winner to its first wire
                    // occurrence. Each later occurrence emits a zero length.
                    let len = winner.body.as_ref().len();
                    encoded.tag = winner.tag;
                    encoded.body = std::mem::replace(&mut winner.body, value::Body::Alias(len));
                }
                values.push((id, encoded));
            }
            out.push(Self { id: component.id, must_understand: component.must_understand, properties: values });
        }
        out.reverse();
        Ok(out)
    }

    fn property_mut(&mut self, id: EntityId) -> Option<&mut value::Encoded<value::Body>> {
        // Properties come from a BTreeMap, in ID order.
        let i = self.properties.binary_search_by_key(&id, |(key, _)| *key).ok()?;
        Some(&mut self.properties[i].1)
    }

    pub(crate) fn layout(components: &[Self]) -> Option<EncodedComponent<()>> {
        let one = reusable(components)?;
        let properties = one.properties.iter().map(|(id, v)| (*id, value::Encoded { tag: v.tag, body: () })).collect();
        Some(EncodedComponent { id: one.id, must_understand: one.must_understand, properties })
    }

    fn repeat(&mut self, prefix: &[u8], limits: &Limits) -> Result<Vec<u8>, Error> {
        let mut len = prefix.len();
        for (_, v) in &self.properties {
            let n = v.body.as_ref().len();
            if value::width(v.tag).is_none() {
                add(&mut len, wire::compact_len(count(n)?))?;
            }
            add(&mut len, n)?;
        }
        let mut frame = wire::frame_header(wire::REPEAT, len, limits)?;
        frame.extend_from_slice(prefix);
        for (_, v) in &mut self.properties {
            let body = std::mem::take(&mut v.body);
            let bytes = body.as_ref();
            if value::width(v.tag).is_none() {
                wire::compact(&mut frame, count(bytes.len())?);
            }
            frame.extend_from_slice(bytes);
        }
        Ok(frame)
    }

    fn write_all(components: &mut [Self], index: impl Fn(&EntityId) -> u32, prefix: &[u8], limits: &Limits) -> Result<Vec<u8>, Error> {
        let mut len = prefix.len();
        add(&mut len, wire::compact_len(count(components.len())?))?;
        let mut copies = 0;
        for c in components.iter() {
            add(&mut len, wire::compact_len(index(&c.id)) + 1 + wire::compact_len(count(c.properties.len())?))?;
            for (id, v) in &c.properties {
                let n = match v.body {
                    value::Body::Alias(n) => {
                        add(&mut copies, n + 1)?;
                        0
                    }
                    _ => tagged_len(&v.body)?,
                };
                add(&mut len, wire::compact_len(index(id)) + wire::compact_len(n))?;
                add(&mut len, n as usize)?;
            }
        }
        if copies > limits.frame_bytes.saturating_sub(len) {
            return Err(Error::Limit("frame bytes"));
        }
        let mut frame = wire::frame_header(wire::WRITE, len, limits)?;
        frame.extend_from_slice(prefix);
        wire::compact(&mut frame, count(components.len())?);
        for component in components {
            wire::compact(&mut frame, index(&component.id));
            frame.push(u8::from(component.must_understand));
            wire::compact(&mut frame, count(component.properties.len())?);
            for (id, v) in &mut component.properties {
                wire::compact(&mut frame, index(id));
                let body = std::mem::take(&mut v.body);
                if matches!(body, value::Body::Alias(_)) {
                    wire::compact(&mut frame, 0);
                } else {
                    wire::compact(&mut frame, tagged_len(&body)?);
                    frame.push(v.tag);
                    frame.extend_from_slice(body.as_ref());
                }
            }
        }
        debug_assert_eq!(frame.len(), len + 5);
        Ok(frame)
    }
}

fn count(n: usize) -> Result<u32, Error> { n.try_into().map_err(|_| Error::Limit("record elements")) }

fn tagged_len(body: &value::Body) -> Result<u32, Error> { count(body.as_ref().len())?.checked_add(1).ok_or(Error::Limit("frame bytes")) }

fn add(total: &mut usize, n: usize) -> Result<(), Error> {
    *total = total.checked_add(n).ok_or(Error::Limit("frame bytes"))?;
    Ok(())
}

impl EncodedComponent<()> {
    fn matches(&self, one: &EncodedComponent) -> bool {
        self.id == one.id
            && self.must_understand == one.must_understand
            && self.properties.len() == one.properties.len()
            && self.properties.iter().zip(&one.properties).all(|((a, x), (b, y))| a == b && x.tag == y.tag)
    }

    pub(crate) fn read_repeat(&self, input: &mut Input<'_>, scope: SlotScope, limits: &Limits) -> Result<ComponentData, Error> {
        if limits.components == 0 || self.properties.len() > limits.properties {
            return Err(Error::Limit("repeat layout"));
        }
        let mut properties = BTreeMap::new();
        for (id, field) in &self.properties {
            let len = match value::width(field.tag) {
                Some(fixed) => fixed,
                None => input.compact()? as usize,
            };
            let v = value::decode(field.tag, input.take(len)?, scope, limits.entities)?;
            properties.insert(*id, v);
        }
        Ok(ComponentData { id: self.id, must_understand: self.must_understand, properties })
    }

    pub(crate) fn read_all(
        input: &mut Input<'_>,
        dictionary: &Dictionary,
        scope: SlotScope,
        limits: &Limits,
    ) -> Result<(Vec<Self>, Vec<ComponentData>), Error> {
        // Events expose a value per membership. Bound the additional bytes
        // those copies expand to before decoding any shared value again.
        let mut copy_budget = limits.frame_bytes - input.len();
        let count = input.compact()? as usize;
        if count > limits.components || count > input.remaining() / 3 {
            return Err(Error::Limit("record components"));
        }
        let mut encoded = Vec::new();
        let mut decoded: Vec<ComponentData> = Vec::new();
        let mut component_ids = BTreeSet::new();
        // An alias always points into an earlier, fully validated component.
        // Clone its value instead of reparsing the same JSON or UTF-8.
        let mut shared = BTreeMap::<EntityId, (usize, u8, usize)>::new();
        let multiple_components = count > 1;
        let mut total_properties = 0usize;
        for _ in 0..count {
            let id = dictionary.id(input.compact()?)?;
            if !component_ids.insert(id) {
                return Err(Error::DuplicateComponent(id));
            }
            let must_understand = input.flag()?;
            let count = input.compact()? as usize;
            total_properties = total_properties.checked_add(count).ok_or(Error::Limit("properties"))?;
            if total_properties > limits.properties || count > input.remaining() / 2 {
                return Err(Error::Limit("record properties"));
            }
            let mut properties = BTreeMap::new();
            let mut raw = Vec::new();
            for _ in 0..count {
                let property = dictionary.id(input.compact()?)?;
                if properties.contains_key(&property) {
                    return Err(Error::DuplicateProperty(property));
                }
                let len = input.compact()? as usize;
                let (tag, value) = if len == 0 {
                    let &(source, tag, size) = shared.get(&property).ok_or(Error::Invalid("missing shared value"))?;
                    copy_budget = copy_budget.checked_sub(size).ok_or(Error::Limit("frame bytes"))?;
                    (tag, decoded[source].properties[&property].clone())
                } else {
                    let bytes = input.take(len)?;
                    let tag = bytes[0];
                    if multiple_components && shared.insert(property, (decoded.len(), tag, len)).is_some() {
                        return Err(Error::ConflictingProperty(property));
                    }
                    (tag, value::decode(tag, &bytes[1..], scope, limits.entities)?)
                };
                properties.insert(property, value);
                raw.push((property, value::Encoded { tag, body: () }));
            }
            encoded.push(Self { id, must_understand, properties: raw });
            decoded.push(ComponentData { id, must_understand, properties });
        }
        Ok((encoded, decoded))
    }
}
