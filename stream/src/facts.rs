use crate::{
    component::ComponentData,
    value,
    wire::{self, Input, Limits},
    Error,
};
use ankurah_core_types::{EntityId, LocalRefScope, RefTarget, StreamId};
use std::collections::{BTreeMap, BTreeSet};

// Both kinds of anonymous reference use the same slot encoding.
#[derive(Clone, Copy)]
pub(crate) enum SlotScope {
    Local(LocalRefScope),
    Stream(StreamId),
}
impl Default for SlotScope {
    fn default() -> Self { Self::Local(LocalRefScope::new()) }
}
impl SlotScope {
    pub(crate) fn target(self, index: u32) -> RefTarget {
        match self {
            Self::Local(scope) => RefTarget::Local { scope, index },
            Self::Stream(id) => RefTarget::IdentifiedStream { id, index },
        }
    }
    pub(crate) fn read_target(self, input: &mut Input<'_>, limits: &Limits) -> Result<RefTarget, Error> {
        if input.flag()? {
            Ok(RefTarget::Entity(EntityId::from_bytes(input.array()?)))
        } else {
            let slot = input.u32()?;
            if slot as usize >= limits.entities {
                return Err(Error::Limit("entities"));
            }
            Ok(self.target(slot))
        }
    }
    pub(crate) fn check(self, target: RefTarget) -> Result<(), Error> {
        match target {
            RefTarget::Entity(_) => Ok(()),
            RefTarget::Local { index, .. } | RefTarget::IdentifiedStream { index, .. } if target == self.target(index) => Ok(()),
            _ => Err(Error::ForeignReference),
        }
    }
}

pub(crate) fn encode_target(target: RefTarget) -> Vec<u8> {
    let mut bytes = Vec::new();
    match target {
        RefTarget::Entity(id) => {
            bytes.push(1);
            bytes.extend_from_slice(&id.to_bytes());
        }
        RefTarget::Local { index, .. } | RefTarget::IdentifiedStream { index, .. } => {
            bytes.push(0);
            bytes.extend_from_slice(&index.to_be_bytes());
        }
    }
    bytes
}

#[derive(Default)]
pub(crate) struct Dictionary {
    ids: Vec<EntityId>,
    indices: BTreeMap<EntityId, u32>,
}
impl Dictionary {
    pub(crate) fn len(&self) -> usize { self.ids.len() }
    pub(crate) fn contains(&self, id: EntityId) -> bool { self.indices.contains_key(&id) }
    pub(crate) fn index(&self, id: EntityId) -> Option<u32> { self.indices.get(&id).copied() }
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
pub(crate) struct EncodedComponent {
    pub id: EntityId,
    pub must_understand: bool,
    pub properties: Vec<(EntityId, Vec<u8>)>,
}
impl EncodedComponent {
    pub(crate) fn prepare(components: &[ComponentData], scope: SlotScope, allocated: u32, limits: &Limits) -> Result<Vec<Self>, Error> {
        if components.len() > limits.components {
            return Err(Error::Limit("components"));
        }
        let mut bytes = 4usize;
        let mut properties = 0usize;
        let mut out = Vec::new();
        for component in components {
            bytes = bytes.checked_add(9).ok_or(Error::Limit("frame bytes"))?;
            properties = properties.checked_add(component.properties.len()).ok_or(Error::Limit("properties"))?;
            if properties > limits.properties {
                return Err(Error::Limit("properties"));
            }
            let mut values = Vec::new();
            for (id, value) in &component.properties {
                let encoded = value::encode(value, scope, allocated as usize)?;
                bytes = bytes.checked_add(8 + encoded.len()).ok_or(Error::Limit("frame bytes"))?;
                if bytes > limits.frame_bytes {
                    return Err(Error::Limit("frame bytes"));
                }
                values.push((*id, encoded));
            }
            out.push(Self { id: component.id, must_understand: component.must_understand, properties: values });
        }
        Ok(out)
    }
    pub(crate) fn write_all(components: &[Self], index: impl Fn(EntityId) -> u32, payload: &mut Vec<u8>) -> Result<(), Error> {
        payload.extend_from_slice(&wire::count(components.len())?);
        for component in components {
            payload.extend_from_slice(&index(component.id).to_be_bytes());
            payload.push(u8::from(component.must_understand));
            payload.extend_from_slice(&wire::count(component.properties.len())?);
            for (id, bytes) in &component.properties {
                payload.extend_from_slice(&index(*id).to_be_bytes());
                value::append(payload, bytes)?;
            }
        }
        Ok(())
    }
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
                let value = value::decode(bytes, scope, limits.entities)?;
                properties.insert(property, value);
                raw.push((property, bytes.to_vec()));
            }
            encoded.push(Self { id, must_understand, properties: raw });
            decoded.push(ComponentData { id, must_understand, properties });
        }
        Ok((encoded, decoded))
    }
}

/// Counters and schema checks are independent of entity lifetimes. The only
/// IDs kept here describe component and property definitions in the dictionary.
#[derive(Default)]
pub(crate) struct Facts {
    pub entry_point: bool,
    writes: usize,
    components: usize,
    properties: usize,
    requirements: BTreeMap<EntityId, bool>,
    kinds: BTreeMap<EntityId, u8>,
}
impl Facts {
    pub(crate) fn check_entry(&self) -> Result<(), Error> {
        if self.entry_point {
            return Err(Error::Invalid("entry point already designated"));
        }
        Ok(())
    }

    pub(crate) fn validate(&self, entry: bool, components: &[EncodedComponent], limits: &Limits) -> Result<(), Error> {
        if entry {
            self.check_entry()?;
        }
        if self.writes >= limits.entities {
            return Err(Error::Limit("entities"));
        }
        if components.len() > limits.components - self.components {
            return Err(Error::Limit("components"));
        }
        let mut remaining = limits.properties - self.properties;
        let mut shared = BTreeMap::new();
        for component in components {
            if self.requirements.get(&component.id).is_some_and(|&required| component.must_understand != required) {
                return Err(Error::Invalid("component requirement changed"));
            }
            remaining = remaining.checked_sub(component.properties.len()).ok_or(Error::Limit("properties"))?;
            for (id, bytes) in &component.properties {
                if shared.insert(*id, bytes).is_some_and(|prior| prior != bytes)
                    || self.kinds.get(id).is_some_and(|&kind| kind != value::property_kind(bytes))
                {
                    return Err(Error::ConflictingProperty(*id));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn record(&mut self, entry: bool, components: &[EncodedComponent]) {
        self.entry_point |= entry;
        self.writes += 1;
        self.components += components.len();
        for component in components {
            self.requirements.insert(component.id, component.must_understand);
            self.properties += component.properties.len();
            for (id, bytes) in &component.properties {
                self.kinds.insert(*id, value::property_kind(bytes));
            }
        }
    }

    pub(crate) fn ending(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(wire::END_LEN);
        for count in [self.writes, self.components, self.properties] {
            out.extend_from_slice(&(count as u64).to_be_bytes());
        }
        out
    }
}
