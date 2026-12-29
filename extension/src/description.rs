use crate::{EntityId, Error, Result, ValueType};
use ankurah_core_types::BaseComponent;
use std::collections::{BTreeMap, BTreeSet};

pub const MAX_DESCRIPTION: usize = 128 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Description {
    pub version: u32,
    pub instance: EntityId,
    pub types: Vec<ExtensionType>,
    /// Mandatory capabilities, separate from optional metadata on the document.
    pub requires: Vec<EntityId>,
    /// Type-specific discovery data. Never interpreted as permission.
    pub metadata: BTreeMap<EntityId, Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtensionType {
    pub id: EntityId,
    pub verbs: Vec<Verb>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Verb {
    pub id: EntityId,
    pub arguments: Contract,
    pub returns: Contract,
}

/// All IDs are full identities. This profile supports either opaque bytes or a signed
/// Stream snapshot of a single entry with one or more components.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Contract {
    pub id: EntityId,
    pub payload: Payload,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Payload {
    Opaque,
    Components(BTreeMap<EntityId, Membership>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Membership {
    pub optional: bool,
    pub properties: BTreeMap<EntityId, Field>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Field {
    pub value_type: ValueType,
    pub optional: bool,
    pub backend: String,
}

impl Contract {
    pub fn opaque(id: EntityId) -> Self { Self { id, payload: Payload::Opaque } }

    /// For a one-component contract the component mint can serve as its identity.
    pub fn of<C: BaseComponent>() -> Result<Self> {
        let d = C::descriptor();
        let id = d.explicit_id.ok_or(Error::Description("component needs a fixed ID"))?;
        let mut properties = BTreeMap::new();
        for f in d.properties {
            let key = f.explicit_id.ok_or(Error::Description("field needs a fixed ID"))?;
            let value_type = ValueType::from_property_str(f.value_type).ok_or(Error::Description("unknown property type"))?;
            if properties.insert(key, Field { value_type, optional: f.optional, backend: f.backend.to_owned() }).is_some() {
                return Err(Error::Description("duplicate property"));
            }
        }
        Ok(Self { id, payload: Payload::Components(BTreeMap::from([(id, Membership { optional: false, properties })])) })
    }

    fn validate(&self) -> Result<()> {
        if let Payload::Components(members) = &self.payload {
            if members.values().all(|member| member.optional) {
                return Err(Error::Description("component contract has no required root"));
            }
            if members.len() > 32 || members.values().map(|m| m.properties.len()).sum::<usize>() > 256 {
                return Err(Error::Description("shape exceeds message limits"));
            }
        }
        Ok(())
    }

    /// Only declared optional siblings can vary. An unknown sibling will never be passed
    /// across the boundary unless both sides negotiated it.
    fn common(&self, other: &Self) -> Result<Self> {
        if self.id != other.id {
            return Err(Error::Incompatible);
        }
        let payload = match (&self.payload, &other.payload) {
            (Payload::Opaque, Payload::Opaque) => Payload::Opaque,
            (Payload::Components(a), Payload::Components(b)) => {
                for (ours, theirs) in [(a, b), (b, a)] {
                    for (key, value) in ours {
                        match theirs.get(key) {
                            Some(v) if value == v => (),
                            None if value.optional => (),
                            _ => return Err(Error::Incompatible),
                        }
                    }
                }
                Payload::Components(a.iter().filter(|(k, _)| b.contains_key(k)).map(|(k, v)| (*k, v.clone())).collect())
            }
            _ => return Err(Error::Incompatible),
        };
        Ok(Self { id: self.id, payload })
    }
}

impl Description {
    pub fn new(instance: EntityId, types: Vec<ExtensionType>) -> Self {
        Self { version: 1, instance, types, requires: vec![], metadata: BTreeMap::new() }
    }

    pub fn validate(&self, capabilities: &[EntityId]) -> Result<()> {
        if self.version != 1 || self.requires.iter().any(|c| !capabilities.contains(c)) {
            return Err(Error::Unsupported);
        }
        if self.types.is_empty() {
            return Err(Error::Description("no types"));
        }
        let mut types = BTreeSet::new();
        let mut contracts = BTreeMap::new();
        for ty in &self.types {
            if !types.insert(ty.id) || ty.verbs.is_empty() {
                return Err(Error::Description("duplicate or empty type"));
            }
            let mut verbs = BTreeSet::new();
            for verb in &ty.verbs {
                if !verbs.insert(verb.id) {
                    return Err(Error::Description("duplicate verb"));
                }
                for contract in [&verb.arguments, &verb.returns] {
                    contract.validate()?;
                    if contracts.insert(contract.id, &contract.payload).is_some_and(|prior| prior != &contract.payload) {
                        return Err(Error::Description("conflicting definitions for a contract"));
                    }
                }
            }
        }
        if self.metadata.keys().any(|k| !types.contains(k)) {
            return Err(Error::Description("metadata for unknown type"));
        }
        Ok(())
    }

    /// Match a locally understood operation against a provider's offer.
    pub fn negotiate(&self, kind: EntityId, expected: &Verb) -> Result<Verb> {
        let offered = self
            .types
            .iter()
            .find(|ty| ty.id == kind)
            .and_then(|ty| ty.verbs.iter().find(|v| v.id == expected.id))
            .ok_or(Error::Incompatible)?;
        Ok(Verb {
            id: expected.id,
            arguments: expected.arguments.common(&offered.arguments)?,
            returns: expected.returns.common(&offered.returns)?,
        })
    }
}
