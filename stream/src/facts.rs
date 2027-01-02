use crate::{
    record::EncodedComponent,
    wire::{self, Limits},
    EntityId, Error,
};
use std::collections::BTreeMap;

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

    pub(crate) fn check_write(&self, limits: &Limits) -> Result<(), Error> {
        if self.writes >= limits.entities {
            return Err(Error::Limit("entities"));
        }
        Ok(())
    }

    pub(crate) fn remaining(&self, limits: Limits) -> Limits {
        Limits { components: limits.components - self.components, properties: limits.properties - self.properties, ..limits }
    }

    pub(crate) fn validate<B>(&self, entry: bool, components: &[EncodedComponent<B>]) -> Result<(), Error> {
        if entry {
            self.check_entry()?;
        }
        for component in components {
            if self.requirements.get(&component.id).is_some_and(|&required| component.must_understand != required) {
                return Err(Error::Invalid("component requirement changed"));
            }
            for (id, value) in &component.properties {
                if self.kinds.get(id).is_some_and(|&kind| kind != value.property_kind()) {
                    return Err(Error::ConflictingProperty(*id));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn record<B>(&mut self, entry: bool, components: &[EncodedComponent<B>]) {
        self.entry_point |= entry;
        self.writes += 1;
        self.components += components.len();
        for component in components {
            self.requirements.insert(component.id, component.must_understand);
            self.properties += component.properties.len();
            for (id, value) in &component.properties {
                self.kinds.insert(*id, value.property_kind());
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
