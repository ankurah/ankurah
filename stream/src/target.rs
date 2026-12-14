use crate::{
    wire::{Input, Limits},
    Error,
};
use ankurah_core_types::{EntityId, LocalRefScope, RefTarget, StreamId};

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
