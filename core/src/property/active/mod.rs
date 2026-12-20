//! Runtime selection of transaction-bound accessors for dynamic entity edits.

mod builtin;
mod registry;

pub use builtin::BuiltinActiveValue;
pub use registry::{ActiveValueFactory, ActiveValueRegistry};

use super::PropertyId;
use crate::{entity::LocalTrxEntity, error::MutationError, schema::catalog::SysPropertyRow};

/// Select an accessor for [`EntityMutable::get_with`](crate::entity::EntityMutable::get_with).
/// Implementations can select an accessor directly or use an [`ActiveValueRegistry`].
pub trait ActiveValues: Sized {
    fn open(property: ActiveProperty<'_>) -> Result<Self, MutationError>;
}

/// The catalog metadata and transaction used to open one active value.
pub struct ActiveProperty<'a> {
    pub id: PropertyId,
    pub entity: &'a LocalTrxEntity,
    pub definition: &'a SysPropertyRow,
    /// True when the local declarations in scope allow absence at the time of the lookup.
    pub optional: bool,
}

impl ActiveProperty<'_> {
    pub fn unsupported(&self) -> MutationError {
        MutationError::UnsupportedPropertyEdit { property: self.id, backend: self.definition.backend.clone() }
    }
}
