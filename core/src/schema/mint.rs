//! Definitions and errors for local mint installation.

use crate::internal::prelude::*;
use ankurah_proto::EntityId;

use crate::property::PropertyAccessError;
use crate::schema::catalog::{SysModelRow, SysPropertyRow};

/// A component mint could not be installed.
#[derive(Debug, thiserror::Error)]
pub enum MintError {
    /// A descriptor attempted to claim the protected catalog namespace.
    #[error(
        "collection '{0}' starts with the reserved prefix '{prefix}'",
        prefix = crate::schema::RESERVED_COLLECTION_PREFIX
    )]
    ReservedCollection(
        /// The rejected source-level collection label.
        String,
    ),
    #[error("mint refers to missing property {property}")]
    MissingProperty { property: EntityId },
    /// A declaration conflicts with an existing property's canonical backend or type.
    #[error(
        "property '{name}' in '{collection}' is canonically ({found_backend}, {found_value_type}); this binary declares ({backend}, {value_type}). Backend and value type must match exactly; changing either requires a migration"
    )]
    IncompatibleProperty {
        /// The property's minting-model collection label.
        collection: String,
        /// The property's registered name.
        name: String,
        /// The canonical backend already stored in the catalog.
        found_backend: String,
        /// The canonical value type already stored in the catalog.
        found_value_type: String,
        /// The backend declared by the requester.
        backend: String,
        /// The value type declared by the requester.
        value_type: String,
    },
    #[error("property '{name}' is already bound to another identity in '{collection}'")]
    PropertyNameTaken { collection: String, name: String },
    /// The events the derive minted for a model do not decode: the derive that built them and
    /// this crate encode an event differently.
    #[error("the minted events of model '{collection}' do not decode: {source}")]
    Mint {
        /// The source-level model label being bound.
        collection: String,
        source: bincode::Error,
    },
    #[error("invalid mint for '{collection}': {reason}")]
    InvalidMint { collection: String, reason: String },
    /// Committing the catalog transaction failed.
    #[error(transparent)]
    Mutation(
        /// The durable mutation failure.
        #[from]
        MutationError,
    ),
    /// Reading catalog or storage state failed.
    #[error(transparent)]
    Retrieval(
        /// The underlying catalog or storage read failure.
        #[from]
        RetrievalError,
    ),
}

impl From<crate::error::NodeHaltReason> for MintError {
    fn from(reason: crate::error::NodeHaltReason) -> Self { Self::Retrieval(reason.into()) }
}

impl From<crate::error::NodeDropped> for MintError {
    fn from(error: crate::error::NodeDropped) -> Self { Self::Retrieval(error.into()) }
}

/// Preserve an underlying retrieval failure without double-wrapping it.
impl From<MintError> for crate::error::RetrievalError {
    fn from(error: MintError) -> Self {
        match error {
            MintError::Retrieval(inner) => inner,
            other => crate::error::RetrievalError::Other(other.to_string()),
        }
    }
}

/// Preserve installation failures as mutation sources on write paths.
impl From<MintError> for crate::error::MutationError {
    fn from(error: MintError) -> Self { crate::error::MutationError::General(Box::new(error)) }
}

/// A typed accessor's failure is a failure to write the catalog row.
impl From<PropertyAccessError> for MintError {
    fn from(error: PropertyAccessError) -> Self { MintError::Mutation(error.into()) }
}

/// Catalog entities created by a local mint installation.
#[derive(Debug, Default)]
pub struct MintDefinitions {
    pub creates_models: Vec<(EntityId, SysModelRow)>,
    pub creates_properties: Vec<(EntityId, SysPropertyRow)>,
    pub creates_memberships: Vec<PlannedModelPropertyMembership>,
}

impl MintDefinitions {
    pub fn is_empty(&self) -> bool {
        self.creates_models.is_empty() && self.creates_properties.is_empty() && self.creates_memberships.is_empty()
    }
}

/// A model-property membership creation in a [`MintDefinitions`], resolved
/// to ids.
#[derive(Debug, Clone)]
pub struct PlannedModelPropertyMembership {
    /// The durable identity assigned to the membership entity.
    pub id: EntityId,
    /// The model receiving the property.
    pub model: EntityId,
    /// The property admitted to the model.
    pub property: EntityId,
    /// Whether entities of the model may omit the property.
    pub optional: bool,
}
