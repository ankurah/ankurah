use crate::entity::LocalTrxEntity;
use crate::error::RetrievalError;
use crate::property::{PropertyError, PropertyId};

/// Prepare a field without mutation, then initialize its backend with the prepared value.
pub trait InitializeWith<T> {
    /// The checked, owned value used during initialization, without repeating conversion.
    type Prepared;
    /// Validate and prepare before any component membership or field is changed.
    fn prepare(value: &T) -> Result<Self::Prepared, PropertyError>;
    /// Apply a prepared field. All fields and property bindings must be prepared first.
    fn initialize_with(entity: &LocalTrxEntity, property: PropertyId, value: Self::Prepared) -> Result<(), PropertyAccessError>;
}

/// A failure accessing a property through a live node or transaction.
#[derive(Debug, thiserror::Error)]
#[cfg_attr(feature = "uniffi", derive(uniffi::Error))]
#[cfg_attr(feature = "uniffi", uniffi(flat_error))]
pub enum PropertyAccessError {
    #[error(transparent)]
    Property(#[from] PropertyError),
    #[error("retrieval error: {0}")]
    RetrievalError(#[from] RetrievalError),
    #[error("property backend mutation failed: {0}")]
    MutationError(Box<crate::error::MutationError>),
    #[error("transaction is no longer alive")]
    TransactionClosed,
    #[error("entity is still in an uncommitted transaction")]
    Uncommitted,
    #[error("entity snapshot is read-only")]
    ReadOnlySnapshot,
    #[error("field '{field}' of component '{component}' is not resolved under this entity's node epoch")]
    Unresolved { component: &'static str, field: &'static str },
}
impl PartialEq for PropertyAccessError {
    fn eq(&self, other: &Self) -> bool { self.to_string() == other.to_string() }
}
impl From<PropertyAccessError> for std::fmt::Error {
    fn from(_: PropertyAccessError) -> Self { Self }
}
#[cfg(feature = "wasm")]
impl From<PropertyAccessError> for wasm_bindgen::JsValue {
    fn from(error: PropertyAccessError) -> Self { Self::from_str(&error.to_string()) }
}

/// The storage backend for a Core field. The derive uses this name in the
/// property descriptor. Without Core it reads the name from the same
/// backend's derive configuration.
pub trait ActiveType {
    const BACKEND: &'static str;
}

pub trait FromLocalTrxEntity: Sized {
    fn from_local_entity(property: PropertyId, entity: &LocalTrxEntity) -> Result<Self, PropertyAccessError>;
}

impl From<crate::error::MutationError> for PropertyAccessError {
    fn from(error: crate::error::MutationError) -> Self { Self::MutationError(Box::new(error)) }
}
