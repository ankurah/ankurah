use crate::error::{InadmissibleEvent, MutationError, NodeDropped, RetrievalError, StateError};
use crate::policy::AccessDenied;
use crate::storage;

/// A failure while applying or committing a core transaction.
#[derive(Debug, thiserror::Error)]
#[cfg_attr(feature = "uniffi", derive(uniffi::Error))]
#[cfg_attr(feature = "uniffi", uniffi(flat_error))]
pub enum TransactionError {
    /// Storage refused the operation or failed to complete it. Conflicts retain the observed states.
    #[error(transparent)]
    Storage(#[from] storage::TransactionError),
    /// Event application, validation, authorization, or transaction lifecycle failure.
    #[error(transparent)]
    Mutation(MutationError),
}

impl From<MutationError> for TransactionError {
    fn from(error: MutationError) -> Self {
        match error {
            MutationError::Storage(error) => Self::Storage(error),
            error => Self::Mutation(error),
        }
    }
}

impl From<TransactionError> for MutationError {
    fn from(error: TransactionError) -> Self {
        match error {
            TransactionError::Storage(error) => Self::Storage(error),
            TransactionError::Mutation(error) => error,
        }
    }
}

impl From<RetrievalError> for TransactionError {
    fn from(error: RetrievalError) -> Self { MutationError::from(error).into() }
}

impl From<StateError> for TransactionError {
    fn from(error: StateError) -> Self { Self::Mutation(error.into()) }
}

impl From<crate::property::PropertyError> for TransactionError {
    fn from(error: crate::property::PropertyError) -> Self { Self::Mutation(error.into()) }
}

impl From<NodeDropped> for TransactionError {
    fn from(error: NodeDropped) -> Self { Self::Mutation(error.into()) }
}

impl From<AccessDenied> for TransactionError {
    fn from(error: AccessDenied) -> Self { Self::Mutation(error.into()) }
}

impl From<ankurah_proto::EventStructureError> for TransactionError {
    fn from(error: ankurah_proto::EventStructureError) -> Self { Self::Mutation(error.into()) }
}

impl From<InadmissibleEvent> for TransactionError {
    fn from(error: InadmissibleEvent) -> Self { Self::Mutation(error.into()) }
}

#[cfg(feature = "wasm")]
impl From<TransactionError> for wasm_bindgen::JsValue {
    fn from(error: TransactionError) -> Self { error.to_string().into() }
}
