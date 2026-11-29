use super::LockName;
use ankurah_proto::{Attested, EntityId, EntityState};
use std::collections::BTreeMap;
use thiserror::Error;

/// A failed storage transaction operation. Only `Conflict` permits an automatic retry.
#[derive(Debug, Error)]
pub enum TransactionError {
    /// No writes committed. Restart the entire transaction using these canonical states.
    /// `None` means the entity did not exist when checked. The map is empty for conflicts
    /// on other resources, such as a named lock's version or a detected database deadlock.
    #[error("storage transaction conflicted")]
    Conflict { observed: BTreeMap<EntityId, Option<Attested<EntityState>>> },

    #[error("storage transaction cannot continue after a failed operation")]
    Poisoned,

    #[error("invalid storage update: {0}")]
    InvalidUpdate(&'static str),

    #[error("lock {name:?} asked for after {after:?}: a transaction takes each lock name once, in ascending order")]
    LockOutOfOrder { name: LockName, after: LockName },

    /// An engine or preparation failure. This does not establish whether a commit landed.
    #[error(transparent)]
    Other(Box<dyn std::error::Error + Send + Sync>),
}

impl TransactionError {
    pub fn other(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self { Self::Other(error.into()) }
}

impl From<crate::error::MutationError> for TransactionError {
    fn from(error: crate::error::MutationError) -> Self {
        use crate::error::MutationError;
        match error {
            MutationError::Storage(error) => error,
            MutationError::General(error) | MutationError::UpdateFailed(error) => Self::Other(error),
            MutationError::WriteConflict => Self::Conflict { observed: BTreeMap::new() },
            MutationError::TransactionFailed => Self::Poisoned,
            MutationError::InvalidUpdate(message) => Self::InvalidUpdate(message),
            error => Self::other(error),
        }
    }
}

impl From<crate::error::RetrievalError> for TransactionError {
    fn from(error: crate::error::RetrievalError) -> Self { Self::other(error) }
}

impl From<bincode::Error> for TransactionError {
    fn from(error: bincode::Error) -> Self { Self::Other(error) }
}

impl From<tokio::task::JoinError> for TransactionError {
    fn from(error: tokio::task::JoinError) -> Self { Self::other(error) }
}

impl From<anyhow::Error> for TransactionError {
    fn from(error: anyhow::Error) -> Self { Self::other(error) }
}
