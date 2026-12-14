use ankurah_core_types::{EntityId, PropertyError};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("stream writer is sealed")]
    Closed,
    #[error("stream writer failed or an accepted operation was canceled")]
    Failed,
    #[error("stream I/O: {0}")]
    Io(#[from] std::io::Error),
    #[error("incomplete stream")]
    Incomplete,
    #[error("invalid stream: {0}")]
    Invalid(&'static str),
    #[error("stream limit exceeded: {0}")]
    Limit(&'static str),
    #[error("no entity ID for component or property: {0}")]
    Unbound(&'static str),
    #[error("component {0} was supplied more than once in one write")]
    DuplicateComponent(EntityId),
    #[error("property {0} was supplied more than once in one component")]
    DuplicateProperty(EntityId),
    #[error("incompatible values for property {0} on this entity")]
    ConflictingProperty(EntityId),
    #[error("a local reference belongs to another stream")]
    ForeignReference,
    #[error("the reference target is absent from this stream")]
    MissingEntity,
    #[error("component {0} is absent")]
    MissingComponent(EntityId),
    #[error("required components are not understood: {0:?}")]
    NotUnderstood(Vec<EntityId>),
    #[error("property conversion: {0}")]
    Property(#[from] PropertyError),
    #[error("signature is invalid")]
    InvalidSignature,
    #[error("the stream ended with data not covered by the required signer")]
    MissingSignature,
    #[error("the required signer has not signed this complete stream")]
    MissingFinalSignature,
}

/// A completed failure returns the supplied sink. Its output may be partial.
pub struct FinishError<S> {
    pub sink: S,
    pub error: Error,
}
impl<S> std::fmt::Debug for FinishError<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FinishError").field("error", &self.error).finish_non_exhaustive()
    }
}
impl<S> std::fmt::Display for FinishError<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { self.error.fmt(f) }
}
impl<S> std::error::Error for FinishError<S> {}
