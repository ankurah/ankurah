use crate::{Boundary, ComponentData, EntityIdentity, StreamId, VerifiedSignature};

/// An event in stream order. By default, data can arrive before a signature
/// covers it. Only `Complete` indicates that the stream has ended.
#[derive(Clone, Debug)]
pub enum Event {
    StreamId(StreamId),
    /// The fields supplied for one entity. Other resident fields are unchanged.
    Write {
        entity: EntityIdentity,
        entry_point: bool,
        components: Vec<ComponentData>,
    },
    EntryPoint(EntityIdentity),
    Signature(VerifiedSignature),
    Complete(Boundary),
}
