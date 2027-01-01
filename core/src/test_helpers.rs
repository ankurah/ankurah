//! Test seams and direct access to internal handlers. Feature-gated; never
//! compiled into a normal build.

pub mod map_conformance;

use crate::internal::prelude::*;

pub use crate::node::handler::commit_transaction;

/// Apply a fixture event as a direct extension of its parent clock, using the
/// same comparison and layer construction as entity application. No storage I/O.
pub fn apply_backend_event(backend: &dyn crate::property::backend::PropertyBackend, event: &proto::Event) -> Result<(), MutationError> {
    use futures::FutureExt;
    struct Incoming<'a>(&'a proto::Event);
    #[async_trait::async_trait]
    impl crate::retrieval::GetEvents for Incoming<'_> {
        async fn get_event(&self, id: &proto::EventId) -> Result<proto::Event, RetrievalError> {
            if *id == self.0.id() {
                Ok(self.0.clone())
            } else {
                Err(RetrievalError::EventNotFound(id.clone()))
            }
        }
        async fn event_stored(&self, _: &proto::EventId) -> Result<bool, RetrievalError> { Ok(false) }
    }
    async {
        let layers = crate::event_dag::EventLayers::prepare(&Incoming(event), &[event], &event.parent).await?;
        for layer in layers.layers() {
            backend.apply_layer(layer)?;
        }
        Ok(())
    }
    .now_or_never()
    .expect("fixture comparison has no asynchronous I/O")
}

/// Commit a backend's staged fixture values under a deterministic genesis event.
/// Storage tests can use the returned event's clock when constructing a snapshot.
pub fn commit_backend<B: crate::property::backend::PropertyBackend>(backend: &B, seed: u8) -> Result<proto::Event, MutationError> {
    let operations = proto::OperationSet::from_backends(std::collections::BTreeMap::from([(
        B::property_backend_name().to_owned(),
        backend.to_operations()?.unwrap_or_default(),
    )]));
    let event = proto::Event::genesis_from_parts([seed; 32], 0, proto::AuthorId::Unknown, operations);
    apply_backend_event(backend, &event)?;
    Ok(event)
}
