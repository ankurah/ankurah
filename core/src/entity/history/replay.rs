use super::{EntityHistoryView, HistoryLayer};
use crate::{
    component::{Projection, Views},
    entity::{
        state::{EntityInnerState, EntityState},
        Entity,
    },
    error::RetrievalError,
    event_dag::EventLayer,
    value::Value,
};
use ankurah_proto::PropertyId;
use futures::{StreamExt, TryStreamExt};
use std::{collections::BTreeMap, future::Future, sync::Arc};

impl EntityHistoryView {
    /// Read up to `limit` versions from the current head, newest first.
    /// Each read-only view comes with its layer's events and stable key.
    ///
    /// The limit bounds the number of snapshots returned. Building the oldest
    /// one can still require events back to genesis. For events alone, use
    /// [`Self::layers`] to skip reconstruction.
    ///
    /// ```
    /// # use ankurah_core::{entity::EntityView, error::RetrievalError};
    /// # async fn example(album: &EntityView) -> Result<(), RetrievalError> {
    /// use ankurah_core::entity::Entity;
    ///
    /// for (layer, version) in album.history().snapshots::<Entity>(10).await? {
    ///     println!("{:?} {:?}", layer.key(), version.values()?);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn snapshots<P: Projection>(
        &self,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<(HistoryLayer, P::Views)>, RetrievalError>> + 'static {
        let layers = self.layers().take(limit);
        async move {
            let layers: Vec<_> = layers.try_collect().await?;
            let Some(latest) = layers.first() else { return Ok(Vec::new()) };
            let context = &latest.0.reader.context;
            context.0.schema_resolver().ensure_components_registered(&P::Views::components()).await?;

            // Keep the predecessor links live and build oldest first so each
            // newer layer can start at the snapshot we just reconstructed.
            let mut versions = Vec::with_capacity(layers.len());
            for layer in layers.iter().rev() {
                let view = layer.snapshot().await?.cast::<P::Views>(context)?;
                versions.push((layer.clone(), view));
            }
            versions.reverse();
            Ok(versions)
        }
    }
}

impl HistoryLayer {
    /// Reconstruct this version on first use. As with `Context::get`, select a
    /// component, `Entity`, or a tuple. All views share the same read-only snapshot.
    pub async fn get<P: Projection>(&self) -> Result<P::Views, RetrievalError> {
        let context = &self.0.reader.context;
        context.0.schema_resolver().ensure_components_registered(&P::Views::components()).await?;
        self.snapshot().await?.cast::<P::Views>(context)
    }

    /// Read one property at this version, without resolving a component.
    pub async fn get_property(&self, property: &PropertyId) -> Result<Option<Value>, RetrievalError> {
        Ok(self.snapshot().await?.property_value(property)?)
    }

    async fn snapshot(&self) -> Result<&Entity, RetrievalError> { self.0.snapshot.get_or_try_init(|| self.replay()).await }

    // Cached layers cover their entire frontier. Durable snapshots are keyed
    // by one event, so never use a single parent's state for a concurrent layer.
    async fn checkpoint(&self) -> Result<Option<EntityState>, RetrievalError> {
        if self.0.saturated.is_some() {
            return Ok(None);
        }
        if let Some(entity) = self.0.snapshot.get() {
            return Ok(Some(entity.with_state(EntityState::fork)?));
        }
        let Some((event, metadata)) = self.singleton() else { return Ok(None) };
        if !metadata.has_snapshot {
            return Ok(None);
        }
        let Some(snapshot) = self.0.reader.context.0.get_snapshot(&event.id()).await? else {
            // The snapshot was evicted after the layer was read.
            return Ok(None);
        };
        if snapshot.entity_id != self.0.reader.id || snapshot.state.head != self.0.frontier {
            return Err(RetrievalError::InvalidState("history snapshot does not match its event".into()));
        }
        Ok(Some(EntityState::new(EntityInnerState::from_state(&snapshot.state)?)))
    }

    async fn replay(&self) -> Result<Entity, RetrievalError> {
        let mut layers = Vec::new();
        let mut current = self.clone();
        let state = loop {
            if let Some(state) = current.checkpoint().await? {
                break state;
            }
            let previous = current.previous().await?;
            layers.push(current);
            let Some(previous) = previous else { break EntityState::empty() };
            current = previous;
        };

        // The walk already checked the context's access to each event and
        // grouped concurrent edits. Supply their parent links to the same
        // backends used for normal commits, applying each shared ancestor once.
        let mut parents = BTreeMap::new();
        for layer in &layers {
            for event in layer.events() {
                parents.insert(event.payload.id(), event.payload.parent.clone());
            }
        }
        let parents = Arc::new(parents);
        let forward: Vec<_> = layers
            .into_iter()
            .rev()
            .map(|layer| {
                let events = layer.events().iter().map(|event| event.payload.clone()).collect();
                EventLayer::new(Vec::new(), events, parents.clone())
            })
            .collect();
        state.apply_prepared_layers(&mut state.head(), &forward)?;
        Ok(Entity::from_snapshot(self.0.reader.id, state, self.0.reader.epoch))
    }
}
