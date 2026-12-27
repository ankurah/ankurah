use super::{proxy::EntityProxy, Entity};
use crate::{context::Context, error::RetrievalError, event_dag::ordering::topo_sort_events, schema::NodeEpoch};
use ankurah_proto::{Attested, Clock, EntityId, Event, EventId, EventStructureError};
use ankurah_signals::{broadcast::Broadcast, CurrentObserver, Get, Listener, ListenerGuard, Peek, Signal, Subscribe, SubscriptionGuard};
use futures::{stream, stream::BoxStream, StreamExt, TryStreamExt};
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    sync::{Arc, Mutex, Weak},
};
use tokio::sync::OnceCell;

mod replay;

/// A reactive view of an entity's committed history.
///
/// The examples use an album that has already been committed, so it has a current layer.
///
/// # Walk the layers
///
/// [`Self::layers`] captures the current head and returns an async stream. Each
/// step can fetch events from storage or a peer. The walk starts at that head
/// and works back to genesis, grouping concurrent events at the same depth.
/// For values at several consecutive layers, use [`Self::snapshots`] to
/// reuse the work of reconstructing earlier versions.
///
/// ```
/// # use ankurah_core::{entity::EntityView, error::RetrievalError};
/// # async fn example(album: &EntityView) -> Result<(), RetrievalError> {
/// use futures::TryStreamExt;
///
/// let mut layers = album.history().layers();
/// while let Some(layer) = layers.try_next().await? {
///     for event in layer.events() {
///         println!("{:?}", event.payload.id());
///     }
/// }
/// # Ok(())
/// # }
/// ```
///
/// # Follow each branch back to its parents
///
/// Start with [`Self::current`]. [`HistoryLayer::branches`] gives each current tip
/// its own layer, even when the tips have different depths. Call
/// [`HistoryLayer::previous`] on each branch separately to find that event's
/// parents, then split those parents the same way.
///
/// This visits a shared ancestor once per path, so it appears under every
/// branch that leads to it.
///
/// ```
/// # use ankurah_core::entity::EntityView;
/// use ankurah_core::{entity::HistoryLayer, error::RetrievalError, signals::CallbackObserver, task};
/// use std::sync::Arc;
///
/// async fn visit(layer: HistoryLayer) -> Result<(), RetrievalError> {
///     for branch in layer.branches().await? {
///         let event = &branch.events()[0].payload;
///         println!("{} -> {}", event.id(), event.parent);
///         if let Some(parents) = branch.previous().await? {
///             Box::pin(visit(parents)).await?;
///         }
///     }
///     Ok(())
/// }
///
/// # async fn example(album: &EntityView) -> Result<(), RetrievalError> {
/// let current_layer = album.history().current().await?.unwrap();
/// visit(current_layer).await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct EntityHistoryView {
    context: Context,
    source: Source,
}

#[derive(Clone, Debug)]
enum Source {
    Committed(Entity),
    Creation(Arc<EntityProxy>),
}

impl Source {
    fn entity(&self) -> Option<Entity> {
        match self {
            Self::Committed(entity) => Some(entity.clone()),
            Self::Creation(proxy) => proxy.upstream().map(Entity::from_resident),
        }
    }

    fn broadcast(&self) -> &Broadcast {
        match self {
            Self::Committed(entity) => entity.broadcast(),
            Self::Creation(proxy) => proxy.committed_broadcast(),
        }
    }

    fn head(&self) -> Clock { self.entity().map(|entity| entity.head()).unwrap_or_default() }
}

/// A fixed position in a history walk. Clones share the events and any reconstructed state.
#[derive(Clone, Debug)]
pub struct HistoryLayer(Arc<Layer>);

// Walks and layers can outlive the history view without keeping a resident alive.
#[derive(Clone, Debug)]
struct HistoryReader {
    context: Context,
    id: EntityId,
    epoch: NodeEpoch,
}

#[derive(Debug)]
struct Layer {
    reader: HistoryReader,
    // Includes shallower tips, even when this step only visits a deeper branch.
    frontier: Clock,
    events: Vec<Attested<Event>>,
    // Reuse a predecessor the caller still holds without retaining the whole walk.
    previous: Mutex<Weak<Layer>>,
    snapshot: OnceCell<Entity>,
    saturated: Option<Arc<BTreeMap<EventId, usize>>>,
}

impl EntityHistoryView {
    /// Follow an entity through its originating context.
    pub async fn from_id(id: EntityId, context: &Context) -> Result<Self, RetrievalError> {
        Ok(context.0.get_entity(id, true).await?.history(context))
    }

    pub(super) fn new(entity: &Entity, context: &Context) -> Self {
        // Follow the resident directly during edits. Only a new creation needs
        // the proxy's redirect signal to start showing history after commit.
        let source = match entity.trx_proxy() {
            None => Source::Committed(entity.clone()),
            Some(proxy) => match proxy.upstream() {
                Some(resident) => Source::Committed(Entity::from_resident(resident)),
                None => Source::Creation(proxy.clone()),
            },
        };
        Self { context: context.clone(), source }
    }

    /// Capture the committed head now and load its layer when awaited.
    /// A new entity returns `None` until it commits. Use [`HistoryLayer::branches`]
    /// to follow each tip of the captured head independently.
    pub fn current(&self) -> impl Future<Output = Result<Option<HistoryLayer>, RetrievalError>> + Send + 'static {
        CurrentObserver::track(self);
        let captured = self.source.entity().map(|entity| (HistoryReader::new(&self.context, &entity), entity.head()));
        async move {
            let Some((reader, head)) = captured else { return Ok(None) };
            HistoryLayer::load(&reader?, head, None).await
        }
    }

    /// Walk from the current head back to genesis, visiting concurrent events at the
    /// same depth together. A failed read yields one error and ends the walk.
    /// Retry with [`HistoryLayer::previous`] on the last layer or start a new walk.
    /// Use `futures::TryStreamExt::try_next` to advance one layer at a time.
    pub fn layers(&self) -> BoxStream<'static, Result<HistoryLayer, RetrievalError>> {
        enum Step<F> {
            Current(F),
            Previous(HistoryLayer),
        }
        stream::try_unfold(Step::Current(self.current()), |step| async move {
            let next = match step {
                Step::Current(current) => current.await?,
                Step::Previous(layer) => layer.previous().await?,
            };
            Ok(next.map(|layer| (layer.clone(), Step::Previous(layer))))
        })
        .boxed()
    }

    /// Find the original creation event with its stored attestations, which may be empty.
    pub async fn genesis(&self) -> Result<Attested<Event>, RetrievalError> {
        let mut layers = self.layers();
        while let Some(layer) = layers.try_next().await? {
            if let Some(genesis) = layer.events().iter().find(|event| event.payload.is_entity_create()) {
                return Ok(genesis.clone());
            }
        }
        Err(RetrievalError::InvalidState("entity history has no genesis".into()))
    }
}

impl HistoryReader {
    fn new(context: &Context, entity: &Entity) -> Result<Self, RetrievalError> {
        context.0.schema_resolver().check_same_node(None, entity)?;
        Ok(Self { context: context.clone(), id: entity.id(), epoch: entity.node_epoch() })
    }

    async fn read(&self, generation: u32, ids: BTreeSet<EventId>) -> Result<Vec<Attested<Event>>, RetrievalError> {
        let events = self.context.0.get_events(ids).await?;
        for event in &events {
            if event.payload.entity_id != self.id {
                return Err(RetrievalError::InvalidState("unexpected entity in event history".into()));
            }
            let known = event.payload.generation();
            if known != generation {
                return Err(EventStructureError::GenerationMismatch { event: event.payload.id(), claimed: generation, known }.into());
            }
        }
        Ok(events)
    }

    // At the generation limit, parents and children can have the same rank.
    // Recover depth once for the saturated part of this walk only.
    async fn saturated_depths(&self, ids: &BTreeSet<EventId>) -> Result<BTreeMap<EventId, usize>, RetrievalError> {
        let mut pending = ids.clone();
        let mut seen = ids.clone();
        let mut events = Vec::new();
        while !pending.is_empty() {
            let batch = self.read(u32::MAX, std::mem::take(&mut pending)).await?;
            for event in &batch {
                for (generation, id) in &event.payload.parent {
                    if *generation == u32::MAX && seen.insert(id.clone()) {
                        pending.insert(id.clone());
                    }
                }
            }
            events.extend(batch);
        }
        let mut depths = BTreeMap::new();
        for event in topo_sort_events(events)? {
            let depth = event.payload.parent.ids().filter_map(|id| depths.get(id)).max().map_or(0, |d| d + 1);
            depths.insert(event.payload.id(), depth);
        }
        Ok(depths)
    }
}

impl Signal for EntityHistoryView {
    fn listen(&self, listener: Listener) -> ListenerGuard { self.source.broadcast().reference().listen(listener).into() }
    fn broadcast_id(&self) -> ankurah_signals::BroadcastId { self.source.broadcast().id() }
}

impl Peek<Clock> for EntityHistoryView {
    fn peek(&self) -> Clock { self.source.head() }
}

impl Get<Clock> for EntityHistoryView {
    fn get(&self) -> Clock {
        CurrentObserver::track(self);
        self.peek()
    }
}

impl Subscribe<Clock> for EntityHistoryView {
    fn subscribe<F>(&self, listener: F) -> SubscriptionGuard
    where F: ankurah_signals::subscribe::IntoSubscribeListener<Clock> {
        let listener = listener.into_subscribe_listener();
        let source = self.source.clone();
        SubscriptionGuard::new(self.listen(Arc::new(move |_| listener(source.head()))))
    }
}

impl HistoryLayer {
    /// The attested events at this depth, in no particular order.
    pub fn events(&self) -> &[Attested<Event>] { &self.0.events }

    /// Stable across walks. The complete frontier distinguishes layers that display
    /// the same events but include different changes on a shorter branch.
    pub fn key(&self) -> &[(u32, EventId)] { self.0.frontier.entries() }

    /// Step back one generation together, preserving tips on shorter branches.
    /// At genesis there is no predecessor.
    pub async fn previous(&self) -> Result<Option<Self>, RetrievalError> {
        if let Some(layer) = self.0.previous.lock().unwrap().upgrade() {
            return Ok(Some(Self(layer)));
        }
        let frontier = if self.0.frontier.len() == 1 {
            self.events()[0].payload.parent.clone()
        } else {
            let visited: BTreeSet<_> = self.events().iter().map(|event| event.payload.id()).collect();
            let older = self.key().iter().filter(|(_, id)| !visited.contains(id));
            let parents = self.events().iter().flat_map(|event| &event.payload.parent);
            let mut frontier = Clock::new(older.chain(parents).cloned().collect::<Vec<_>>())?;
            self.remove_covered_parents(&mut frontier).await?;
            frontier
        };
        let previous = Self::load(&self.0.reader, frontier, self.0.saturated.clone()).await?;
        if let Some(layer) = &previous {
            *self.0.previous.lock().unwrap() = Arc::downgrade(&layer.0);
        }
        Ok(previous)
    }

    // Only a merge can introduce a parent below the next layer. Another
    // branch may already include that parent. Trace the other tips just far
    // enough to decide, keeping unrelated shorter branches in the frontier.
    async fn remove_covered_parents(&self, frontier: &mut Clock) -> Result<(), RetrievalError> {
        let rank = |(generation, id): &(u32, EventId)| {
            let depth = self.0.saturated.as_ref().and_then(|depths| depths.get(id)).copied().unwrap_or(0);
            (*generation, depth)
        };
        // Batch concurrent merges together so shared ancestry is read once.
        let mut pending = BTreeMap::<_, BTreeSet<_>>::new();
        let mut floor = (u32::MAX, usize::MAX);
        for event in self.events() {
            let parents = &event.payload.parent;
            if parents.len() < 2 {
                continue;
            }
            let oldest = parents.entries().iter().map(rank).min().unwrap();
            for tip in frontier.entries() {
                if rank(tip) > oldest && !parents.contains(&tip.1) {
                    pending.entry(rank(tip)).or_default().insert(tip.1.clone());
                    floor = floor.min(oldest);
                }
            }
        }
        while let Some(((generation, _), ids)) = pending.pop_last() {
            for event in self.0.reader.read(generation, ids).await? {
                for parent in &event.payload.parent {
                    let (claimed, id) = parent;
                    if let Some(known) = frontier.generation_of(id) {
                        if *claimed != known {
                            return Err(EventStructureError::GenerationMismatch { event: id.clone(), claimed: *claimed, known }.into());
                        }
                        frontier.remove(id);
                    }
                    if rank(parent) > floor {
                        pending.entry(rank(parent)).or_default().insert(id.clone());
                    }
                }
            }
        }
        Ok(())
    }

    /// Follow each tip independently, including tips at different depths. To explore
    /// a merge's parents separately, split its [`Self::previous`] layer.
    pub async fn branches(&self) -> Result<Vec<Self>, RetrievalError> {
        if self.0.frontier.len() == 1 {
            return Ok(vec![self.clone()]);
        }
        // The deepest events are already here. Batch only the missing shorter tips.
        let mut events = self.events().to_vec();
        let present: BTreeSet<_> = events.iter().map(|event| event.payload.id()).collect();
        let mut missing = BTreeMap::<u32, BTreeSet<_>>::new();
        for (generation, id) in &self.0.frontier {
            if !present.contains(id) {
                missing.entry(*generation).or_default().insert(id.clone());
            }
        }
        for (generation, ids) in missing {
            events.extend(self.0.reader.read(generation, ids).await?);
        }
        Ok(events
            .into_iter()
            .map(|event| Self::new(&self.0.reader, Clock::singleton(&event.payload), vec![event], self.0.saturated.clone()))
            .collect())
    }

    async fn load(
        reader: &HistoryReader,
        frontier: Clock,
        saturated: Option<Arc<BTreeMap<EventId, usize>>>,
    ) -> Result<Option<Self>, RetrievalError> {
        let Some(generation) = frontier.max_generation() else { return Ok(None) };
        let mut ids: BTreeSet<_> = frontier.entries().iter().filter(|(g, _)| *g == generation).map(|(_, id)| id.clone()).collect();
        let saturated = if generation == u32::MAX {
            let depths = match saturated {
                Some(depths) => depths,
                None => Arc::new(reader.saturated_depths(&ids).await?),
            };
            let max = ids.iter().map(|id| depths[id]).max().unwrap();
            ids.retain(|id| depths[id] == max);
            Some(depths)
        } else {
            None
        };
        let events = reader.read(generation, ids).await?;
        Ok(Some(Self::new(reader, frontier, events, saturated)))
    }

    fn new(
        reader: &HistoryReader,
        frontier: Clock,
        events: Vec<Attested<Event>>,
        saturated: Option<Arc<BTreeMap<EventId, usize>>>,
    ) -> Self {
        Self(Arc::new(Layer { reader: reader.clone(), frontier, events, previous: Mutex::default(), snapshot: OnceCell::new(), saturated }))
    }
}

#[cfg(test)]
mod tests;
