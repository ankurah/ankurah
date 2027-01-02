mod candidate_changes;
mod comparison_index;
pub mod fetch_gap;
mod subscription;
mod subscription_state;
mod transaction;
mod update;
mod watcherset;

pub(crate) use self::{
    candidate_changes::CandidateChanges,
    subscription::{ReactorSubscription, ReactorSubscriptionId},
    transaction::ReactorTransaction,
    update::{MembershipChange, ReactorUpdate, ReactorUpdateItem},
    watcherset::WatcherSet,
};

use subscription_state::UpdateItemAccumulator;
use watcherset::QueryWatcher;

// Re-export fetch_gap items
pub(crate) use self::fetch_gap::GapFetcher;

use crate::{
    entity::Entity,
    error::{RetrievalError, SubscriptionError},
    indexing::{IndexDirection, IndexKeyPart, KeySpec, NullsOrder},
    reactor::{subscription::ReactorSubInner, subscription_state::Subscription, watcherset::WatcherOp},
    resultset::EntityResultSet,
    selection::filter::Filterable,
    value::{Value, ValueType},
};
use ankql::ast::Resolved;
use ankurah_proto::{self as proto};
use ankurah_signals::Wait;
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
};

/// Trait for entities that can be used in reactor notifications
pub trait AbstractEntity: Clone + std::fmt::Debug {
    fn memberships(&self) -> std::collections::BTreeSet<proto::ComponentId>;
    fn id(&self) -> proto::EntityId;
    fn value(&self, property: &ankql::ast::PropertyId) -> Option<Value>;
}

/// Authorization of one immutable outgoing live snapshot and its history.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum LiveAccess {
    Denied,
    State,
    StateAndEvents,
}

/// Local retrieval and read checks for a query's credential source.
// TODO: This is basically a thinner DynContextInner which we have to make tests simpler
// I'm not sure it's pulling weight. Consider renaming to QueryReadSource; this also enforces per-query read policy.
#[async_trait::async_trait]
pub trait LocalEntitySource<E: AbstractEntity + Filterable + Send + 'static = Entity>: Send + Sync + 'static {
    /// Recheck an entity before publishing it, including changes arriving after the initial fetch.
    fn can_read(&self, _entity: &E) -> bool { true }

    /// Only sources that can authorize an exact snapshot may publish to peers.
    fn live_access(&self, _state: &proto::EntityState, _events: &[proto::Attested<proto::Event>]) -> LiveAccess { LiveAccess::Denied }

    async fn fetch_entities_from_local(&self, selection: &ankql::ast::Selection<Resolved>) -> Result<Vec<E>, RetrievalError>;
}

/// A committed entity and the events to deliver with it.
pub trait ChangeNotification: std::fmt::Debug + std::fmt::Display {
    type Entity: AbstractEntity;
    type Event: Clone + std::fmt::Debug;

    fn into_parts(self) -> (Self::Entity, Vec<Self::Event>);
    fn entity(&self) -> &Self::Entity;
    fn events(&self) -> &[Self::Event];
}

/// Hook trait for performing actions before notification is sent
pub trait PreNotifyHook {
    fn is_current(&self, _version: u32) -> bool { true }
    fn pre_notify(&self, version: u32);
}

/// No-op implementation for unit type
impl PreNotifyHook for () {
    fn pre_notify(&self, _version: u32) {}
}

/// A Reactor is a collection of subscriptions, which are to be notified of changes to a set of entities
pub struct Reactor<
    E: AbstractEntity + Filterable + Send + 'static = Entity,
    Ev: Clone + Send + 'static = ankurah_proto::Attested<ankurah_proto::Event>,
>(Arc<ReactorInner<E, Ev>>);

struct ReactorInner<E: AbstractEntity + Filterable + Send + 'static, Ev> {
    subscriptions: std::sync::Mutex<HashMap<ReactorSubscriptionId, Subscription<E, Ev>>>,
    // Shared with all subscriptions to allow them to manage their own watchers
    watcher_set: Arc<std::sync::Mutex<WatcherSet>>,
    /// Serialize change delivery with query installation and clearing.
    /// Fetch and gap-fill I/O stay outside this lock.
    notify_lock: tokio::sync::Mutex<()>,
    closed: AtomicBool,
    #[cfg(test)]
    publication_pause: Mutex<Option<(proto::ComponentId, tokio::sync::oneshot::Sender<()>, tokio::sync::oneshot::Receiver<()>)>>,
}
// don't require Clone SE or PA, because we have an Arc
impl<E: AbstractEntity + Filterable + Send + 'static, Ev: Clone + Send + 'static> Clone for Reactor<E, Ev> {
    fn clone(&self) -> Self { Self(self.0.clone()) }
}

impl<E: AbstractEntity + Filterable + Send + 'static, Ev: Clone + Send + 'static> Reactor<E, Ev> {
    #[cfg(test)]
    fn new_test() -> Self { Self::new(ankurah_signals::Mut::new(true)) }

    /// Clear subscriptions when the owner stops running, without retaining the reactor while waiting.
    pub(crate) fn new(run: impl Wait<bool> + Send + Sync + 'static) -> Self {
        let reactor = Self(Arc::new(ReactorInner {
            subscriptions: Mutex::new(HashMap::new()),
            watcher_set: Arc::new(Mutex::new(WatcherSet::new())),
            notify_lock: tokio::sync::Mutex::new(()),
            closed: AtomicBool::new(false),
            #[cfg(test)]
            publication_pause: Mutex::new(None),
        }));
        let weak = Arc::downgrade(&reactor.0);
        crate::task::spawn(async move {
            run.wait_value(false).await;
            if let Some(inner) = weak.upgrade() {
                Self(inner).close().await;
            }
        });
        reactor
    }

    #[cfg(test)]
    pub(crate) fn pause_next_publication(
        &self,
        model: proto::ComponentId,
    ) -> (tokio::sync::oneshot::Receiver<()>, tokio::sync::oneshot::Sender<()>) {
        let (entered, observed) = tokio::sync::oneshot::channel();
        let (release, resume) = tokio::sync::oneshot::channel();
        assert!(self.0.publication_pause.lock().unwrap().replace((model, entered, resume)).is_none());
        (observed, release)
    }

    #[cfg(test)]
    async fn pause_publication_if_requested(&self, selection: &ankql::ast::Selection<Resolved>) {
        let pause = {
            let mut pause = self.0.publication_pause.lock().unwrap();
            if pause.as_ref().is_some_and(|(model, _, _)| selection.predicate.referenced_models().contains(model)) {
                pause.take()
            } else {
                None
            }
        };
        if let Some((_, entered, resume)) = pause {
            let _ = entered.send(());
            let _ = resume.await;
        }
    }

    /// Create a new subscription container
    pub fn subscribe(&self) -> ReactorSubscription<E, Ev> {
        let broadcast = ankurah_signals::broadcast::Broadcast::new();
        let subscription = Subscription::new(broadcast.clone(), self.0.watcher_set.clone());
        let subscription_id = subscription.id();
        let mut subscriptions = self.0.subscriptions.lock().unwrap();
        if !self.0.closed.load(Ordering::Acquire) {
            subscriptions.insert(subscription_id, subscription);
        }
        ReactorSubscription(Arc::new(ReactorSubInner { subscription_id, reactor: self.clone(), broadcast }))
    }

    /// Remove a subscription and all its predicates
    pub(crate) fn unsubscribe(&self, sub_id: ReactorSubscriptionId) -> Result<(), SubscriptionError> {
        let subscription = {
            let mut subscriptions = self.0.subscriptions.lock().unwrap();
            subscriptions.remove(&sub_id).ok_or(SubscriptionError::SubscriptionNotFound)?
        };

        // Get all queries for cleanup
        let queries = subscription.take_all_queries();

        // Remove all predicates from watchers
        let mut watcher_set = self.0.watcher_set.lock().unwrap();
        for (query_id, query_state) in queries {
            // Remove from index watcher (only if selection was set)
            if let Some(selection) = &query_state.selection {
                watcher_set.watch_predicate(&selection.predicate, (sub_id, query_id), WatcherOp::Remove);
            }
        }
        watcher_set.remove_subscription_entity_watchers(sub_id);

        Ok(())
    }

    /// Clone the private subscription registered under `id`.
    pub(crate) fn live_access(&self, id: ReactorSubscriptionId, item: &ReactorUpdateItem, state: &proto::EntityState) -> LiveAccess {
        let Some(subscription) = self.subscription(id) else { return LiveAccess::Denied };
        let mut access = LiveAccess::Denied;
        for source in subscription.live_sources(state.entity_id, &item.predicate_relevance) {
            match source.live_access(state, &item.events) {
                LiveAccess::StateAndEvents => return LiveAccess::StateAndEvents,
                LiveAccess::State => access = LiveAccess::State,
                LiveAccess::Denied => (),
            }
        }
        access
    }

    fn subscription(&self, id: ReactorSubscriptionId) -> Option<Subscription<E, Ev>> {
        self.0.subscriptions.lock().unwrap().get(&id).cloned()
    }

    /// Remove a predicate from a subscription
    pub fn remove_query(&self, subscription_id: ReactorSubscriptionId, query_id: proto::QueryId) -> Result<(), SubscriptionError> {
        let subscription = {
            let subscriptions = self.0.subscriptions.lock().unwrap();
            subscriptions.get(&subscription_id).cloned().ok_or(SubscriptionError::SubscriptionNotFound)?
        };

        // Remove the query from the subscription
        let query_state = subscription.remove_query(query_id).ok_or(SubscriptionError::PredicateNotFound)?;

        // Remove from watchers (only if selection was set)
        if let Some(selection) = &query_state.selection {
            let mut watcher_set = self.0.watcher_set.lock().unwrap();
            let watcher_id = (subscription_id, query_id);
            watcher_set.watch_predicate(&selection.predicate, watcher_id, WatcherOp::Remove);
        }
        Ok(())
    }

    /// Add entity subscriptions to a subscription
    pub fn add_entity_subscriptions(&self, subscription_id: ReactorSubscriptionId, entity_ids: impl IntoIterator<Item = proto::EntityId>) {
        let subscription = {
            let subscriptions = self.0.subscriptions.lock().unwrap();
            subscriptions.get(&subscription_id).cloned()
        };

        if let Some(subscription) = subscription {
            let mut watcher_set = self.0.watcher_set.lock().unwrap();
            for entity_id in entity_ids {
                subscription.add_entity_subscription(entity_id);
                watcher_set.add_entity_subscription(subscription_id, entity_id);
            }
        }
    }

    /// Remove entity subscriptions from a subscription
    pub fn remove_entity_subscriptions(
        &self,
        subscription_id: ReactorSubscriptionId,
        entity_ids: impl IntoIterator<Item = proto::EntityId>,
    ) {
        let mut subscriptions = self.0.subscriptions.lock().unwrap();
        let mut watcher_set = self.0.watcher_set.lock().unwrap();

        if let Some(subscription) = subscriptions.get_mut(&subscription_id) {
            for entity_id in entity_ids {
                subscription.remove_entity_subscription(entity_id);
                watcher_set.remove_entity_subscription(subscription_id, entity_id);
            }
        }
    }
}

/// Build KeySpec from Selection's ORDER BY clause with type inference from sample entities
pub(crate) fn build_key_spec_from_selection<E: AbstractEntity>(
    order_by: &[ankql::ast::OrderByItem<Resolved>],
    resultset: &EntityResultSet<E>,
) -> anyhow::Result<KeySpec<ankql::ast::PropertyId>> {
    let mut keyparts = Vec::new();

    let read = resultset.read();
    for item in order_by {
        // A resolved sort key names one property by its durable identity,
        // which is what the reactor's in-memory ordering keys on.
        let key = item.path.property_id();

        // Infer type from first non-null value in resultset entities
        let value_type = read.iter_entities().find_map(|(_, e)| e.value(&key).map(|v| ValueType::of(&v))).unwrap_or(ValueType::String); // TODO: Get type from system catalog instead of defaulting to String

        let direction: IndexDirection = match item.direction {
            ankql::ast::OrderDirection::Asc => IndexDirection::Asc,
            ankql::ast::OrderDirection::Desc => IndexDirection::Desc,
        };

        keyparts.push(IndexKeyPart { key, sub_path: None, direction, value_type, nulls: Some(NullsOrder::Last), collation: None });
    }

    Ok(KeySpec { keyparts })
}

impl<E: AbstractEntity + Filterable + Send + 'static, Ev: Clone + Send + 'static> Reactor<E, Ev> {
    /// Install or update a local query, notifying its owner before listeners.
    pub async fn upsert_query_and_notify<H: PreNotifyHook>(
        &self,
        subscription_id: ReactorSubscriptionId,
        query_id: proto::QueryId,
        selection: ankql::ast::Selection<Resolved>,
        node: Arc<dyn LocalEntitySource<E>>,
        resultset: EntityResultSet<E>,
        gap_fetcher: std::sync::Arc<dyn GapFetcher<E>>,
        version: u32,
        pre_notify_hook: H,
    ) -> anyhow::Result<()> {
        if !pre_notify_hook.is_current(version) {
            return Ok(());
        }
        let subscription = self.subscription(subscription_id).ok_or(SubscriptionError::SubscriptionNotFound)?;
        let inbox = subscription.watch_during_fetch(&selection.predicate);
        let mut included_entities = node.fetch_entities_from_local(&selection).await?;
        if !pre_notify_hook.is_current(version) {
            return Ok(());
        }

        let notify = self.0.notify_lock.lock().await;
        anyhow::ensure!(!self.0.closed.load(Ordering::Acquire), "reactor is closed");
        if !self.0.subscriptions.lock().unwrap().contains_key(&subscription_id) {
            return Err(SubscriptionError::SubscriptionNotFound.into());
        }

        if !pre_notify_hook.is_current(version) {
            return Ok(());
        }

        inbox.merge_into(&mut included_entities);
        let is_new = subscription.ensure_query_registered(query_id, || resultset.clone(), gap_fetcher, node);

        let mut reactor_update_items = Vec::new();
        subscription.update_query(query_id, selection.clone(), included_entities, version, &mut reactor_update_items)?;

        drop(notify);
        for entity in subscription.fill_query_gap(query_id, version).await {
            reactor_update_items.push_initial(&entity, query_id);
        }
        let _notify = self.0.notify_lock.lock().await;
        if !pre_notify_hook.is_current(version) {
            return Ok(());
        }

        resultset.set_loaded(true);
        pre_notify_hook.pre_notify(version);
        #[cfg(test)]
        self.pause_publication_if_requested(&selection).await;
        if is_new || !reactor_update_items.is_empty() {
            subscription.send_update(reactor_update_items);
        }

        Ok(())
    }

    async fn dispatch<C: ChangeNotification<Entity = E, Event = Ev>>(
        &self,
        changes: Vec<C>,
        generation: u64,
        affected: HashMap<proto::EntityId, HashSet<QueryWatcher>>,
    ) {
        let _notify_guard = self.0.notify_lock.lock().await;
        if self.0.closed.load(Ordering::Acquire) {
            return;
        }
        let changes: Arc<Vec<C>> = Arc::from(changes);

        tracing::debug!("Reactor.dispatch({} changes)", changes.len());

        // Stable subscription order keeps seeded simulations reproducible.
        let mut candidates_by_sub: BTreeMap<ReactorSubscriptionId, CandidateChanges<C>> = BTreeMap::new();
        {
            let watcher_set = self.0.watcher_set.lock().unwrap();
            let registered = watcher_set.registered_since(generation);
            for (offset, change) in changes.iter().enumerate() {
                let id = change.entity().id();
                let staged = affected.get(&id).into_iter().flatten().chain(&registered).copied();
                watcher_set.accumulate_interested_watchers(id, staged, offset, &changes, &mut candidates_by_sub);
            }
        }

        let evaluations = {
            let subscriptions = self.0.subscriptions.lock().unwrap();
            candidates_by_sub
                .into_iter()
                .filter_map(|(sub_id, candidates)| subscriptions.get(&sub_id).map(|subscription| (subscription.clone(), candidates)))
                .collect::<Vec<_>>()
        };

        for (subscription, candidates) in evaluations {
            subscription.evaluate_changes(candidates);
        }
    }

    /// Clear current subscription results and watchers when the owner stops running.
    pub(crate) async fn close(&self) {
        let _notify = self.0.notify_lock.lock().await;
        let subscriptions = {
            let mut subscriptions = self.0.subscriptions.lock().unwrap();
            self.0.closed.store(true, Ordering::Release);
            std::mem::take(&mut *subscriptions)
        };
        for subscription in subscriptions.into_values() {
            subscription.close();
        }
        self.0.watcher_set.lock().unwrap().clear();
    }
}

impl<E: AbstractEntity + Filterable + Send + 'static, Ev: Clone + Send + 'static> std::fmt::Debug for Reactor<E, Ev> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let watcher_set = self.0.watcher_set.lock().unwrap();
        let subscriptions = self.0.subscriptions.lock().unwrap();
        let (index_watchers, wildcard_watchers, entity_watchers) = watcher_set.debug_data();
        write!(
            f,
            "Reactor {{ subscriptions: {:?}, index_watchers: {:?}, wildcard_watchers: {:?}, entity_watchers: {:?} }}",
            subscriptions, index_watchers, wildcard_watchers, entity_watchers
        )
    }
}

impl<E: AbstractEntity + Filterable + Send + 'static, Ev: Clone + Send + 'static> std::fmt::Debug for Subscription<E, Ev> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Subscription {{ id: {:?}, queries: {} }}", self.id(), self.queries_len())
    }
}

#[cfg(test)]
mod tests {
    mod lifecycle;

    #[tokio::test]
    async fn node_halt_does_not_wait_for_result_clearing() {
        use crate::{
            node::Node,
            policy::{PermissiveAgent, DEFAULT_CONTEXT},
            test_utils::TestStorage,
        };
        let node = Node::new_durable(std::sync::Arc::new(TestStorage::default()), PermissiveAgent::new());
        node.wait_ready().await.unwrap();
        let query =
            node.context_async(DEFAULT_CONTEXT).await.unwrap().query_wait::<crate::schema::catalog::SysModelRow>("true").await.unwrap();
        assert!(query.loaded());

        let notify = node.reactor.0.notify_lock.lock().await;
        node.lifecycle.halt(crate::error::NodeHaltReason::CatalogLoad("fixture".into()));
        assert!(node.state().value().halt_reason().is_some());
        assert!(node.check_ready().is_err());
        assert!(query.loaded(), "clearing must wait for the publication lock");
        drop(notify);

        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while query.loaded() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    use super::*;
    use crate::selection::filter::Filterable;
    use ankurah_signals::Subscribe;
    use proto::{ComponentId, QueryId};
    use std::sync::Arc;

    /// A deterministic durable identity for a fixture field name.
    fn prop(name: &str) -> ankql::ast::PropertyId {
        let mut bytes = [0u8; 32];
        let n = name.as_bytes();
        let len = n.len().min(32);
        bytes[..len].copy_from_slice(&n[..len]);
        ankql::ast::PropertyId::EntityId(proto::EntityId::from_bytes(bytes))
    }

    /// Bind a parsed selection's names to the fixture identities.
    fn resolve_fixture(selection: ankql::ast::Selection<ankql::ast::Parsed>) -> ankql::ast::Selection<Resolved> {
        use crate::schema::resolver::{resolve_selection, ModelResolutionError, ModelResolver, ResolvedProperty};
        struct FixtureResolver;
        impl ModelResolver for FixtureResolver {
            fn resolve_property(&self, _model: &proto::ComponentId, name: &str) -> Result<Option<ResolvedProperty>, ModelResolutionError> {
                Ok(Some(ResolvedProperty { id: prop(name), value_type: crate::value::ValueType::String }))
            }
        }
        let model = proto::ComponentId::EntityId(proto::EntityId::from_bytes([0x77; 32]));
        resolve_selection(&model, &FixtureResolver, selection).unwrap()
    }

    /// Parse a fixture query and bind it, in one step.
    fn sel(query: &str) -> ankql::ast::Selection<Resolved> { resolve_fixture(ankql::parser::parse_selection(query).unwrap()) }

    pub fn watcher<T: Clone + Send + 'static>() -> (Box<dyn Fn(T) + Send + Sync>, Box<dyn Fn() -> Vec<T> + Send + Sync>) {
        let values = Arc::new(Mutex::new(Vec::new()));
        let accumulate = {
            let values = values.clone();
            Box::new(move |value: T| {
                values.lock().unwrap().push(value);
            })
        };

        let check = Box::new(move || values.lock().unwrap().drain(..).collect());

        (accumulate, check)
    }

    #[derive(Debug, Clone)]
    struct TestEntity {
        id: proto::EntityId,
        models: std::collections::BTreeSet<proto::ComponentId>,
        state: Arc<Mutex<HashMap<ankql::ast::PropertyId, String>>>,
    }
    impl Eq for TestEntity {}
    impl PartialEq for TestEntity {
        fn eq(&self, other: &Self) -> bool { self.id == other.id }
    }
    impl PartialOrd for TestEntity {
        fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> { Some(self.id.cmp(&other.id)) }
    }
    #[derive(Debug, Clone, PartialEq)]
    struct TestEvent {
        id: proto::EventId,
        changes: HashMap<String, String>,
    }
    impl TestEntity {
        fn new(name: &str, status: &str) -> Self {
            Self {
                id: proto::EntityId::random(),
                models: [proto::ComponentId::EntityId(proto::EntityId::from_bytes([1; 32]))].into(),
                state: Arc::new(Mutex::new(HashMap::from([(prop("name"), name.to_string()), (prop("status"), status.to_string())]))),
            }
        }
    }
    impl Filterable for TestEntity {
        fn is_member_of(&self, model: &ComponentId) -> Result<bool, crate::selection::filter::Error> { Ok(self.models.contains(model)) }
        fn value(&self, property: &ankql::ast::PropertyId) -> Option<crate::value::Value> {
            self.state.lock().unwrap().get(property).cloned().map(crate::value::Value::String)
        }
    }
    impl AbstractEntity for TestEntity {
        fn memberships(&self) -> std::collections::BTreeSet<proto::ComponentId> { self.models.clone() }
        fn id(&self) -> proto::EntityId { self.id }
        fn value(&self, property: &ankql::ast::PropertyId) -> Option<crate::value::Value> {
            self.state.lock().unwrap().get(property).cloned().map(crate::value::Value::String)
        }
    }

    /// Mock gap fetcher for testing
    struct MockGapFetcher {
        entities: Vec<TestEntity>,
    }

    impl MockGapFetcher {
        fn new() -> Self { Self { entities: Vec::new() } }
    }

    #[async_trait::async_trait]
    impl GapFetcher<TestEntity> for MockGapFetcher {
        async fn fetch_gap(
            &self,
            _selection: &ankql::ast::Selection<Resolved>,
            _last_entity: Option<&TestEntity>,
            _gap_size: usize,
        ) -> Result<Vec<TestEntity>, crate::error::RetrievalError> {
            // For testing, just return the pre-configured entities
            Ok(self.entities.clone())
        }
    }

    struct ReentrantGapFetcher {
        reactor: Reactor<TestEntity, TestEvent>,
        first: Mutex<Option<TestEntity>>,
        replacement: TestEntity,
    }

    #[async_trait::async_trait]
    impl GapFetcher<TestEntity> for ReentrantGapFetcher {
        async fn fetch_gap(
            &self,
            _selection: &ankql::ast::Selection<Resolved>,
            _last_entity: Option<&TestEntity>,
            _gap_size: usize,
        ) -> Result<Vec<TestEntity>, crate::error::RetrievalError> {
            // The first row stops matching after it was selected but before the fetch returns.
            let Some(entity) = self.first.lock().unwrap().take() else {
                return Ok(vec![self.replacement.clone()]);
            };
            let mut trx = self.reactor.transaction();
            trx.before_change(&entity);
            entity.state.lock().unwrap().insert(prop("status"), "done".into());
            trx.after_change(TestChange { entity: entity.clone(), events: vec![] });
            trx.commit().await;
            Ok(vec![entity])
        }
    }

    /// Mock node for testing
    struct MockNode {
        entities: Vec<TestEntity>,
    }

    #[async_trait::async_trait]
    impl LocalEntitySource<TestEntity> for MockNode {
        async fn fetch_entities_from_local(
            &self,
            _selection: &ankql::ast::Selection<Resolved>,
        ) -> Result<Vec<TestEntity>, crate::error::RetrievalError> {
            Ok(self.entities.clone())
        }
    }

    #[tokio::test]
    async fn one_entity_update_carries_all_matching_model_queries() {
        let reactor = Reactor::<TestEntity, TestEvent>::new_test();
        let subscription = reactor.subscribe();
        let (listener, changes) = watcher::<ReactorUpdate<TestEntity, TestEvent>>();
        let _guard = subscription.subscribe(listener);
        let a = ComponentId::EntityId(proto::EntityId::from_bytes([1; 32]));
        let b = ComponentId::EntityId(proto::EntityId::from_bytes([2; 32]));
        let mut entity = TestEntity::new("Shared", "pending");
        entity.models.insert(b);
        let queries = [(QueryId::new(), a), (QueryId::new(), b)];
        for (query, model) in queries {
            reactor
                .upsert_query_and_notify(
                    subscription.id(),
                    query,
                    ankql::ast::Predicate::member_of(model).into(),
                    Arc::new(MockNode { entities: vec![] }),
                    EntityResultSet::empty(),
                    Arc::new(MockGapFetcher::new()),
                    1,
                    (),
                )
                .await
                .unwrap();
        }
        changes();
        let event = TestEvent { id: proto::EventId::from_bytes([3; 32]), changes: HashMap::new() };
        let mut trx = reactor.transaction();
        trx.after_change(TestChange { entity: entity.clone(), events: vec![event.clone()] });
        trx.commit().await;
        let updates = changes();
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].items.len(), 1);
        let item = &updates[0].items[0];
        assert_eq!(item.entity.id, entity.id);
        assert_eq!(item.events, vec![event]);
        assert_eq!(item.predicate_relevance.len(), 2);
        for (query, _) in queries {
            assert!(item.predicate_relevance.iter().any(|(id, _)| *id == query));
        }
    }

    #[tokio::test]
    async fn test_initial_query_notification() {
        let reactor = Reactor::<TestEntity, TestEvent>::new_test();

        // Set up a subscription with a predicate that matches status="pending"
        let rsub = reactor.subscribe();
        let (w, check) = watcher::<ReactorUpdate<TestEntity, TestEvent>>();
        let _guard = rsub.subscribe(w);

        let query_id = QueryId::new();
        let selection: ankql::ast::Selection<Resolved> = sel("status = 'pending'");
        let entity1 = TestEntity::new("Test Album", "pending");
        let resultset: EntityResultSet<TestEntity> = EntityResultSet::empty();
        let mock_gap_fetcher = Arc::new(MockGapFetcher::new());
        let mock_node = MockNode { entities: vec![entity1.clone()] };

        // Add query using the reactor - this should send Initial notification
        reactor
            .upsert_query_and_notify(rsub.id(), query_id, selection, Arc::new(mock_node), resultset, mock_gap_fetcher, 1, ())
            .await
            .unwrap();

        // something like this
        assert_eq!(
            check(),
            vec![ReactorUpdate {
                items: vec![ReactorUpdateItem {
                    entity: entity1.clone(),
                    events: vec![],
                    predicate_relevance: vec![(query_id, MembershipChange::Initial)],
                }],
            }]
        );
    }

    #[tokio::test]
    async fn gap_fetch_can_reenter_the_reactor() {
        let reactor = Reactor::<TestEntity, TestEvent>::new_test();
        let subscription = reactor.subscribe();
        let query_id = QueryId::new();
        let selected = TestEntity::new("Selected", "pending");
        let replacement = TestEntity::new("Replacement", "pending");
        let resultset = EntityResultSet::empty();
        let node = MockNode { entities: vec![selected.clone()] };
        let stale = TestEntity::new("Stale", "pending");
        let gap_fetcher = Arc::new(ReentrantGapFetcher {
            reactor: reactor.clone(),
            first: Mutex::new(Some(stale.clone())),
            replacement: replacement.clone(),
        });
        let (listener, updates) = watcher();
        let _watch = subscription.subscribe(listener);

        reactor
            .upsert_query_and_notify(
                subscription.id(),
                query_id,
                sel("status = 'pending' LIMIT 1"),
                Arc::new(node),
                resultset.clone(),
                gap_fetcher,
                1,
                (),
            )
            .await
            .unwrap();

        let mut transaction = reactor.transaction();
        transaction.before_change(&selected);
        selected.state.lock().unwrap().insert(prop("status"), "done".to_owned());
        transaction.after_change(TestChange { entity: selected, events: vec![] });
        tokio::time::timeout(std::time::Duration::from_secs(1), transaction.commit())
            .await
            .expect("gap fetching must not hold the reactor gate");

        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while resultset.len() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the reentrant gap fill should complete");
        assert_eq!(resultset.keys().collect::<Vec<_>>(), vec![replacement.id]);
        assert!(updates().iter().flat_map(|update| &update.items).all(|item| item.entity.id != stale.id));
    }

    #[test]
    fn change_listener_can_create_and_drop_a_subscription() {
        let (finished, received) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
                let reactor = Reactor::<TestEntity, TestEvent>::new_test();
                let subscription = reactor.subscribe();
                let entity = TestEntity::new("Album", "pending");
                reactor
                    .upsert_query_and_notify(
                        subscription.id(),
                        QueryId::new(),
                        sel("status = 'pending'"),
                        Arc::new(MockNode { entities: vec![entity.clone()] }),
                        EntityResultSet::empty(),
                        Arc::new(MockGapFetcher::new()),
                        1,
                        (),
                    )
                    .await
                    .unwrap();
                let callback_reactor = reactor.clone();
                let _listener = subscription.subscribe(move |_update: ReactorUpdate<TestEntity, TestEvent>| {
                    drop(callback_reactor.subscribe());
                    finished.send(()).unwrap();
                });
                let mut trx = reactor.transaction();
                trx.before_change(&entity);
                entity.state.lock().unwrap().insert(prop("name"), "Renamed".into());
                trx.after_change(TestChange { entity, events: vec![] });
                trx.commit().await;
            });
        });
        received.recv_timeout(std::time::Duration::from_secs(2)).expect("query callbacks must not hold the subscriptions mutex");
    }

    #[tokio::test]
    async fn local_upsert_preserves_results_and_reports_membership_changes() {
        let reactor = Reactor::<TestEntity, TestEvent>::new_test();
        let subscription = reactor.subscribe();
        let query = QueryId::new();
        let pending = TestEntity::new("Pending", "pending");
        let done = TestEntity::new("Done", "done");
        let resultset = EntityResultSet::empty();
        let node = Arc::new(MockNode { entities: vec![pending.clone(), done.clone()] });
        let (listener, changes) = watcher::<ReactorUpdate<TestEntity, TestEvent>>();
        let _guard = subscription.subscribe(listener);
        let install = |selection, version| {
            reactor.upsert_query_and_notify(
                subscription.id(),
                query,
                selection,
                node.clone(),
                resultset.clone(),
                Arc::new(MockGapFetcher::new()),
                version,
                (),
            )
        };

        install(sel("status = 'pending'"), 1).await.unwrap();
        assert!(resultset.contains_key(&pending.id));
        assert_eq!(changes().len(), 1);
        install(sel("status = 'pending'"), 1).await.unwrap();
        assert!(changes().is_empty(), "re-activation must not reset an unchanged baseline");

        install(sel("status = 'done'"), 2).await.unwrap();
        assert!(!resultset.contains_key(&pending.id));
        assert!(resultset.contains_key(&done.id));
        let updates = changes();
        assert_eq!(updates.len(), 1);
        assert!(updates[0]
            .items
            .iter()
            .any(|item| { item.entity.id == pending.id && item.predicate_relevance == vec![(query, MembershipChange::Remove)] }));
        assert!(updates[0]
            .items
            .iter()
            .any(|item| { item.entity.id == done.id && item.predicate_relevance == vec![(query, MembershipChange::Initial)] }));

        reactor.close().await;
        assert_eq!(resultset.len(), 0);
        assert!(!resultset.is_loaded());
        changes();
        assert!(install(sel("status = 'done'"), 3).await.is_err());
        assert!(reactor.subscription(subscription.id()).is_none());
        assert_eq!(resultset.len(), 0);
        assert!(changes().is_empty());
    }

    // TODO: Add more test cases:
    // 4. Test consolidation of multiple predicates from the same subscription during dispatch
    // 5. Test that wildcard watchers work correctly
    // 6. Test index_watchers for field-specific comparisons
    // 7. Test proper cleanup when unsubscribing (all watchers removed)
    // 8. Test multiple subscriptions watching the same entity

    /// A ChangeNotification over the test entity/event types.
    #[derive(Debug, Clone)]
    struct TestChange {
        entity: TestEntity,
        events: Vec<TestEvent>,
    }
    impl std::fmt::Display for TestChange {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "TestChange({})", self.entity.id) }
    }
    impl ChangeNotification for TestChange {
        type Entity = TestEntity;
        type Event = TestEvent;
        fn into_parts(self) -> (Self::Entity, Vec<Self::Event>) { (self.entity, self.events) }
        fn entity(&self) -> &Self::Entity { &self.entity }
        fn events(&self) -> &[Self::Event] { &self.events }
    }

    /// Dispatch must emit across subscriptions in a stable, id-sorted order.
    ///
    /// Any emission order is semantically legal, but the C1 simulation audit requires the same
    /// inputs to reproduce an identical trace. candidates_by_sub is a BTreeMap keyed on
    /// ReactorSubscriptionId, so the order is a strict refinement (sorted by subscription id) and
    /// is identical across runs. Every subscription entity-subscribes to the same entity id, so a
    /// single change fans out to all of them and their relative emission order is observable.
    #[tokio::test]
    async fn dispatch_emits_in_stable_subscription_order() {
        // Shared observer: every subscription pushes its id here as its update is emitted.
        // Because Broadcast::send runs listeners synchronously and evaluate_changes emits before
        // returning (no gap fill for entity subscriptions), the push order equals the
        // candidates_by_sub iteration order.
        async fn run_once(shared_entity: &TestEntity) -> Vec<ReactorSubscriptionId> {
            let reactor = Reactor::<TestEntity, TestEvent>::new_test();
            let emission_order = Arc::new(Mutex::new(Vec::<ReactorSubscriptionId>::new()));

            // Several subscriptions, all watching the same entity by id. Both the ReactorSubscription
            // handles and the listen guards must stay alive for the whole run: dropping a
            // ReactorSubscription unsubscribes it, and dropping a guard detaches its listener.
            let mut subs = Vec::new();
            let mut guards = Vec::new();
            for _ in 0..5 {
                let rsub = reactor.subscribe();
                let sub_id = rsub.id();
                let order = emission_order.clone();
                let guard = rsub.subscribe(Box::new(move |_update: ReactorUpdate<TestEntity, TestEvent>| {
                    order.lock().unwrap().push(sub_id);
                }) as Box<dyn Fn(ReactorUpdate<TestEntity, TestEvent>) + Send + Sync>);
                reactor.add_entity_subscriptions(sub_id, [shared_entity.id]);
                guards.push(guard);
                subs.push(rsub);
            }

            // A single change on the shared entity fans out to every subscription.
            let mut trx = reactor.transaction();
            trx.after_change(TestChange { entity: shared_entity.clone(), events: vec![] });
            trx.commit().await;

            let observed = emission_order.lock().unwrap().clone();
            drop(guards);
            drop(subs);
            observed
        }

        let shared_entity = TestEntity::new("Album", "pending");
        let order1 = run_once(&shared_entity).await;
        let order2 = run_once(&shared_entity).await;

        assert_eq!(order1.len(), 5, "all subscriptions should be notified");

        // Within a run, the order is the ascending subscription-id sort (BTreeMap refinement),
        // not a HashMap-arbitrary order.
        let mut sorted1 = order1.clone();
        sorted1.sort();
        assert_eq!(order1, sorted1, "emission order must be sorted by subscription id");
        let mut sorted2 = order2.clone();
        sorted2.sort();
        assert_eq!(order2, sorted2, "emission order must be sorted by subscription id on the second run too");
    }
}
