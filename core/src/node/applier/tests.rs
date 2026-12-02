use super::*;
use crate::{
    entity::Entity,
    error::LineageError,
    policy::PermissiveAgent,
    property::backend::{lww::LWWBackend, PropertyBackend},
    reactor::ChangeNotification,
    retrieval::LocalEventGetter,
    test_utils::{store_ahead_of_resident, TestStorage},
    value::Value,
};
use ankurah_signals::Subscribe;
use proto::{
    AuthorId, Clock, EntityId, Event, EventId, EventStructureError, Membership, ModelId, Operation, OperationSet, PropertyId, State,
};
use std::sync::{mpsc, Arc};

fn model_a() -> ModelId { ModelId::EntityId(EntityId::from_bytes([1; 32])) }
fn model_b() -> ModelId { ModelId::EntityId(EntityId::from_bytes([2; 32])) }
fn property() -> PropertyId { PropertyId::EntityId(EntityId::from_bytes([3; 32])) }

fn value_operation(value: &str) -> anyhow::Result<Operation> {
    let backend = LWWBackend::new();
    backend.set(property(), Some(Value::String(value.into())));
    Ok(Operation::Backend { backend: "lww".into(), operations: backend.to_operations()?.unwrap() })
}

struct Fixture {
    node: Node<TestStorage, PermissiveAgent>,
    storage: Arc<TestStorage>,
    events: LocalEventGetter<TestStorage>,
    genesis: Event,
    entity: Entity,
}

impl Fixture {
    async fn new() -> anyhow::Result<Self> {
        let storage = Arc::new(TestStorage::default());
        let node = Node::new(storage.clone(), PermissiveAgent::new());
        node.system.wait_loaded().await?;
        let events = LocalEventGetter::new(storage.clone(), false);
        let genesis = Event::genesis(
            Some(EntityId::from_bytes([4; 32])),
            AuthorId::Unknown,
            OperationSet(vec![Operation::Membership(Membership::Add(model_a())), value_operation("initial")?]),
        );
        events.stage_event(genesis.clone());
        let (entity, _) =
            NodeApplier::apply_and_commit_events(&node, &EntityId::from_bytes([5; 32]), &[Attested::opt(genesis.clone(), None)], &events)
                .await?
                .unwrap()
                .into_parts();
        Ok(Self { node, storage, events, genesis, entity })
    }

    async fn commit_event(&self, event: Event) -> anyhow::Result<()> {
        self.events.stage_event(event.clone());
        NodeApplier::apply_and_commit_events(&self.node, &EntityId::from_bytes([5; 32]), &[Attested::opt(event, None)], &self.events)
            .await?;
        Ok(())
    }

    async fn apply_snapshot(&self, ingress: SnapshotIngress, state: State, event: Event) -> Result<(), MutationError> {
        let states = LocalStateGetter::new(self.storage.clone());
        let state = proto::StateFragment { state, attestations: Default::default() };
        let peer = EntityId::from_bytes([5; 32]);
        match ingress {
            SnapshotIngress::Snapshot => {
                let delta = proto::EntityDelta { entity_id: self.entity.id(), content: proto::DeltaContent::StateSnapshot { state } };
                NodeApplier::apply_delta(&self.node, &peer, delta, &self.events, &states).await?;
            }
            SnapshotIngress::StateAndEvent | SnapshotIngress::DivergedStateAndEvent => {
                let update = proto::SubscriptionUpdateItem {
                    entity_id: self.entity.id(),
                    content: proto::UpdateContent::StateAndEvent(state, vec![Attested::opt(event, None).into()]),
                    predicate_relevance: vec![],
                };
                NodeApplier::apply_update(&self.node, &peer, update, &self.events, &states).await?;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum SnapshotIngress {
    Snapshot,
    StateAndEvent,
    DivergedStateAndEvent,
}

/// The ingresses that carry events from a peer.
#[derive(Clone, Copy, Debug)]
enum EventIngress {
    EventOnly,
    StateAndEvent,
    EventBridge,
}

impl Fixture {
    /// Deliver `events` for the fixture's entity through `ingress`, a state update carrying the current state.
    async fn deliver(&self, ingress: EventIngress, events: Vec<Event>) -> Result<Option<EntityChange>, MutationError> {
        let peer = EntityId::from_bytes([5; 32]);
        let states = LocalStateGetter::new(self.storage.clone());
        let fragments = events.into_iter().map(|event| Attested::opt(event, None).into()).collect();
        let content = match ingress {
            EventIngress::EventOnly => proto::UpdateContent::EventOnly(fragments),
            EventIngress::StateAndEvent => proto::UpdateContent::StateAndEvent(
                proto::StateFragment { state: self.entity.to_state()?, attestations: Default::default() },
                fragments,
            ),
            EventIngress::EventBridge => {
                let delta =
                    proto::EntityDelta { entity_id: self.entity.id(), content: proto::DeltaContent::EventBridge { events: fragments } };
                return NodeApplier::apply_delta(&self.node, &peer, delta, &self.events, &states).await;
            }
        };
        let update = proto::SubscriptionUpdateItem { entity_id: self.entity.id(), content, predicate_relevance: vec![] };
        NodeApplier::apply_update(&self.node, &peer, update, &self.events, &states).await
    }
}

#[tokio::test]
async fn first_snapshot_initializes_an_entity_without_its_events() -> anyhow::Result<()> {
    let source = Fixture::new().await?;
    let storage = Arc::new(TestStorage::default());
    let node = Node::new(storage.clone(), PermissiveAgent::new());
    node.system.wait_loaded().await?;
    let state = source.storage.get_state(source.entity.id()).await?.payload.state;
    assert!(!state.head.is_empty());
    let delta = proto::EntityDelta {
        entity_id: source.entity.id(),
        content: proto::DeltaContent::StateSnapshot {
            state: proto::StateFragment { state: state.clone(), attestations: Default::default() },
        },
    };
    storage.fail_next_commit();
    let failed = NodeApplier::apply_delta(
        &node,
        &EntityId::from_bytes([5; 32]),
        delta.clone(),
        &LocalEventGetter::new(storage.clone(), false),
        &LocalStateGetter::new(storage.clone()),
    )
    .await;
    assert!(failed.is_err());
    assert!(node.entities.get(&source.entity.id()).is_none());
    assert!(matches!(storage.get_state(source.entity.id()).await, Err(RetrievalError::EntityNotFound(_))));

    let change = NodeApplier::apply_delta(
        &node,
        &EntityId::from_bytes([5; 32]),
        delta,
        &LocalEventGetter::new(storage.clone(), false),
        &LocalStateGetter::new(storage.clone()),
    )
    .await?
    .expect("the first snapshot initializes the entity");
    let (entity, _) = change.into_parts();
    assert_eq!(entity.to_state()?, state);
    assert_eq!(storage.get_state(entity.id()).await?.payload.state, state);
    assert_eq!(node.entities.get(&entity.id()), Some(entity));
    Ok(())
}

#[tokio::test]
async fn first_snapshot_retries_a_commit_conflict_without_observed_entity_states() -> anyhow::Result<()> {
    let source = Fixture::new().await?;
    let storage = Arc::new(TestStorage::default());
    let node = Node::new(storage.clone(), PermissiveAgent::new());
    node.system.wait_loaded().await?;
    let state = source.entity.to_state()?;
    let delta = proto::EntityDelta {
        entity_id: source.entity.id(),
        content: proto::DeltaContent::StateSnapshot {
            state: proto::StateFragment { state: state.clone(), attestations: Default::default() },
        },
    };
    storage.conflict_next_commit();
    let change =
        NodeApplier::apply_delta(&node, &EntityId::from_bytes([5; 32]), delta, &NoEventReads, &LocalStateGetter::new(storage.clone()))
            .await?
            .expect("the retried snapshot creates the entity");
    assert_eq!(storage.refused_commits(), 1);
    assert_eq!(change.entity().to_state()?, state);
    assert_eq!(storage.get_state(source.entity.id()).await?.payload.state, state);
    Ok(())
}

#[tokio::test]
async fn first_snapshot_publication_keeps_a_readers_later_snapshot_without_history_reads() -> anyhow::Result<()> {
    let source = Fixture::new().await?;
    let id = source.entity.id();
    let first = source.entity.to_state()?;
    let later = Event::update(id, first.head.clone(), AuthorId::Unknown, OperationSet(vec![value_operation("later")?]));
    source.commit_event(later.clone()).await?;
    let latest = source.entity.to_state()?;
    let storage = Arc::new(TestStorage::default());
    let node = Node::new(storage.clone(), PermissiveAgent::new());
    node.system.wait_loaded().await?;
    let states = LocalStateGetter::new(storage.clone());
    let delta = proto::EntityDelta {
        entity_id: id,
        content: proto::DeltaContent::StateSnapshot {
            state: proto::StateFragment { state: first.clone(), attestations: Default::default() },
        },
    };
    let (entered, entered_rx) = tokio::sync::oneshot::channel();
    let (release, release_rx) = tokio::sync::oneshot::channel();
    *storage.hold_after_commit.lock().unwrap() = Some((entered, release_rx));
    let peer = EntityId::from_bytes([5; 32]);
    let pending = NodeApplier::apply_delta(&node, &peer, delta, &NoEventReads, &states);
    let read = async {
        entered_rx.await?;
        let mut transaction = storage.transaction();
        transaction.set_state(&first.head, &Attested::from(proto::EntityState { entity_id: id, state: latest.clone() })).await?;
        transaction.commit().await?;
        let (_, resident) = node.entities.with_state(&states, &NoEventReads, id, latest.clone()).await?;
        *storage.reject_state_read.lock().unwrap() = Some(id);
        release.send(()).unwrap();
        anyhow::Ok(resident)
    };
    let (published, resident) = tokio::join!(pending, read);
    let resident = resident?;
    let change = published?.expect("the original creation still needs notification");
    *storage.reject_state_read.lock().unwrap() = None;
    assert_eq!(change.entity(), &resident);
    assert_eq!(resident.to_state()?, latest);
    assert_eq!(storage.get_state(id).await?.payload.state, latest);
    assert!(storage.get_events(vec![later.id()]).await?.is_empty(), "the newer tip's payload is not available");
    Ok(())
}

#[tokio::test]
async fn adopted_snapshot_rejects_false_parent_generations_without_changing_the_resident() -> anyhow::Result<()> {
    let fixture = Fixture::new().await?;
    let older = Event::update(fixture.entity.id(), Clock::singleton(&fixture.genesis), AuthorId::Unknown, OperationSet::default());
    let sibling = Event::update(fixture.entity.id(), Clock::singleton(&fixture.genesis), AuthorId::Unknown, OperationSet::default());
    let newer = Event::update(fixture.entity.id(), Clock::singleton(&sibling), AuthorId::Unknown, OperationSet::default());
    fixture.commit_event(older.clone()).await?;
    fixture.commit_event(sibling).await?;
    fixture.commit_event(newer.clone()).await?;
    let before = fixture.entity.to_state()?;
    assert_eq!(before.head, Clock::from_events([&older, &newer]));
    // Both false claims for the older parent leave the update's generation at 4.
    for claimed in [1, 3] {
        let forged = Event::update(
            fixture.entity.id(),
            Clock::new(vec![(claimed, older.id()), (newer.generation(), newer.id())])?,
            AuthorId::Unknown,
            OperationSet::default(),
        );
        assert_eq!(forged.generation(), 4);
        let mut snapshot = before.clone();
        snapshot.head = Clock::singleton(&forged);
        let error = fixture.apply_snapshot(SnapshotIngress::StateAndEvent, snapshot, forged.clone()).await.unwrap_err();
        assert!(
            matches!(
                &error,
                MutationError::EventStructure(EventStructureError::GenerationMismatch { event: parent, claimed: c, known: 2 })
                    if parent == &older.id() && *c == claimed
            ),
            "{error}"
        );
        assert_eq!(fixture.entity.to_state()?, before);
        assert_eq!(fixture.storage.get_state(fixture.entity.id()).await?.payload.state, before);
        assert!(fixture.storage.get_events(vec![forged.id()]).await?.is_empty());
    }

    let honest = Event::update(fixture.entity.id(), before.head.clone(), AuthorId::Unknown, OperationSet::default());
    let mut snapshot = before;
    snapshot.head = Clock::singleton(&honest);
    fixture.apply_snapshot(SnapshotIngress::StateAndEvent, snapshot.clone(), honest.clone()).await?;
    assert_eq!(fixture.entity.to_state()?, snapshot);
    assert_eq!(fixture.storage.get_state(fixture.entity.id()).await?.payload.state, snapshot);
    assert_eq!(fixture.storage.get_events(vec![honest.id()]).await?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn first_snapshot_checks_cargo_against_local_or_carried_parents_but_allows_missing_history() -> anyhow::Result<()> {
    let source = Fixture::new().await?;
    for parent_source in ["local", "carried", "missing"] {
        let storage = Arc::new(TestStorage::default());
        let node = Node::new(storage.clone(), PermissiveAgent::new());
        node.system.wait_loaded().await?;
        if parent_source == "local" {
            cache(&storage, &[&source.genesis]).await?;
        }
        let forged =
            Event::update(source.entity.id(), Clock::new(vec![(2, source.genesis.id())])?, AuthorId::Unknown, OperationSet::default());
        let mut snapshot = source.entity.to_state()?;
        snapshot.head = Clock::singleton(&forged);
        let mut cargo = vec![Attested::from(forged.clone()).into()];
        if parent_source == "carried" {
            cargo.push(Attested::from(source.genesis.clone()).into());
        }
        let update = proto::SubscriptionUpdateItem {
            entity_id: source.entity.id(),
            content: proto::UpdateContent::StateAndEvent(
                proto::StateFragment { state: snapshot.clone(), attestations: Default::default() },
                cargo,
            ),
            predicate_relevance: vec![],
        };
        // A first snapshot must not ask its event getter for missing history; the generation check is local-only.
        let result = NodeApplier::apply_update(
            &node,
            &EntityId::from_bytes([5; 32]),
            update,
            &NoEventReads,
            &LocalStateGetter::new(storage.clone()),
        )
        .await;
        if parent_source == "missing" {
            result?;
            assert_eq!(storage.get_state(source.entity.id()).await?.payload.state, snapshot);
            assert_eq!(storage.get_events(vec![forged.id()]).await?.len(), 1);
        } else {
            let error = result.unwrap_err();
            assert!(
                matches!(error, MutationError::EventStructure(EventStructureError::GenerationMismatch { claimed: 2, known: 1, .. })),
                "{parent_source}: {error}"
            );
            assert!(node.entities.get(&source.entity.id()).is_none());
            assert!(matches!(storage.get_state(source.entity.id()).await, Err(RetrievalError::EntityNotFound(_))));
            assert!(storage.get_events(vec![forged.id()]).await?.is_empty());
        }
    }
    Ok(())
}

#[tokio::test]
async fn snapshot_event_consistency_is_checked_before_persistence_and_publication() -> anyhow::Result<()> {
    let source = Fixture::new().await?;
    let initial = source.entity.to_state()?;
    let first = Event::update(source.entity.id(), initial.head.clone(), AuthorId::Unknown, OperationSet::default());
    let tip = Event::update(source.entity.id(), Clock::singleton(&first), AuthorId::Unknown, OperationSet(vec![value_operation("tip")?]));
    let stray = Event::update(source.entity.id(), initial.head.clone(), AuthorId::Unknown, OperationSet(vec![value_operation("stray")?]));
    source.commit_event(first.clone()).await?;
    source.commit_event(tip.clone()).await?;
    let snapshot = source.entity.to_state()?;

    for existing in [false, true] {
        let storage = Arc::new(TestStorage::default());
        let node = Node::new(storage.clone(), PermissiveAgent::new());
        node.system.wait_loaded().await?;
        let events = LocalEventGetter::new(storage.clone(), false);
        events.stage_event(source.genesis.clone());
        let states = LocalStateGetter::new(storage.clone());
        let resident = if existing {
            NodeApplier::save_new_entity(
                &node,
                &EntityId::from_bytes([5; 32]),
                &Attested::from(proto::EntityState { entity_id: source.entity.id(), state: initial.clone() }),
                &[],
                &events,
                &states,
            )
            .await?
        } else {
            None
        };
        let (notifications, observed) = mpsc::channel();
        let _listener = resident.as_ref().map(|entity| entity.broadcast().reference().listen(notifications));
        let update = |carried: Vec<Attested<Event>>| proto::SubscriptionUpdateItem {
            entity_id: source.entity.id(),
            content: proto::UpdateContent::StateAndEvent(
                proto::StateFragment { state: snapshot.clone(), attestations: Default::default() },
                carried.into_iter().map(Into::into).collect(),
            ),
            predicate_relevance: vec![],
        };
        // The stray event is a sibling of first, so the snapshot does not include it.
        let error = NodeApplier::apply_update(
            &node,
            &EntityId::from_bytes([5; 32]),
            update(vec![tip.clone().into(), stray.clone().into(), first.clone().into()]),
            &events,
            &states,
        )
        .await
        .unwrap_err();
        assert!(matches!(error, MutationError::InvalidEvent), "{error}");
        assert!(storage.get_events(vec![first.id(), tip.id(), stray.id()]).await?.is_empty());
        if let Some(resident) = &resident {
            assert_eq!(resident.to_state()?, initial);
            assert_eq!(storage.get_state(source.entity.id()).await?.payload.state, initial);
            assert!(matches!(observed.try_recv(), Err(mpsc::TryRecvError::Empty)));
        } else {
            assert!(node.entities.get(&source.entity.id()).is_none());
            assert!(matches!(storage.get_state(source.entity.id()).await, Err(RetrievalError::EntityNotFound(_))));
        }

        // A carried ancestor is valid even though only its descendant remains in the head.
        let change = NodeApplier::apply_update(
            &node,
            &EntityId::from_bytes([5; 32]),
            update(vec![tip.clone().into(), first.clone().into()]),
            &events,
            &states,
        )
        .await?
        .expect("the snapshot was adopted");
        assert_eq!(change.events(), &[Attested::from(first.clone()), Attested::from(tip.clone())]);
        assert_eq!(change.entity().to_state()?, snapshot);
        assert_eq!(storage.get_state(source.entity.id()).await?.payload.state, snapshot);
    }
    Ok(())
}

struct NoEventReads;

#[async_trait::async_trait]
impl crate::retrieval::GetEvents for NoEventReads {
    async fn get_event(&self, _: &EventId) -> Result<Event, RetrievalError> { panic!("this path must not fetch events") }
    async fn event_stored(&self, _: &EventId) -> Result<bool, RetrievalError> { panic!("this path must not fetch events") }
}

impl SuspenseEvents for NoEventReads {
    fn stage_event(&self, _: Event) {}
}

async fn assert_failed_snapshot_keeps_resident(ingress: SnapshotIngress) -> anyhow::Result<()> {
    let fixture = Fixture::new().await?;
    let incoming = Event::update(
        fixture.entity.id(),
        fixture.entity.head(),
        AuthorId::Unknown,
        OperationSet(vec![value_operation("incoming")?, Operation::Membership(Membership::Add(model_b()))]),
    );
    fixture.events.stage_event(incoming.clone());
    let candidate = RemoteTrxEntity::edit(&fixture.entity)?;
    candidate.apply_events(&fixture.events, std::slice::from_ref(&Attested::from(incoming.clone()))).await?;
    let snapshot = candidate.to_state()?;
    if matches!(ingress, SnapshotIngress::DivergedStateAndEvent) {
        let local = Event::update(fixture.entity.id(), fixture.entity.head(), AuthorId::Unknown, OperationSet::default());
        fixture.commit_event(local).await?;
    }

    let retained = fixture.entity.clone();
    let before = retained.to_state()?;
    let before_values = retained.values()?;
    let (notifications, observed) = mpsc::channel();
    let _listener = retained.broadcast().reference().listen(notifications);
    let (entered, entered_rx) = tokio::sync::oneshot::channel();
    let (release, release_rx) = tokio::sync::oneshot::channel();
    *fixture.storage.hold_commit.lock().unwrap() = Some((entered, release_rx));
    fixture.storage.fail_next_commit();

    let mut applying = Box::pin(fixture.apply_snapshot(ingress, snapshot.clone(), incoming.clone()));
    assert!(futures::poll!(&mut applying).is_pending());
    entered_rx.await?;
    assert_eq!(retained.to_state()?, before);
    assert_eq!(retained.values()?, before_values);
    assert!(matches!(observed.try_recv(), Err(mpsc::TryRecvError::Empty)));
    assert_eq!(fixture.storage.get_state(retained.id()).await?.payload.state, before);

    release.send(()).unwrap();
    let error = applying.await.unwrap_err();
    assert!(
        matches!(&error, MutationError::Storage(crate::storage::TransactionError::Other(cause))
        if cause.to_string() == "test storage commit failed"),
        "{error}"
    );
    assert_eq!(retained.to_state()?, before);
    assert_eq!(retained.values()?, before_values);
    assert!(matches!(observed.try_recv(), Err(mpsc::TryRecvError::Empty)));
    assert_eq!(fixture.storage.get_state(retained.id()).await?.payload.state, before);
    assert!(fixture.storage.get_events(vec![incoming.id()]).await?.is_empty());
    assert!(!fixture.storage.list_materializations().await?.contains(&model_b()));

    // The same listener must see the successful retry, proving it stayed attached.
    fixture.apply_snapshot(ingress, snapshot, incoming).await?;
    assert_eq!(observed.try_recv()?, ());
    assert!(matches!(observed.try_recv(), Err(mpsc::TryRecvError::Empty)));
    assert!(retained.has_membership(&model_b()));
    assert_eq!(retained.values()?, vec![(property(), Some(Value::String("incoming".into())))]);
    assert_eq!(fixture.storage.get_state(retained.id()).await?.payload.state, retained.to_state()?);
    Ok(())
}

#[tokio::test]
async fn snapshot_commit_failure_keeps_retained_entity_and_listener_unchanged() -> anyhow::Result<()> {
    assert_failed_snapshot_keeps_resident(SnapshotIngress::Snapshot).await
}

#[tokio::test]
async fn state_and_event_commit_failure_keeps_retained_entity_and_listener_unchanged() -> anyhow::Result<()> {
    assert_failed_snapshot_keeps_resident(SnapshotIngress::StateAndEvent).await
}

#[tokio::test]
async fn divergent_state_and_event_commit_failure_keeps_retained_entity_and_listener_unchanged() -> anyhow::Result<()> {
    assert_failed_snapshot_keeps_resident(SnapshotIngress::DivergedStateAndEvent).await
}

#[tokio::test]
async fn snapshot_retry_merges_the_carried_chain_after_a_concurrent_commit() -> anyhow::Result<()> {
    let fixture = Fixture::new().await?;
    let first = Event::update(fixture.entity.id(), fixture.entity.head(), AuthorId::Unknown, OperationSet::default());
    let second = Event::update(fixture.entity.id(), Clock::singleton(&first), AuthorId::Unknown, OperationSet::default());
    let last =
        Event::update(fixture.entity.id(), Clock::singleton(&second), AuthorId::Unknown, OperationSet(vec![value_operation("incoming")?]));
    let events = vec![Attested::from(first), Attested::from(second), Attested::from(last.clone())];
    let candidate = RemoteTrxEntity::edit(&fixture.entity)?;
    candidate.apply_events(&fixture.events, &events).await?;
    let update = proto::SubscriptionUpdateItem {
        entity_id: fixture.entity.id(),
        content: proto::UpdateContent::StateAndEvent(
            proto::StateFragment { state: candidate.to_state()?, attestations: Default::default() },
            events.iter().cloned().map(Into::into).collect(),
        ),
        predicate_relevance: vec![],
    };
    let (entered, entered_rx) = tokio::sync::oneshot::channel();
    let (release, release_rx) = tokio::sync::oneshot::channel();
    *fixture.storage.hold_set_state.lock().unwrap() = Some((entered, release_rx));
    let mut applying = Box::pin(async {
        NodeApplier::apply_update(
            &fixture.node,
            &EntityId::from_bytes([5; 32]),
            update,
            &fixture.events,
            &LocalStateGetter::new(fixture.storage.clone()),
        )
        .await
    });
    assert!(futures::poll!(&mut applying).is_pending());
    entered_rx.await?;

    // Advance storage and the resident after adoption, but before its expected-head check at commit.
    let local = Event::update(
        fixture.entity.id(),
        fixture.entity.head(),
        AuthorId::Unknown,
        OperationSet(vec![Operation::Membership(Membership::Add(model_b()))]),
    );
    fixture.commit_event(local.clone()).await?;
    assert!(fixture.storage.get_events(events.iter().map(|event| event.payload.id()).collect()).await?.is_empty());
    let (notifications, observed) = mpsc::channel();
    let _listener = fixture.entity.broadcast().reference().listen(notifications);
    release.send(()).unwrap();
    // Replaying only the snapshot tip would jump from generation 2 to 4 and fail with BeyondHead.
    let change = applying.await?.expect("the carried events merged");

    assert_eq!(fixture.entity.head(), Clock::from_events([&local, &last]));
    assert_eq!(fixture.entity.values()?, vec![(property(), Some(Value::String("incoming".into())))]);
    assert!(fixture.entity.has_membership(&model_b()));
    assert_eq!(fixture.storage.get_state(fixture.entity.id()).await?.payload.state, fixture.entity.to_state()?);
    assert_eq!(fixture.storage.get_events(events.iter().map(|event| event.payload.id()).collect()).await?.len(), 3);
    assert_eq!(change.events(), events);
    assert_eq!(observed.try_recv()?, ());
    assert!(matches!(observed.try_recv(), Err(mpsc::TryRecvError::Empty)));
    Ok(())
}

#[tokio::test]
async fn snapshot_retry_does_not_notify_for_events_a_concurrent_commit_already_applied() -> anyhow::Result<()> {
    let fixture = Fixture::new().await?;
    let incoming =
        Event::update(fixture.entity.id(), fixture.entity.head(), AuthorId::Unknown, OperationSet(vec![value_operation("incoming")?]));
    let candidate = RemoteTrxEntity::edit(&fixture.entity)?;
    candidate.apply_events(&fixture.events, &[incoming.clone().into()]).await?;
    let snapshot = candidate.to_state()?;
    let update = proto::SubscriptionUpdateItem {
        entity_id: fixture.entity.id(),
        content: proto::UpdateContent::StateAndEvent(
            proto::StateFragment { state: snapshot.clone(), attestations: Default::default() },
            vec![Attested::from(incoming.clone()).into()],
        ),
        predicate_relevance: vec![],
    };
    let (entered, entered_rx) = tokio::sync::oneshot::channel();
    let (release, release_rx) = tokio::sync::oneshot::channel();
    *fixture.storage.hold_set_state.lock().unwrap() = Some((entered, release_rx));
    let mut applying = Box::pin(async {
        NodeApplier::apply_update(
            &fixture.node,
            &EntityId::from_bytes([5; 32]),
            update,
            &fixture.events,
            &LocalStateGetter::new(fixture.storage.clone()),
        )
        .await
    });
    assert!(futures::poll!(&mut applying).is_pending());
    entered_rx.await?;
    fixture.commit_event(incoming.clone()).await?;
    let (notifications, observed) = mpsc::channel();
    let _listener = fixture.entity.broadcast().reference().listen(notifications);
    release.send(()).unwrap();
    assert!(applying.await?.is_none());

    assert!(matches!(observed.try_recv(), Err(mpsc::TryRecvError::Empty)));
    assert_eq!(fixture.entity.to_state()?, snapshot);
    assert_eq!(fixture.storage.get_state(fixture.entity.id()).await?.payload.state, snapshot);
    assert_eq!(fixture.storage.get_events(vec![incoming.id()]).await?, vec![Attested::from(incoming)]);
    Ok(())
}

#[tokio::test]
async fn snapshot_retry_without_events_keeps_the_divergent_resident() -> anyhow::Result<()> {
    let fixture = Fixture::new().await?;
    let incoming =
        Event::update(fixture.entity.id(), fixture.entity.head(), AuthorId::Unknown, OperationSet(vec![value_operation("incoming")?]));
    fixture.events.stage_event(incoming.clone());
    let candidate = RemoteTrxEntity::edit(&fixture.entity)?;
    candidate.apply_events(&fixture.events, &[incoming.clone().into()]).await?;
    let delta = proto::EntityDelta {
        entity_id: fixture.entity.id(),
        content: proto::DeltaContent::StateSnapshot {
            state: proto::StateFragment { state: candidate.to_state()?, attestations: Default::default() },
        },
    };
    let (entered, entered_rx) = tokio::sync::oneshot::channel();
    let (release, release_rx) = tokio::sync::oneshot::channel();
    *fixture.storage.hold_set_state.lock().unwrap() = Some((entered, release_rx));
    let mut applying = Box::pin(async {
        NodeApplier::apply_delta(
            &fixture.node,
            &EntityId::from_bytes([5; 32]),
            delta,
            &fixture.events,
            &LocalStateGetter::new(fixture.storage.clone()),
        )
        .await
    });
    assert!(futures::poll!(&mut applying).is_pending());
    entered_rx.await?;
    let local = Event::update(fixture.entity.id(), fixture.entity.head(), AuthorId::Unknown, OperationSet::default());
    fixture.commit_event(local).await?;
    let before = fixture.entity.to_state()?;
    let (notifications, observed) = mpsc::channel();
    let _listener = fixture.entity.broadcast().reference().listen(notifications);
    release.send(()).unwrap();

    // An initially divergent bare snapshot is ignored too: a retry must make the same decision.
    assert!(applying.await?.is_none());
    assert_eq!(fixture.entity.to_state()?, before);
    assert_eq!(fixture.storage.get_state(fixture.entity.id()).await?.payload.state, before);
    assert!(fixture.storage.get_events(vec![incoming.id()]).await?.is_empty());
    assert!(matches!(observed.try_recv(), Err(mpsc::TryRecvError::Empty)));
    Ok(())
}

/// Another node sharing this storage stored the update first, so storage refuses this node's write. The resident takes
/// in what storage holds, the update with it, and its readers hear of it then; the retry has nothing left to announce.
#[tokio::test]
async fn an_update_another_node_already_stored_reaches_a_resident_behind_storage() -> anyhow::Result<()> {
    for ingress in [EventIngress::EventOnly, EventIngress::StateAndEvent, EventIngress::EventBridge] {
        let fixture = Fixture::new().await?;
        let id = fixture.entity.id();
        let update = Event::update(id, fixture.entity.head(), AuthorId::Unknown, OperationSet(vec![value_operation("stored")?]));
        let stored = store_ahead_of_resident(&fixture.storage, &fixture.entity, std::slice::from_ref(&update)).await?;
        let subscription = fixture.node.reactor.subscribe();
        subscription.add_entity_subscriptions([id]);
        let (updates, heard) = mpsc::channel();
        let _guard = subscription.subscribe(move |update| updates.send(update).unwrap());

        let change = fixture.deliver(ingress, vec![update]).await?;

        assert!(change.is_none(), "{ingress:?}: the resident took the update when storage refused the write");
        assert_eq!(fixture.entity.to_state()?, stored, "{ingress:?}");
        assert_eq!(fixture.storage.get_state(id).await?.payload.state, stored, "{ingress:?}");
        let heard: Vec<_> = heard.try_iter().flat_map(|update| update.items).map(|item| item.entity.id()).collect();
        assert_eq!(heard, vec![id], "{ingress:?}");
    }
    Ok(())
}

/// While a delivery's first write waits, a read loads what storage holds into the resident without telling the reactor.
/// Storage refuses the write. The resident's readers still hear what storage holds, before the delivery is tried again.
#[tokio::test]
async fn readers_hear_what_storage_holds_though_a_read_loaded_it_silently() -> anyhow::Result<()> {
    let fixture = Fixture::new().await?;
    let id = fixture.entity.id();
    let theirs = Event::update(id, fixture.entity.head(), AuthorId::Unknown, OperationSet(vec![value_operation("stored")?]));
    let stored = store_ahead_of_resident(&fixture.storage, &fixture.entity, std::slice::from_ref(&theirs)).await?;
    let delivered = Event::update(id, fixture.entity.head(), AuthorId::Unknown, OperationSet(vec![value_operation("delivered")?]));
    let subscription = fixture.node.reactor.subscribe();
    subscription.add_entity_subscriptions([id]);
    let (updates, heard) = mpsc::channel();
    let _guard = subscription.subscribe(move |update: crate::reactor::ReactorUpdate| updates.send(update).unwrap());
    let (entered, entered_rx) = tokio::sync::oneshot::channel();
    let (release, release_rx) = tokio::sync::oneshot::channel();
    *fixture.storage.hold_set_state.lock().unwrap() = Some((entered, release_rx));

    let delivering = fixture.deliver(EventIngress::EventOnly, vec![delivered]);
    let read = async {
        entered_rx.await?;
        fixture.node.entities.with_state(&LocalStateGetter::new(fixture.storage.clone()), &fixture.events, id, stored.clone()).await?;
        release.send(()).unwrap();
        anyhow::Ok(())
    };
    let (delivery, read) = tokio::join!(delivering, read);
    read?;
    delivery?;

    assert_eq!(fixture.storage.refused_commits(), 1, "storage refused the delivery's first write");
    let heard: Vec<_> = heard.try_iter().flat_map(|update| update.items).map(|item| (item.entity.id(), item.events.len())).collect();
    assert_eq!(heard, vec![(id, 0)], "the reactor heard what storage holds when the resident caught up");
    Ok(())
}

/// The node holds a resident, but storage has since lost the entity. Storage refuses a received update's write, and
/// applying it fails, since an entity the fork was made from must still be in storage.
#[tokio::test]
async fn a_received_update_for_an_entity_storage_no_longer_holds_is_refused() -> anyhow::Result<()> {
    for ingress in [EventIngress::EventOnly, EventIngress::StateAndEvent, EventIngress::EventBridge] {
        let fixture = Fixture::new().await?;
        let id = fixture.entity.id();
        fixture.storage.delete_all().await?;
        let update = Event::update(id, fixture.entity.head(), AuthorId::Unknown, OperationSet(vec![value_operation("update")?]));

        let error = fixture.deliver(ingress, vec![update]).await.err();

        assert!(
            matches!(&error, Some(MutationError::RetrievalError(RetrievalError::EntityNotFound(missing))) if *missing == id),
            "{ingress:?}: {error:?}"
        );
        assert!(matches!(fixture.storage.get_state(id).await, Err(RetrievalError::EntityNotFound(_))), "{ingress:?}");
    }
    Ok(())
}

/// The resident is behind storage, which holds a state that holds all of a snapshot delivered without events. Storage
/// refuses the snapshot's write; the resident takes in what storage holds, and its readers hear of it then. The retry
/// finds the snapshot older than the resident, and writes nothing.
#[tokio::test]
async fn a_bare_snapshot_storage_holds_all_of_brings_a_resident_behind_storage_up_to_it() -> anyhow::Result<()> {
    let fixture = Fixture::new().await?;
    let id = fixture.entity.id();
    let first = Event::update(id, fixture.entity.head(), AuthorId::Unknown, OperationSet(vec![value_operation("first")?]));
    let second = Event::update(id, Clock::singleton(&first), AuthorId::Unknown, OperationSet(vec![value_operation("second")?]));
    let candidate = RemoteTrxEntity::edit(&fixture.entity)?;
    candidate.apply_events(&fixture.events, &[first.clone().into()]).await?;
    let snapshot = candidate.to_state()?;
    let stored = store_ahead_of_resident(&fixture.storage, &fixture.entity, &[first, second]).await?;
    let subscription = fixture.node.reactor.subscribe();
    subscription.add_entity_subscriptions([id]);
    let (updates, heard) = mpsc::channel();
    let _guard = subscription.subscribe(move |update| updates.send(update).unwrap());

    let state = proto::StateFragment { state: snapshot, attestations: Default::default() };
    let delta = proto::EntityDelta { entity_id: id, content: proto::DeltaContent::StateSnapshot { state } };
    let states = LocalStateGetter::new(fixture.storage.clone());
    let change = NodeApplier::apply_delta(&fixture.node, &EntityId::from_bytes([5; 32]), delta, &fixture.events, &states).await?;

    assert_eq!(fixture.storage.refused_commits(), 1, "storage refused the snapshot's first write");
    assert!(change.is_none(), "the resident took what storage holds when storage refused the write");
    assert_eq!(fixture.entity.to_state()?, stored);
    assert_eq!(fixture.storage.get_state(id).await?.payload.state, stored);
    let heard: Vec<_> = heard.try_iter().flat_map(|update| update.items).map(|item| item.entity.id()).collect();
    assert_eq!(heard, vec![id]);
    Ok(())
}

/// Storage accepts a snapshot delivered without events on its first write, and a read loads it into the resident
/// before the applier publishes it, telling the reactor nothing. Nothing else stored the snapshot, so the applier
/// still returns the change.
#[tokio::test]
async fn a_bare_snapshot_a_read_loaded_before_its_publication_is_still_announced() -> anyhow::Result<()> {
    let fixture = Fixture::new().await?;
    let id = fixture.entity.id();
    let incoming = Event::update(id, fixture.entity.head(), AuthorId::Unknown, OperationSet(vec![value_operation("incoming")?]));
    fixture.events.stage_event(incoming.clone());
    let candidate = RemoteTrxEntity::edit(&fixture.entity)?;
    candidate.apply_events(&fixture.events, &[incoming.into()]).await?;
    let snapshot = candidate.to_state()?;

    let (entered, entered_rx) = tokio::sync::oneshot::channel();
    let (release, release_rx) = tokio::sync::oneshot::channel();
    *fixture.storage.hold_after_commit.lock().unwrap() = Some((entered, release_rx));
    let states = LocalStateGetter::new(fixture.storage.clone());
    let state = proto::StateFragment { state: snapshot.clone(), attestations: Default::default() };
    let delta = proto::EntityDelta { entity_id: id, content: proto::DeltaContent::StateSnapshot { state } };
    let peer = EntityId::from_bytes([5; 32]);
    let applying = NodeApplier::apply_delta(&fixture.node, &peer, delta, &fixture.events, &states);
    let read = async {
        entered_rx.await?;
        let committed = fixture.storage.get_state(id).await?.payload.state;
        fixture.node.entities.with_state(&states, &fixture.events, id, committed).await?;
        release.send(()).unwrap();
        anyhow::Ok(())
    };
    let (change, read) = tokio::join!(applying, read);
    read?;

    assert_eq!(fixture.storage.refused_commits(), 0, "storage accepted the first write");
    assert_eq!(change?.expect("nothing else announced the snapshot").entity(), &fixture.entity);
    assert_eq!(fixture.entity.to_state()?, snapshot);
    Ok(())
}

#[tokio::test]
async fn unchanged_bare_snapshots_do_not_write_storage() -> anyhow::Result<()> {
    let fixture = Fixture::new().await?;
    let older = fixture.entity.to_state()?;
    let incoming =
        Event::update(fixture.entity.id(), fixture.entity.head(), AuthorId::Unknown, OperationSet(vec![value_operation("incoming")?]));
    fixture.events.stage_event(incoming.clone());
    let candidate = RemoteTrxEntity::edit(&fixture.entity)?;
    candidate.apply_events(&fixture.events, &[incoming.into()]).await?;
    let concurrent = candidate.to_state()?;
    let local = Event::update(fixture.entity.id(), fixture.entity.head(), AuthorId::Unknown, OperationSet(vec![value_operation("local")?]));
    fixture.commit_event(local).await?;
    let current = fixture.entity.to_state()?;

    // Any attempted commit would fail, even if it only rewrote the same state.
    fixture.storage.fail_next_commit();
    for snapshot in [current.clone(), older, concurrent] {
        let delta = proto::EntityDelta {
            entity_id: fixture.entity.id(),
            content: proto::DeltaContent::StateSnapshot {
                state: proto::StateFragment { state: snapshot, attestations: Default::default() },
            },
        };
        assert!(NodeApplier::apply_delta(
            &fixture.node,
            &EntityId::from_bytes([5; 32]),
            delta,
            &fixture.events,
            &LocalStateGetter::new(fixture.storage.clone()),
        )
        .await?
        .is_none());
        assert_eq!(fixture.entity.to_state()?, current);
        assert_eq!(fixture.storage.get_state(fixture.entity.id()).await?.payload.state, current);
    }
    Ok(())
}

#[tokio::test]
async fn state_and_event_persists_payloads_for_an_already_adopted_snapshot() -> anyhow::Result<()> {
    let fixture = Fixture::new().await?;
    let incoming =
        Event::update(fixture.entity.id(), fixture.entity.head(), AuthorId::Unknown, OperationSet(vec![value_operation("incoming")?]));
    fixture.events.stage_event(incoming.clone());
    let candidate = RemoteTrxEntity::edit(&fixture.entity)?;
    candidate.apply_events(&fixture.events, &[incoming.clone().into()]).await?;
    let snapshot = candidate.to_state()?;
    fixture.apply_snapshot(SnapshotIngress::Snapshot, snapshot.clone(), incoming.clone()).await?;
    assert!(fixture.storage.get_events(vec![incoming.id()]).await?.is_empty());

    let (notifications, observed) = mpsc::channel();
    let _listener = fixture.entity.broadcast().reference().listen(notifications);
    fixture.deliver(EventIngress::StateAndEvent, vec![incoming.clone()]).await?;
    assert_eq!(fixture.storage.get_events(vec![incoming.id()]).await?, vec![Attested::from(incoming)]);
    assert_eq!(fixture.entity.to_state()?, snapshot);
    assert_eq!(fixture.storage.get_state(fixture.entity.id()).await?.payload.state, snapshot);
    assert!(matches!(observed.try_recv(), Err(mpsc::TryRecvError::Empty)));
    Ok(())
}

#[tokio::test]
async fn event_ingresses_reject_a_disjoint_input_in_a_connected_batch() -> anyhow::Result<()> {
    for ingress in [EventIngress::EventOnly, EventIngress::StateAndEvent, EventIngress::EventBridge] {
        let fixture = Fixture::new().await?;
        let foreign = Event::genesis(None, AuthorId::Unknown, OperationSet(vec![Operation::Membership(Membership::Add(model_b()))]));
        cache(&fixture.storage, &[&foreign]).await?;
        let valid =
            Event::update(fixture.entity.id(), fixture.entity.head(), AuthorId::Unknown, OperationSet(vec![value_operation("valid")?]));
        let disjoint = Event::update(fixture.entity.id(), Clock::singleton(&foreign), AuthorId::Unknown, OperationSet::default());
        for event in [&foreign, &valid, &disjoint] {
            event.validate_structure()?;
        }
        let before = fixture.entity.to_state()?;
        let (notifications, observed) = mpsc::channel();
        let _listener = fixture.entity.broadcast().reference().listen(notifications);

        // The valid sibling must not vouch for an input whose history belongs to another entity.
        let error = fixture.deliver(ingress, vec![valid.clone(), disjoint.clone()]).await.unwrap_err();
        assert!(matches!(error, MutationError::LineageError(LineageError::Disjoint)), "{ingress:?}: {error}");
        assert_eq!(fixture.entity.to_state()?, before, "{ingress:?}");
        assert_eq!(fixture.storage.get_state(fixture.entity.id()).await?.payload.state, before, "{ingress:?}");
        assert!(fixture.storage.get_events(vec![valid.id(), disjoint.id()]).await?.is_empty(), "{ingress:?}");
        assert!(!fixture.storage.list_materializations().await?.contains(&model_b()), "{ingress:?}");
        assert!(matches!(observed.try_recv(), Err(mpsc::TryRecvError::Empty)), "{ingress:?}");

        for events in [vec![valid.clone().into(), disjoint.clone().into()], vec![disjoint.into(), valid.into()]] {
            let candidate = RemoteTrxEntity::edit(&fixture.entity)?;
            let error = candidate.apply_events(&fixture.events, &events).await.unwrap_err();
            assert!(matches!(error, MutationError::LineageError(LineageError::Disjoint)));
            assert_eq!(candidate.to_state()?, before);
        }
    }
    Ok(())
}

#[tokio::test]
async fn event_only_discards_the_batch_without_partial_failed_operations() -> anyhow::Result<()> {
    let fixture = Fixture::new().await?;
    let accepted =
        Event::update(fixture.entity.id(), fixture.entity.head(), AuthorId::Unknown, OperationSet(vec![value_operation("accepted")?]));
    let failed = Event::update(
        fixture.entity.id(),
        Clock::singleton(&accepted),
        AuthorId::Unknown,
        OperationSet(vec![
            value_operation("failed")?,
            Operation::Membership(Membership::Add(model_b())),
            // LWW and membership changes occur before this Yrs update fails.
            Operation::Backend { backend: "yrs".into(), operations: vec![proto::BackendOperation { diff: vec![0xff] }] },
        ]),
    );
    let later =
        Event::update(fixture.entity.id(), Clock::singleton(&failed), AuthorId::Unknown, OperationSet(vec![value_operation("later")?]));
    let before = fixture.entity.to_state()?;
    let getter = CountedHistory { inner: &fixture.events, tip: fixture.genesis.id(), tip_reads: 0.into() };
    let (notifications, observed) = mpsc::channel();
    let _listener = fixture.entity.broadcast().reference().listen(notifications);
    let update = proto::SubscriptionUpdateItem {
        entity_id: fixture.entity.id(),
        content: proto::UpdateContent::EventOnly(vec![
            Attested::opt(accepted.clone(), None).into(),
            Attested::opt(failed.clone(), None).into(),
            Attested::from(later.clone()).into(),
        ]),
        predicate_relevance: vec![],
    };
    let error = NodeApplier::apply_update(
        &fixture.node,
        &EntityId::from_bytes([5; 32]),
        update,
        &getter,
        &LocalStateGetter::new(fixture.storage.clone()),
    )
    .await
    .unwrap_err();
    assert!(matches!(error, MutationError::StateError(_)), "{error}");
    assert_eq!(getter.tip_reads.load(std::sync::atomic::Ordering::Relaxed), 0, "the chain must not fetch the head");
    assert_eq!(fixture.entity.to_state()?, before);
    assert_eq!(fixture.storage.get_state(fixture.entity.id()).await?.payload.state, before);
    assert!(fixture.storage.get_events(vec![accepted.id(), failed.id(), later.id()]).await?.is_empty());
    assert!(!fixture.storage.list_materializations().await?.contains(&model_b()));
    let selection = ankql::ast::Selection::<ankql::ast::Resolved> {
        predicate: ankql::ast::Predicate::MemberOf(model_b()),
        order_by: None,
        limit: None,
    };
    assert!(fixture.storage.fetch_states(&selection).await?.is_empty());
    assert!(matches!(observed.try_recv(), Err(mpsc::TryRecvError::Empty)));
    Ok(())
}

#[tokio::test]
async fn state_and_event_bridges_discard_the_batch_on_operation_failure() -> anyhow::Result<()> {
    for ingress in [EventIngress::StateAndEvent, EventIngress::EventBridge] {
        let fixture = Fixture::new().await?;
        let before = fixture.entity.to_state()?;
        let first =
            Event::update(fixture.entity.id(), fixture.entity.head(), AuthorId::Unknown, OperationSet(vec![value_operation("first")?]));
        let failed = Event::update(
            fixture.entity.id(),
            Clock::singleton(&first),
            AuthorId::Unknown,
            OperationSet(vec![Operation::Backend {
                backend: "yrs".into(),
                operations: vec![proto::BackendOperation { diff: vec![0xff] }],
            }]),
        );
        let (notifications, observed) = mpsc::channel();
        let _listener = fixture.entity.broadcast().reference().listen(notifications);
        let error = fixture.deliver(ingress, vec![first.clone(), failed.clone()]).await.unwrap_err();
        assert!(matches!(error, MutationError::StateError(_)), "{ingress:?}: {error}");
        assert_eq!(fixture.entity.to_state()?, before, "{ingress:?}");
        assert_eq!(fixture.storage.get_state(fixture.entity.id()).await?.payload.state, before, "{ingress:?}");
        assert!(fixture.storage.get_events(vec![first.id(), failed.id()]).await?.is_empty(), "{ingress:?}");
        assert!(matches!(observed.try_recv(), Err(mpsc::TryRecvError::Empty)), "{ingress:?}");
    }
    Ok(())
}

/// Each event ingress rejects a false parent annotation before storage: a claim above the head is refused by the
/// bound before any read. Preparation failure rejects the entire batch on every ingress.
#[tokio::test]
async fn event_ingress_rejects_false_annotations_for_known_parents() -> anyhow::Result<()> {
    for ingress in [EventIngress::EventOnly, EventIngress::StateAndEvent, EventIngress::EventBridge] {
        for parent_in_batch in [false, true] {
            let fixture = Fixture::new().await?;
            let genesis = fixture.entity.head();
            let honest = Event::update(fixture.entity.id(), genesis.clone(), AuthorId::Unknown, OperationSet::default());
            let (parent, known) = if parent_in_batch { (&honest, 2) } else { (&fixture.genesis, 1) };
            let claimed = known + 1;
            let forged =
                Event::update(fixture.entity.id(), Clock::new(vec![(claimed, parent.id())])?, AuthorId::Unknown, OperationSet::default());
            let events = if parent_in_batch { vec![honest.clone(), forged] } else { vec![forged] };
            let error = fixture.deliver(ingress, events.clone()).await.unwrap_err();
            assert!(
                matches!(error, MutationError::LineageError(LineageError::BeyondHead { claimed: c, head: h, .. }) if (c, h) == (claimed + 1, known)),
                "{ingress:?}, claimed {claimed}, known {known}: {error}"
            );
            assert!(fixture.storage.get_events(events.iter().map(Event::id).collect()).await?.is_empty(), "{ingress:?}");
            assert_eq!(fixture.entity.head(), genesis, "{ingress:?}");

            fixture.deliver(ingress, vec![honest.clone()]).await?;
            assert_eq!(fixture.entity.head(), Clock::singleton(&honest), "{ingress:?}");
            assert_eq!(fixture.storage.get_events(vec![honest.id()]).await?.len(), 1, "{ingress:?}");
        }
    }
    Ok(())
}

/// Comparison's missing-parent error takes precedence over a known generation mismatch.
/// No event in the batch is applied when history preparation fails.
#[tokio::test]
async fn an_update_naming_an_unreadable_parent_is_stopped_before_its_generation_is_judged() -> anyhow::Result<()> {
    for ingress in [EventIngress::EventOnly, EventIngress::StateAndEvent, EventIngress::EventBridge] {
        let fixture = Fixture::new().await?;
        let genesis = fixture.entity.head();
        let honest = Event::update(fixture.entity.id(), genesis.clone(), AuthorId::Unknown, OperationSet::default());
        let unreadable = EventId::from_bytes([9; 32]);
        // The known parent is generation 2, but the update claims 1: a false annotation within the bound.
        let over_both = Event::update(
            fixture.entity.id(),
            Clock::new(vec![(1, honest.id()), (1, unreadable.clone())])?,
            AuthorId::Unknown,
            OperationSet::default(),
        );

        let error = fixture.deliver(ingress, vec![honest.clone(), over_both.clone()]).await.unwrap_err();
        assert!(
            matches!(&error, MutationError::RetrievalError(RetrievalError::EventNotFound(id)) if *id == unreadable),
            "{ingress:?}: {error}"
        );
        assert!(fixture.storage.get_events(vec![honest.id(), over_both.id()]).await?.is_empty(), "{ingress:?}");
        assert_eq!(fixture.entity.head(), genesis, "{ingress:?}");
    }
    Ok(())
}

/// A snapshot's older tip retains its own generation, even without the payload or the newer tip as a parent.
#[tokio::test]
async fn an_update_over_one_tip_of_a_snapshot_head_is_checked_without_that_tips_payload() -> anyhow::Result<()> {
    let storage = Arc::new(TestStorage::default());
    let node = Node::new(storage.clone(), PermissiveAgent::new());
    node.system.wait_loaded().await?;
    let genesis = Event::genesis(
        Some(EntityId::from_bytes([4; 32])),
        AuthorId::Unknown,
        OperationSet(vec![Operation::Membership(Membership::Add(model_a()))]),
    );
    let over = |parent: &Event| Event::update(genesis.entity_id, Clock::singleton(parent), AuthorId::Unknown, OperationSet::default());
    let mut newer = genesis.clone();
    let mut newer_history = Vec::new();
    for _ in 0..4 {
        newer = over(&newer);
        newer_history.push(newer.clone());
    }
    let older = over(&genesis);
    assert_eq!((newer.generation(), older.generation()), (5, 2));
    let head = Clock::from_events([&newer, &older]);

    let peer = EntityId::from_bytes([5; 32]);
    let events = LocalEventGetter::new(storage.clone(), false);
    let states = LocalStateGetter::new(storage.clone());
    let snapshot = State { memberships: [model_a()].into(), head: head.clone(), ..State::default() };
    let state = proto::StateFragment { state: snapshot, attestations: Default::default() };
    let delta = proto::EntityDelta { entity_id: genesis.entity_id, content: proto::DeltaContent::StateSnapshot { state } };
    let change = NodeApplier::apply_delta(&node, &peer, delta, &events, &states).await?.expect("the snapshot creates the entity");
    let (entity, _) = change.into_parts();
    assert!(storage.get_events(vec![newer.id(), older.id()]).await?.is_empty(), "a snapshot brings no events");

    // Only the newer branch is available. The comparison reaches the older tip from both sides
    // without its payload; admission must use that tip's annotation, not the head maximum.
    for event in newer_history.iter().chain([&genesis]) {
        events.stage_event(event.clone());
    }
    // Understate the older parent's known generation of 2.
    let under_claimed = Event::update(genesis.entity_id, Clock::new(vec![(1, older.id())])?, AuthorId::Unknown, OperationSet::default());
    let update = proto::SubscriptionUpdateItem {
        entity_id: genesis.entity_id,
        content: proto::UpdateContent::EventOnly(vec![Attested::opt(under_claimed.clone(), None).into()]),
        predicate_relevance: vec![],
    };
    let error = NodeApplier::apply_update(&node, &peer, update, &events, &states).await.unwrap_err();
    assert!(
        matches!(error, MutationError::EventStructure(EventStructureError::GenerationMismatch { claimed: 1, known: 2, .. })),
        "{error}"
    );
    assert_eq!(entity.head(), head);
    assert!(storage.get_events(vec![under_claimed.id()]).await?.is_empty());
    Ok(())
}

/// Store `events` outside any entity's commit, as the subscription path's getter caches what it fetches.
async fn cache(storage: &TestStorage, events: &[&Event]) -> anyhow::Result<()> {
    let mut transaction = storage.transaction();
    transaction.add_events(&events.iter().map(|event| Attested::opt((*event).clone(), None)).collect::<Vec<_>>()).await?;
    transaction.commit().await?;
    Ok(())
}

#[tokio::test]
async fn unchanged_resident_publishes_prepared_state_and_all_applied_events_without_reads() -> anyhow::Result<()> {
    let fixture = Fixture::new().await?;
    let before = fixture.entity.to_state()?;
    let candidate = RemoteTrxEntity::edit(&fixture.entity)?;
    let first = Event::update(
        fixture.entity.id(),
        Clock::singleton(&fixture.genesis),
        AuthorId::Unknown,
        OperationSet(vec![value_operation("first")?, Operation::Membership(Membership::Add(model_b()))]),
    );
    let intermediate = Event::update(fixture.entity.id(), Clock::singleton(&first), AuthorId::Unknown, OperationSet::default());
    let last = Event::update(
        fixture.entity.id(),
        Clock::singleton(&intermediate),
        AuthorId::Unknown,
        OperationSet(vec![value_operation("last")?]),
    );
    let applied = vec![Attested::from(first), Attested::from(intermediate), Attested::from(last)];
    for event in &applied {
        candidate.apply_events(&fixture.events, std::slice::from_ref(event)).await?;
    }
    let prepared = candidate.to_state()?;
    let announcement = candidate.data().events_since_base(&fixture.events).await?;
    let mut transaction = fixture.storage.transaction();
    transaction
        .set_state(&before.head, &Attested::from(proto::EntityState { entity_id: fixture.entity.id(), state: prepared.clone() }))
        .await?;
    transaction.add_events(&applied).await?;
    transaction.commit().await?;
    assert_eq!(fixture.entity.to_state()?, before);

    let (notifications, received) = mpsc::channel();
    let _listener = fixture.entity.broadcast().reference().listen(notifications);
    let change = candidate.commit(&fixture.node.entities, announcement)?.expect("the write advances storage");
    // Every applied event is published; no notification may be lost.
    assert_eq!(change.events(), applied);
    assert_eq!(change.entity(), &fixture.entity);
    assert_eq!(fixture.entity.to_state()?, prepared);
    assert_eq!(fixture.entity.values()?, vec![(property(), Some(Value::String("last".into())))]);
    assert!(fixture.entity.has_membership(&model_b()));
    assert_eq!(received.try_recv()?, ());
    assert!(matches!(received.try_recv(), Err(mpsc::TryRecvError::Empty)));
    Ok(())
}

#[tokio::test]
async fn publication_after_a_later_snapshot_needs_no_history() -> anyhow::Result<()> {
    let fixture = Fixture::new().await?;
    let candidate = RemoteTrxEntity::edit(&fixture.entity)?;
    let incoming = Event::update(
        fixture.entity.id(),
        Clock::singleton(&fixture.genesis),
        AuthorId::Unknown,
        OperationSet(vec![value_operation("incoming")?]),
    );
    candidate.apply_events(&fixture.events, std::slice::from_ref(&Attested::from(incoming.clone()))).await?;
    let prepared = candidate.to_state()?;
    let announcement = candidate.data().events_since_base(&fixture.events).await?;
    let mut transaction = fixture.storage.transaction();
    transaction
        .set_state(&fixture.entity.head(), &Attested::from(proto::EntityState { entity_id: fixture.entity.id(), state: prepared.clone() }))
        .await?;
    transaction.add_events(&[incoming.clone().into()]).await?;
    transaction.commit().await?;

    // A reader loads our committed snapshot before publication finishes, then another update advances it.
    let states = LocalStateGetter::new(fixture.storage.clone());
    fixture.node.entities.with_state(&states, &fixture.events, fixture.entity.id(), prepared).await?;
    let later =
        Event::update(fixture.entity.id(), Clock::singleton(&incoming), AuthorId::Unknown, OperationSet(vec![value_operation("later")?]));
    let newer = RemoteTrxEntity::edit(&fixture.entity)?;
    newer.apply_events(&fixture.events, &[later.clone().into()]).await?;
    let latest = newer.to_state()?;
    let mut transaction = fixture.storage.transaction();
    transaction
        .set_state(&fixture.entity.head(), &Attested::from(proto::EntityState { entity_id: fixture.entity.id(), state: latest.clone() }))
        .await?;
    transaction.commit().await?;
    // A snapshot can advance storage and the resident without retaining its tip's event row.
    let reader_events = LocalEventGetter::new(fixture.storage.clone(), false);
    reader_events.stage_event(later.clone());
    fixture.node.entities.with_state(&states, &reader_events, fixture.entity.id(), latest.clone()).await?;
    drop(reader_events);
    assert!(fixture.storage.get_events(vec![later.id()]).await?.is_empty());
    let (notifications, received) = mpsc::channel();
    let _listener = fixture.entity.broadcast().reference().listen(notifications);
    let change = candidate.commit(&fixture.node.entities, announcement)?.expect("the write advances storage");
    assert_eq!(change.events(), &[incoming.into()], "the read did not discharge the commit's reactor notification");
    assert_eq!(fixture.entity.to_state()?, latest);
    assert_eq!(fixture.storage.get_state(fixture.entity.id()).await?.payload.state, latest);
    assert!(matches!(received.try_recv(), Err(mpsc::TryRecvError::Empty)));
    Ok(())
}

/// A fresh application attempt checks newly available parent generations,
/// even if an earlier, unpublished fork accepted the update without that evidence.
#[tokio::test]
async fn a_parent_arriving_before_persistence_causes_generation_to_be_rechecked() -> anyhow::Result<()> {
    let storage = Arc::new(TestStorage::default());
    let node = Node::new(storage.clone(), PermissiveAgent::new());
    node.system.wait_loaded().await?;
    let genesis = Event::genesis(
        Some(EntityId::from_bytes([4; 32])),
        AuthorId::Unknown,
        OperationSet(vec![Operation::Membership(Membership::Add(model_a()))]),
    );
    let over = |parent: &Event, parent_generation| {
        Event::update(
            genesis.entity_id,
            Clock::new(vec![(parent_generation, parent.id())]).unwrap(),
            AuthorId::Unknown,
            OperationSet::default(),
        )
    };
    let parent = over(&genesis, genesis.generation());
    let tip = over(&parent, parent.generation());
    // Falsify P's generation below its own, within the bound: its payload derives 2.
    let update = over(&parent, 1);

    let peer = EntityId::from_bytes([5; 32]);
    let events = LocalEventGetter::new(storage.clone(), false);
    let states = LocalStateGetter::new(storage.clone());
    let snapshot = State { memberships: [model_a()].into(), head: Clock::singleton(&tip), ..State::default() };
    let state = proto::StateFragment { state: snapshot, attestations: Default::default() };
    let delta = proto::EntityDelta { entity_id: genesis.entity_id, content: proto::DeltaContent::StateSnapshot { state } };
    let change = NodeApplier::apply_delta(&node, &peer, delta, &events, &states).await?.expect("the snapshot creates the entity");
    let (entity, _) = change.into_parts();
    cache(&storage, &[&genesis, &tip]).await?;
    let admitted_head = Clock::from_events([&tip, &update]);

    // An unpublished fork admits the update while its parent is unavailable.
    let candidate = RemoteTrxEntity::edit(&entity)?;
    let admitted = Attested::opt(update.clone(), None);
    candidate.apply_events(&events, std::slice::from_ref(&admitted)).await?;
    assert_eq!(candidate.head(), admitted_head);

    // The parent arrives before a fresh application attempt.
    cache(&storage, &[&parent]).await?;
    let before = entity.to_state()?;
    let error = NodeApplier::apply_and_commit_events(&node, &peer, &[admitted], &events).await.unwrap_err();
    assert!(
        matches!(error, MutationError::EventStructure(EventStructureError::GenerationMismatch { claimed: 1, known: 2, .. })),
        "{error}"
    );
    assert_eq!(storage.get_state(genesis.entity_id).await?.payload.state, before);
    assert_eq!(entity.to_state()?, before);
    assert!(storage.get_events(vec![update.id()]).await?.is_empty());
    Ok(())
}

/// A received update claims a false generation for its parent, whose payload this node lacks: it holds the entity
/// from a snapshot above that parent. Before this node's write, another node stores the parent beside a newer state,
/// so storage refuses the write; on the retry the parent is readable, and the false claim is refused.
#[tokio::test]
async fn a_false_parent_generation_is_refused_once_a_refused_write_makes_the_parent_readable() -> anyhow::Result<()> {
    for carries_snapshot in [false, true] {
        let storage = Arc::new(TestStorage::default());
        let node = Node::new(storage.clone(), PermissiveAgent::new());
        node.system.wait_loaded().await?;
        let genesis = Event::genesis(
            Some(EntityId::from_bytes([4; 32])),
            AuthorId::Unknown,
            OperationSet(vec![Operation::Membership(Membership::Add(model_a()))]),
        );
        let over = |parent: &Event, parent_generation| {
            Event::update(
                genesis.entity_id,
                Clock::new(vec![(parent_generation, parent.id())]).unwrap(),
                AuthorId::Unknown,
                OperationSet::default(),
            )
        };
        let parent = over(&genesis, genesis.generation());
        let tip = over(&parent, parent.generation());
        let newer = over(&tip, tip.generation());
        // Falsify the parent's generation below its own: its payload derives 2.
        let update = over(&parent, 1);

        let peer = EntityId::from_bytes([5; 32]);
        let events = LocalEventGetter::new(storage.clone(), false);
        let states = LocalStateGetter::new(storage.clone());
        let snapshot = State { memberships: [model_a()].into(), head: Clock::singleton(&tip), ..State::default() };
        let state = proto::StateFragment { state: snapshot, attestations: Default::default() };
        let delta = proto::EntityDelta { entity_id: genesis.entity_id, content: proto::DeltaContent::StateSnapshot { state } };
        let change = NodeApplier::apply_delta(&node, &peer, delta, &events, &states).await?.expect("the snapshot creates the entity");
        let (entity, _) = change.into_parts();
        cache(&storage, &[&genesis, &tip]).await?;

        let fragments = vec![Attested::from(update.clone()).into()];
        let content = if carries_snapshot {
            let candidate = RemoteTrxEntity::edit(&entity)?;
            candidate.apply_events(&events, &[update.clone().into()]).await?;
            let state = proto::StateFragment { state: candidate.to_state()?, attestations: Default::default() };
            proto::UpdateContent::StateAndEvent(state, fragments)
        } else {
            proto::UpdateContent::EventOnly(fragments)
        };
        let item = proto::SubscriptionUpdateItem { entity_id: genesis.entity_id, content, predicate_relevance: vec![] };

        // This node's first write waits while another node stores the parent and a newer state.
        let (entered, entered_rx) = tokio::sync::oneshot::channel();
        let (release, release_rx) = tokio::sync::oneshot::channel();
        *storage.hold_set_state.lock().unwrap() = Some((entered, release_rx));
        let applying = NodeApplier::apply_update(&node, &peer, item, &events, &states);
        let other = async {
            entered_rx.await?;
            cache(&storage, &[&parent]).await?;
            store_ahead_of_resident(&storage, &entity, std::slice::from_ref(&newer)).await?;
            release.send(()).unwrap();
            anyhow::Ok(())
        };
        let (applied, other) = tokio::join!(applying, other);
        other?;

        assert_eq!(storage.refused_commits(), 1, "carries_snapshot {carries_snapshot}: storage refused the first write");
        let error = applied.err();
        assert!(
            matches!(&error, Some(MutationError::EventStructure(EventStructureError::GenerationMismatch { claimed: 1, known: 2, .. }))),
            "carries_snapshot {carries_snapshot}: {error:?}"
        );
        assert!(storage.get_events(vec![update.id()]).await?.is_empty(), "carries_snapshot {carries_snapshot}");
    }
    Ok(())
}

/// Once storage committed the prepared state, learning a parent's generation must not prevent publication.
#[tokio::test]
async fn a_parent_arriving_after_storage_commit_does_not_prevent_publication() -> anyhow::Result<()> {
    for reader_loads_snapshot in [false, true] {
        let storage = Arc::new(TestStorage::default());
        let node = Node::new(storage.clone(), PermissiveAgent::new());
        node.system.wait_loaded().await?;
        let genesis = Event::genesis(
            Some(EntityId::from_bytes([4; 32])),
            AuthorId::Unknown,
            OperationSet(vec![Operation::Membership(Membership::Add(model_a()))]),
        );
        let over = |parent: &Event, parent_generation| {
            Event::update(
                genesis.entity_id,
                Clock::new(vec![(parent_generation, parent.id())]).unwrap(),
                AuthorId::Unknown,
                OperationSet::default(),
            )
        };
        let parent = over(&genesis, genesis.generation());
        let tip = over(&parent, parent.generation());
        // Falsify P's generation below its own, within the bound: its payload derives 2.
        let update = over(&parent, 1);

        let peer = EntityId::from_bytes([5; 32]);
        let events = LocalEventGetter::new(storage.clone(), false);
        let states = LocalStateGetter::new(storage.clone());
        let snapshot = State { memberships: [model_a()].into(), head: Clock::singleton(&tip), ..State::default() };
        let state = proto::StateFragment { state: snapshot, attestations: Default::default() };
        let delta = proto::EntityDelta { entity_id: genesis.entity_id, content: proto::DeltaContent::StateSnapshot { state } };
        let change = NodeApplier::apply_delta(&node, &peer, delta, &events, &states).await?.expect("the snapshot creates the entity");
        let (entity, _) = change.into_parts();
        cache(&storage, &[&genesis, &tip]).await?;
        let admitted_head = Clock::from_events([&tip, &update]);

        let candidate = RemoteTrxEntity::edit(&entity)?;
        let admitted = Attested::from(update.clone());
        candidate.apply_events(&events, std::slice::from_ref(&admitted)).await?;
        let prepared = candidate.to_state()?;
        let announcement = candidate.data().events_since_base(&events).await?;
        let mut transaction = storage.transaction();
        transaction
            .set_state(&entity.head(), &Attested::from(proto::EntityState { entity_id: entity.id(), state: prepared.clone() }))
            .await?;
        transaction.add_events(&[admitted.clone()]).await?;
        transaction.commit().await?;
        cache(&storage, &[&parent]).await?;

        if reader_loads_snapshot {
            node.entities.with_state(&states, &events, entity.id(), prepared.clone()).await?;
        }
        let change =
            candidate.commit(&node.entities, announcement)?.expect("the write advances storage even when a read loads its state first");
        assert_eq!(change.events(), &[admitted]);
        assert_eq!(entity.head(), admitted_head);
        assert_eq!(entity.to_state()?, prepared);
        assert_eq!(storage.get_state(entity.id()).await?.payload.state, prepared);
    }
    Ok(())
}

/// Counts reads of the resident tip: separate comparisons for each concurrent
/// incoming event would repeatedly read it, even though the history is shared.
struct CountedHistory<'a> {
    inner: &'a LocalEventGetter<TestStorage>,
    tip: EventId,
    tip_reads: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl crate::retrieval::GetEvents for CountedHistory<'_> {
    async fn get_event(&self, id: &EventId) -> Result<Event, RetrievalError> {
        if *id == self.tip {
            self.tip_reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        self.inner.get_event(id).await
    }
    async fn event_stored(&self, id: &EventId) -> Result<bool, RetrievalError> { self.inner.event_stored(id).await }
}

impl SuspenseEvents for CountedHistory<'_> {
    fn stage_event(&self, event: Event) { self.inner.stage_event(event); }
}

#[tokio::test]
async fn batch_prepares_the_complete_write_without_publishing_it() -> anyhow::Result<()> {
    let fixture = Fixture::new().await?;
    let resident = Event::update(fixture.entity.id(), fixture.entity.head(), AuthorId::Unknown, OperationSet::default());
    fixture.commit_event(resident.clone()).await?;
    let first = Event::update(
        fixture.entity.id(),
        Clock::singleton(&fixture.genesis),
        AuthorId::Unknown,
        OperationSet(vec![value_operation("first")?]),
    );
    let intermediate = Event::update(
        fixture.entity.id(),
        Clock::singleton(&first),
        AuthorId::Unknown,
        OperationSet(vec![value_operation("intermediate")?]),
    );
    let last = Event::update(
        fixture.entity.id(),
        Clock::singleton(&intermediate),
        AuthorId::Unknown,
        OperationSet(vec![value_operation("last")?]),
    );
    let getter = CountedHistory { inner: &fixture.events, tip: resident.id(), tip_reads: 0.into() };
    let candidate = RemoteTrxEntity::edit(&fixture.entity)?;
    let events: Vec<_> = [&first, &intermediate, &last].into_iter().cloned().map(Attested::from).collect();
    candidate.apply_events(&getter, &events).await?;
    assert_eq!(candidate.read().property_value(&property())?, Some(Value::String("last".into())));
    assert_eq!(candidate.head(), Clock::from_events([&resident, &last]));
    assert_eq!(candidate.data().events(), events, "the whole batch is retained for admission and storage");
    assert_eq!(getter.tip_reads.load(std::sync::atomic::Ordering::Relaxed), 1, "the batch uses one comparison");
    assert_eq!(fixture.entity.head(), Clock::singleton(&resident), "preparing the write does not publish it");
    assert_eq!(fixture.storage.get_state(fixture.entity.id()).await?.payload.state, fixture.entity.to_state()?);
    assert!(fixture.storage.get_events(vec![first.id(), intermediate.id(), last.id()]).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn unsorted_batch_is_rejected_before_application() -> anyhow::Result<()> {
    let fixture = Fixture::new().await?;
    let parent =
        Event::update(fixture.entity.id(), fixture.entity.head(), AuthorId::Unknown, OperationSet(vec![value_operation("parent")?]));
    let child =
        Event::update(fixture.entity.id(), Clock::singleton(&parent), AuthorId::Unknown, OperationSet(vec![value_operation("child")?]));
    let candidate = RemoteTrxEntity::edit(&fixture.entity)?;
    let before = candidate.to_state()?;
    let events = vec![Attested::from(child), Attested::from(parent)];
    let error = candidate.apply_events(&NoEventReads, &events).await.unwrap_err();
    assert!(matches!(error, MutationError::InvalidUpdate("event batch must be in causal order")));
    assert_eq!(candidate.to_state()?, before);
    assert!(candidate.data().events().is_empty(), "failed preparation retains no events for storage");
    Ok(())
}

#[tokio::test]
async fn batch_preparation_failure_changes_nothing() -> anyhow::Result<()> {
    let fixture = Fixture::new().await?;
    let accepted =
        Event::update(fixture.entity.id(), fixture.entity.head(), AuthorId::Unknown, OperationSet(vec![value_operation("first")?]));
    let missing = EventId::from_bytes([99; 32]);
    let failed = Event::update(
        fixture.entity.id(),
        Clock::new(vec![(2, accepted.id()), (2, missing.clone())])?,
        AuthorId::Unknown,
        OperationSet::default(),
    );
    let candidate = RemoteTrxEntity::edit(&fixture.entity)?;
    let before = candidate.to_state()?;
    let events = vec![Attested::from(accepted), Attested::from(failed)];
    let error = candidate.apply_events(&fixture.events, &events).await.unwrap_err();
    assert!(matches!(error, MutationError::RetrievalError(RetrievalError::EventNotFound(id)) if id == missing));
    assert_eq!(candidate.to_state()?, before);
    assert!(candidate.data().events().is_empty(), "failed preparation retains no events for storage");
    Ok(())
}

#[tokio::test]
async fn a_concurrent_batch_is_compared_for_preparation_and_for_notification() -> anyhow::Result<()> {
    let fixture = Fixture::new().await?;
    let resident = Event::update(fixture.entity.id(), fixture.entity.head(), AuthorId::Unknown, OperationSet::default());
    fixture.commit_event(resident.clone()).await?;
    let a = Event::update(
        fixture.entity.id(),
        Clock::singleton(&fixture.genesis),
        AuthorId::Unknown,
        OperationSet(vec![value_operation("first")?]),
    );
    let b = Event::update(fixture.entity.id(), Clock::singleton(&a), AuthorId::Unknown, OperationSet(vec![value_operation("second")?]));
    let getter = CountedHistory { inner: &fixture.events, tip: resident.id(), tip_reads: 0.into() };
    let update = proto::SubscriptionUpdateItem {
        entity_id: fixture.entity.id(),
        content: proto::UpdateContent::EventOnly(vec![Attested::from(b.clone()).into(), Attested::from(a.clone()).into()]),
        predicate_relevance: vec![],
    };
    let change = NodeApplier::apply_update(
        &fixture.node,
        &EntityId::from_bytes([5; 32]),
        update,
        &getter,
        &LocalStateGetter::new(fixture.storage.clone()),
    )
    .await?
    .expect("the batch applied");
    assert_eq!(
        getter.tip_reads.load(std::sync::atomic::Ordering::Relaxed),
        2,
        "one comparison prepares the write; another determines which retained events to announce"
    );
    assert_eq!(fixture.entity.head(), Clock::from_events([&resident, &b]));
    assert_eq!(fixture.entity.property_value(&property())?, Some(Value::String("second".into())));
    assert_eq!(change.into_parts().1, vec![Attested::from(a), Attested::from(b)]);
    Ok(())
}

#[tokio::test]
async fn batch_combines_concurrent_memberships_and_retains_old_and_duplicate_payloads() -> anyhow::Result<()> {
    let fixture = Fixture::new().await?;
    let ancestor = Event::update(fixture.entity.id(), fixture.entity.head(), AuthorId::Unknown, OperationSet::default());
    fixture.commit_event(ancestor.clone()).await?;
    let resident = Event::update(fixture.entity.id(), fixture.entity.head(), AuthorId::Unknown, OperationSet::default());
    fixture.commit_event(resident.clone()).await?;
    let third_model = ModelId::EntityId(EntityId::from_bytes([18; 32]));
    let a = Event::update(
        fixture.entity.id(),
        fixture.entity.head(),
        AuthorId::Unknown,
        OperationSet(vec![Operation::Membership(Membership::Add(model_b()))]),
    );
    let b = Event::update(
        fixture.entity.id(),
        fixture.entity.head(),
        AuthorId::Unknown,
        OperationSet(vec![Operation::Membership(Membership::Add(third_model))]),
    );
    let candidate = RemoteTrxEntity::edit(&fixture.entity)?;
    // Old and duplicate inputs remain available for storage without disturbing the new events' layers.
    let events = vec![
        Attested::from(fixture.genesis.clone()),
        Attested::from(ancestor.clone()),
        Attested::from(resident.clone()),
        Attested::from(a.clone()),
        Attested::from(a.clone()),
        Attested::from(b.clone()),
    ];
    candidate.apply_events(&fixture.events, &events).await?;
    assert_eq!(candidate.read().memberships(), std::collections::BTreeSet::from([model_a(), model_b(), third_model]));
    assert_eq!(candidate.data().events(), events);
    assert_eq!(candidate.head(), Clock::from_events([&a, &b]));
    Ok(())
}

#[tokio::test]
async fn batch_extension_does_not_fetch_the_existing_head() -> anyhow::Result<()> {
    let fixture = Fixture::new().await?;
    let first = Event::update(fixture.entity.id(), fixture.entity.head(), AuthorId::Unknown, OperationSet::default());
    let second = Event::update(fixture.entity.id(), Clock::singleton(&first), AuthorId::Unknown, OperationSet::default());
    let expected_head = Clock::singleton(&second);
    let candidate = RemoteTrxEntity::edit(&fixture.entity)?;
    let events = vec![Attested::from(first), Attested::from(second)];
    // An ephemeral node may have adopted this state without storing its head event.
    candidate.apply_events(&NoEventReads, &events).await?;
    assert_eq!(candidate.head(), expected_head);
    Ok(())
}

#[tokio::test]
async fn supplied_batch_can_exceed_the_single_event_history_budget() -> anyhow::Result<()> {
    let fixture = Fixture::new().await?;
    let mut head = fixture.entity.head();
    let mut events = Vec::new();
    for _ in 0..crate::event_dag::DEFAULT_BUDGET * 4 + 1 {
        let event = Event::update(fixture.entity.id(), head, AuthorId::Unknown, OperationSet::default());
        head = Clock::singleton(&event);
        events.push(Attested::from(event));
    }
    let candidate = RemoteTrxEntity::edit(&fixture.entity)?;
    candidate.apply_events(&fixture.events, &events).await?;
    assert_eq!(candidate.data().events(), events);
    assert_eq!(candidate.head(), head);
    Ok(())
}

/// Admission depends on the resident's current value, so catch-up can revoke permission for a pending delivery.
#[derive(Clone, Default)]
struct RejectAfterRefresh {
    checks: Arc<std::sync::Mutex<Vec<(EntityId, Vec<proto::Attestation>, Option<Value>)>>>,
}

impl RejectAfterRefresh {
    fn check<SE: StorageEngine>(
        &self,
        node: &Node<SE, Self>,
        peer: EntityId,
        entity_id: EntityId,
        attestations: &[proto::Attestation],
    ) -> Result<(), crate::policy::AccessDenied> {
        let value = node.entities.get(&entity_id).and_then(|entity| entity.property_value(&property()).ok().flatten());
        self.checks.lock().unwrap().push((peer, attestations.to_vec(), value.clone()));
        if value == Some(Value::String("blocked".into())) {
            return Err(crate::policy::AccessDenied::ByPolicy("delivery revoked after catch-up"));
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl PolicyAgent for RejectAfterRefresh {
    type ContextData = &'static crate::policy::DefaultContext;

    fn sign_request<SE: StorageEngine, C: crate::util::Iterable<Self::ContextData>>(
        &self,
        _: &crate::node::NodeInner<SE, Self>,
        _: &C,
        _: &proto::NodeRequest,
    ) -> Result<Vec<proto::AuthData>, crate::policy::AccessDenied> {
        Ok(Vec::new())
    }

    async fn check_request<SE: StorageEngine, A: crate::util::Iterable<proto::AuthData> + Send + Sync>(
        &self,
        _: &Node<SE, Self>,
        _: &A,
        _: &proto::NodeRequest,
    ) -> Result<Vec<Self::ContextData>, crate::error::ValidationError> {
        Ok(Vec::new())
    }

    fn check_write_event<SE: StorageEngine>(
        &self,
        _: &Node<SE, Self>,
        _: &Self::ContextData,
        _: Option<crate::entity::EntityStateRef<'_>>,
        _: crate::entity::EntityStateRef<'_>,
    ) -> Result<(), crate::policy::AccessDenied> {
        panic!("a subscription delivery has no writer credentials")
    }

    fn validate_received_event<SE: StorageEngine>(
        &self,
        node: &Node<SE, Self>,
        peer: &EntityId,
        event: &Attested<Event>,
    ) -> Result<(), crate::policy::AccessDenied> {
        self.check(node, *peer, event.payload.entity_id, &event.attestations)
    }

    fn validate_received_state<SE: StorageEngine>(
        &self,
        node: &Node<SE, Self>,
        peer: &EntityId,
        state: &Attested<proto::EntityState>,
    ) -> Result<(), crate::policy::AccessDenied> {
        self.check(node, *peer, state.payload.entity_id, &state.attestations)
    }

    fn attest_state<SE: StorageEngine>(&self, _: &Node<SE, Self>, _: &proto::EntityState) -> Option<proto::Attestation> { None }

    fn query_predicate<C: crate::util::Iterable<Self::ContextData>>(
        &self,
        _: &C,
    ) -> Result<ankql::ast::Predicate<ankql::ast::Resolved>, crate::policy::AccessDenied> {
        Ok(ankql::ast::Predicate::True)
    }

    fn check_write(&self, _: &Self::ContextData, _: &Entity, _: Option<&Event>) -> Result<(), crate::policy::AccessDenied> { Ok(()) }

    fn validate_causal_assertion<SE: StorageEngine>(
        &self,
        _: &Node<SE, Self>,
        _: &EntityId,
        _: &proto::CausalAssertion,
    ) -> Result<(), crate::policy::AccessDenied> {
        Ok(())
    }
}

#[tokio::test]
async fn a_received_event_or_snapshot_is_checked_again_after_a_storage_conflict() -> anyhow::Result<()> {
    for snapshot in [false, true] {
        let storage = Arc::new(TestStorage::default());
        let agent = RejectAfterRefresh::default();
        let node = Node::new(storage.clone(), agent.clone());
        node.system.wait_loaded().await?;
        let getter = LocalEventGetter::new(storage.clone(), false);
        let states = LocalStateGetter::new(storage.clone());
        let peer = EntityId::from_bytes([5; 32]);
        let genesis = Event::genesis(
            None,
            AuthorId::Unknown,
            OperationSet(vec![Operation::Membership(Membership::Add(model_a())), value_operation("allowed")?]),
        );
        getter.stage_event(genesis.clone());
        let (entity, _) =
            NodeApplier::apply_and_commit_events(&node, &peer, &[genesis.into()], &getter).await?.expect("the initial entity").into_parts();
        let incoming = Event::update(entity.id(), entity.head(), AuthorId::Unknown, OperationSet(vec![value_operation("incoming")?]));
        let candidate = RemoteTrxEntity::edit(&entity)?;
        candidate.apply_events(&getter, &[incoming.clone().into()]).await?;
        let incoming_state = candidate.to_state()?;
        let concurrent = Event::update(entity.id(), entity.head(), AuthorId::Unknown, OperationSet(vec![value_operation("blocked")?]));
        let stored = store_ahead_of_resident(&storage, &entity, &[concurrent]).await?;
        let attestation = proto::Attestation(vec![7, 8]);
        let error = if snapshot {
            getter.stage_event(incoming.clone());
            let delta = proto::EntityDelta {
                entity_id: entity.id(),
                content: proto::DeltaContent::StateSnapshot {
                    state: proto::StateFragment { state: incoming_state, attestations: proto::AttestationSet(vec![attestation.clone()]) },
                },
            };
            NodeApplier::apply_delta(&node, &peer, delta, &getter, &states).await.unwrap_err()
        } else {
            let event = Attested::opt(incoming.clone(), Some(attestation.clone()));
            let update = proto::SubscriptionUpdateItem {
                entity_id: entity.id(),
                content: proto::UpdateContent::EventOnly(vec![event.into()]),
                predicate_relevance: Vec::new(),
            };
            NodeApplier::apply_update(&node, &peer, update, &getter, &states).await.unwrap_err()
        };
        assert!(matches!(error, MutationError::AccessDenied(crate::policy::AccessDenied::ByPolicy("delivery revoked after catch-up"))));
        assert_eq!(storage.refused_commits(), 1);
        assert_eq!(
            *agent.checks.lock().unwrap(),
            vec![
                (peer, vec![attestation.clone()], Some(Value::String("allowed".into()))),
                (peer, vec![attestation], Some(Value::String("blocked".into()))),
            ],
            "both checks use this node's policy with the original sender and attestations"
        );
        assert_eq!(entity.to_state()?, stored);
        assert_eq!(storage.get_state(entity.id()).await?.payload.state, stored);
        assert!(storage.get_events(vec![incoming.id()]).await?.is_empty(), "the refused delivery was never committed");
    }
    Ok(())
}
