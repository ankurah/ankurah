use crate::node::handler::commit_transaction;
use crate::{
    entity::{Entity, EntityStateRef, LocalTrxEntity, RemoteTrxEntity},
    error::{LineageError, MutationError, ValidationError},
    node::Node,
    policy::{AccessDenied, DefaultContext, PolicyAgent, DEFAULT_CONTEXT},
    property::backend::{LWWBackend, PropertyBackend},
    retrieval::{LocalEventGetter, LocalStateGetter, SuspenseEvents},
    selection::filter::Filterable,
    storage::{StorageEngine, StorageTransaction},
    test_utils::TestStorage,
    transaction::TransactionError,
    util::Iterable,
    value::Value,
};
use ankql::ast::{Predicate, Resolved};
use ankurah_proto::{
    self as proto, Attested, AuthorId, EntityId, EntityState, Event, Membership, ModelId, Operation, OperationSet, PropertyId,
};
use std::sync::{Arc, Mutex};

#[derive(Clone)]
pub(super) struct OwnerOnlyAgent {
    pub(super) owner: PropertyId,
    /// The owner in the entity before each proposed write.
    pub(super) checked_owners: Arc<Mutex<Vec<Option<Value>>>>,
    /// The head of the entity before each proposed write.
    pub(super) checked_befores: Arc<Mutex<Vec<Option<proto::Clock>>>>,
    pub(super) checked_afters: Arc<Mutex<Vec<proto::Clock>>>,
}

#[async_trait::async_trait]
impl PolicyAgent for OwnerOnlyAgent {
    type ContextData = &'static DefaultContext;

    fn check_write_event<SE: StorageEngine>(
        &self,
        _: &Node<SE, Self>,
        _: &Self::ContextData,
        before: Option<EntityStateRef<'_>>,
        after: EntityStateRef<'_>,
    ) -> Result<(), AccessDenied> {
        if let Some(before) = before {
            assert_eq!(before.id(), after.id());
        }
        assert!(!after.head().is_empty(), "the proposed write must contain minted or received events");
        self.checked_afters.lock().unwrap().push(after.head());
        let owner = before.and_then(|before| before.value(&self.owner));
        self.checked_owners.lock().unwrap().push(owner.clone());
        self.checked_befores.lock().unwrap().push(before.map(|before| before.head()));
        if owner != Some(Value::String("Alice".into())) {
            return Err(AccessDenied::ByPolicy("Alice no longer owns this entity"));
        }
        Ok(())
    }

    fn sign_request<SE: StorageEngine, C: Iterable<Self::ContextData>>(
        &self,
        _: &crate::node::NodeInner<SE, Self>,
        _: &C,
        _: &proto::NodeRequest,
    ) -> Result<Vec<proto::AuthData>, AccessDenied> {
        Ok(vec![])
    }

    async fn check_request<SE: StorageEngine, A: Iterable<proto::AuthData> + Send + Sync>(
        &self,
        _: &Node<SE, Self>,
        _: &A,
        _: &proto::NodeRequest,
    ) -> Result<Vec<Self::ContextData>, ValidationError> {
        Ok(vec![])
    }

    fn query_predicate<C: Iterable<Self::ContextData>>(&self, _: &C) -> Result<Predicate<Resolved>, AccessDenied> { Ok(Predicate::True) }

    fn check_write(&self, _: &Self::ContextData, _: &Entity, _: Option<&Event>) -> Result<(), AccessDenied> { Ok(()) }

    fn attest_state<SE: StorageEngine>(&self, _: &Node<SE, Self>, _: &EntityState) -> Option<proto::Attestation> { None }

    fn validate_received_event<SE: StorageEngine>(
        &self,
        _: &Node<SE, Self>,
        _: &EntityId,
        _: &Attested<Event>,
    ) -> Result<(), AccessDenied> {
        Ok(())
    }

    fn validate_received_state<SE: StorageEngine>(
        &self,
        _: &Node<SE, Self>,
        _: &EntityId,
        _: &Attested<EntityState>,
    ) -> Result<(), AccessDenied> {
        Ok(())
    }

    fn validate_causal_assertion<SE: StorageEngine>(
        &self,
        _: &Node<SE, Self>,
        _: &EntityId,
        _: &proto::CausalAssertion,
    ) -> Result<(), AccessDenied> {
        Ok(())
    }
}

pub(super) fn set(property: PropertyId, value: &str) -> anyhow::Result<Operation> {
    let backend = LWWBackend::new();
    backend.set(property, Some(Value::String(value.into())));
    Ok(Operation::Backend { backend: "lww".into(), operations: backend.to_operations()?.unwrap() })
}

#[tokio::test]
async fn local_creation_commits_after_its_events_arrive_remotely() -> anyhow::Result<()> {
    let storage = Arc::new(TestStorage::default());
    let node = Node::new_durable(storage.clone(), crate::policy::PermissiveAgent::new());
    node.system.create().await?;
    node.wait_ready().await?;
    let context = node.context(DEFAULT_CONTEXT)?;
    let [a, b] = [1, 2].map(|byte| ModelId::EntityId(EntityId::from_bytes([byte; 32])));

    for echoed in [1, 2] {
        let trx = context.begin();
        let entity =
            trx.add_entity(LocalTrxEntity::new(node.system.root_id(), AuthorId::Unknown, node.entities.system_epoch(), trx.alive.clone()));
        entity.add_membership(a)?;
        let id = entity.id();
        entity.add_membership(b)?;
        let view = entity.read();
        entity.mint_event()?;
        let events = entity.data().events();

        // A subscription can deliver some or all of our events before our local commit finishes.
        commit_transaction(&node, &DEFAULT_CONTEXT, proto::TransactionId::new(), events[..echoed].to_vec()).await?;
        trx.commit().await?;

        assert_eq!(view.memberships(), [a, b].into_iter().collect());
        assert_eq!(storage.get_state(id).await?.payload.state.head, proto::Clock::singleton(&events[1].payload));
        assert_eq!(storage.dump_entity_events(id).await?.len(), 2);
    }
    Ok(())
}

/// A transaction creates an entity and commits it. A write made afterwards through a backend handle taken from the
/// transaction entity does not show in the resident.
#[tokio::test]
async fn a_creations_resident_does_not_share_backends_with_its_transaction_entity() -> anyhow::Result<()> {
    let storage = Arc::new(TestStorage::default());
    let node = Node::new_durable(storage.clone(), crate::policy::PermissiveAgent::new());
    node.system.create().await?;
    node.wait_ready().await?;
    let title = PropertyId::EntityId(EntityId::from_bytes([1; 32]));

    let trx = node.context(DEFAULT_CONTEXT)?.begin();
    let creation =
        trx.add_entity(LocalTrxEntity::new(node.system.root_id(), AuthorId::Unknown, node.entities.system_epoch(), trx.alive.clone()));
    creation.add_membership(ModelId::EntityId(EntityId::from_bytes([2; 32])))?;
    let lww = creation.get_backend::<LWWBackend>()?;
    lww.set(title, Some(Value::String("committed".into())));
    let view = creation.read();
    trx.commit().await?;

    lww.set(title, Some(Value::String("late".into())));
    let resident = node.entities.get(&view.id()).expect("the view holds the resident");
    assert_eq!(resident.value(&title), Some(Value::String("committed".into())));
    Ok(())
}

/// A transaction forks an entity, and a received commit advances the resident before the transaction commits. The
/// commit takes in what the resident gained, so storage accepts its first write, and the resident holds both edits.
#[tokio::test]
async fn a_commit_takes_in_what_its_upstream_gained_while_the_transaction_was_open() -> anyhow::Result<()> {
    let storage = Arc::new(TestStorage::default());
    let node = Node::new_durable(storage.clone(), crate::policy::PermissiveAgent::new());
    node.system.create().await?;
    node.wait_ready().await?;
    let [title, artist] = [1, 2].map(|byte| PropertyId::EntityId(EntityId::from_bytes([byte; 32])));
    let model = ModelId::EntityId(EntityId::from_bytes([3; 32]));
    let genesis = Event::genesis(
        node.system.root_id(),
        AuthorId::Unknown,
        OperationSet(vec![Operation::Membership(Membership::Add(model)), set(title, "initial")?]),
    );
    commit_transaction(&node, &DEFAULT_CONTEXT, proto::TransactionId::new(), vec![genesis.clone().into()]).await?;
    let getter = LocalEventGetter::new(storage.clone(), true);
    let resident =
        node.entities.get_or_retrieve(&LocalStateGetter::new(storage.clone()), &getter, &genesis.entity_id).await?.expect("committed");

    let trx = node.context(DEFAULT_CONTEXT)?.begin();
    let edit = trx.add_entity(LocalTrxEntity::edit(&resident, AuthorId::Unknown, trx.alive.clone())?);
    edit.get_backend::<LWWBackend>()?.set(title, Some(Value::String("mine".into())));
    let received =
        Event::update(genesis.entity_id, proto::Clock::singleton(&genesis), AuthorId::Unknown, OperationSet(vec![set(artist, "theirs")?]));
    commit_transaction(&node, &DEFAULT_CONTEXT, proto::TransactionId::new(), vec![received.into()]).await?;
    trx.commit().await?;

    assert_eq!(storage.refused_commits(), 0, "storage accepted the commit's first write");
    assert_eq!(resident.value(&title), Some(Value::String("mine".into())));
    assert_eq!(resident.value(&artist), Some(Value::String("theirs".into())));
    assert_eq!(storage.get_state(genesis.entity_id).await?.payload.state, resident.to_state()?);
    Ok(())
}

#[tokio::test]
async fn failed_add_event_poisons_the_transaction_even_if_the_error_is_caught() -> anyhow::Result<()> {
    let storage = Arc::new(TestStorage::default());
    let node = Node::new_durable(storage.clone(), crate::policy::PermissiveAgent::new());
    node.system.create().await?;
    node.wait_ready().await?;
    let policy = crate::policy::ContextPolicy::from_credentials(&node.policy_agent, &DEFAULT_CONTEXT);
    let valid: Attested<Event> = Event::genesis(
        node.system.root_id(),
        AuthorId::Unknown,
        OperationSet(vec![Operation::Membership(Membership::Add(ModelId::EntityId(EntityId::from_bytes([1; 32]))))]),
    )
    .into();
    let invalid: Attested<Event> = Event::genesis(node.system.root_id(), AuthorId::Unknown, OperationSet::default()).into();
    let mut trx = crate::transaction::remote::RemoteTransaction::new(&node, &policy);
    trx.add_event(&valid).await?;
    let id = valid.payload.entity_id;
    assert!(node.entities.get(&id).is_none());
    assert!(trx.add_event(&invalid).await.is_err());
    assert!(matches!(trx.add_event(&valid).await, Err(TransactionError::Mutation(MutationError::TransactionFailed))));
    assert!(matches!(trx.commit().await, Err(TransactionError::Mutation(MutationError::TransactionFailed))));
    assert!(node.entities.get(&id).is_none());
    assert!(matches!(storage.get_state(id).await, Err(crate::error::RetrievalError::EntityNotFound(_))));
    assert!(storage.dump_entity_events(id).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn fork_commit_publishes_to_resident() -> anyhow::Result<()> {
    let storage = Arc::new(TestStorage::default());
    let getter = LocalEventGetter::new(storage.clone(), false);
    let property = PropertyId::EntityId(EntityId::from_bytes([1; 32]));
    let genesis = Event::genesis(None, AuthorId::Unknown, OperationSet(vec![set(property, "Alice")?]));

    let entities = crate::entity::WeakEntitySet::new(crate::schema::SystemEpoch::allocate());
    let fork = RemoteTrxEntity::new(&genesis, entities.system_epoch())?;
    assert!(fork.data().upstream().is_none(), "nothing comes before a creation");
    fork.apply_events(&getter, std::slice::from_ref(&Attested::from(genesis.clone()))).await?;

    let update =
        Event::update(genesis.entity_id, proto::Clock::singleton(&genesis), AuthorId::Unknown, OperationSet(vec![set(property, "Bob")?]));
    fork.apply_events(&getter, std::slice::from_ref(&Attested::from(update.clone()))).await?;
    let branch_property = PropertyId::EntityId(EntityId::from_bytes([2; 32]));
    let branch = Event::update(
        genesis.entity_id,
        proto::Clock::singleton(&genesis),
        AuthorId::Unknown,
        OperationSet(vec![set(branch_property, "branch")?]),
    );
    let branch = Attested::opt(branch, Some(proto::Attestation(vec![1, 2, 3])));
    // Divergence must find the earlier fork events without storage or explicit staging.
    fork.apply_events(&getter, std::slice::from_ref(&branch)).await?;
    assert_eq!(fork.read().value(&branch_property), Some(Value::String("branch".into())));
    assert_eq!(fork.data().events().last(), Some(&branch), "received attestations are retained unchanged");
    // Redelivered events must not appear twice in the published change.
    fork.apply_events(&getter, std::slice::from_ref(&Attested::from(genesis.clone()))).await?;
    assert!(entities.get(&genesis.entity_id).is_none());

    let expected_events = vec![genesis.clone().into(), update.clone().into(), branch.clone()];
    let announcement = fork.data().events_since_base(&getter).await?;
    let mut transaction = storage.transaction();
    transaction.add_events(&expected_events).await?;
    let state = EntityState { entity_id: fork.id(), state: fork.to_state()? };
    transaction.set_state(&fork.data().base_head(), &Attested::from(state)).await?;
    transaction.commit().await?;
    let (resident, events) = fork.commit(&entities, announcement)?.expect("creation").into_parts();
    assert_eq!(entities.get(&genesis.entity_id), Some(resident.clone()));
    assert_eq!(events, expected_events);
    assert_eq!(resident.head(), proto::Clock::from_events([&update, &branch.payload]));
    assert_eq!(resident.value(&property), Some(Value::String("Bob".into())));
    assert_eq!(resident.value(&branch_property), Some(Value::String("branch".into())));
    assert_eq!(storage.get_state(resident.id()).await?.payload.state, resident.to_state()?);

    let retry = RemoteTrxEntity::edit(&resident)?;
    retry.apply_events(&getter, std::slice::from_ref(&Attested::from(update.clone()))).await?;
    let announcement = retry.data().events_since_base(&getter).await?;
    let mut transaction = storage.transaction();
    transaction.add_events(&retry.data().events()).await?;
    let state = EntityState { entity_id: retry.id(), state: retry.to_state()? };
    transaction.set_state(&retry.data().base_head(), &Attested::from(state)).await?;
    transaction.commit().await?;
    assert!(retry.commit(&entities, announcement)?.is_none(), "already-published events do not notify again");
    assert_eq!(resident.head(), proto::Clock::from_events([&update, &branch.payload]));
    assert_eq!(storage.get_state(resident.id()).await?.payload.state, resident.to_state()?);
    Ok(())
}

#[tokio::test]
async fn conflict_rechecks_policy_against_the_winning_state() -> anyhow::Result<()> {
    let owner = PropertyId::EntityId(EntityId::from_bytes([1; 32]));
    let title = PropertyId::EntityId(EntityId::from_bytes([2; 32]));
    let agent = OwnerOnlyAgent { owner, checked_owners: Arc::default(), checked_befores: Arc::default(), checked_afters: Arc::default() };
    let storage = Arc::new(TestStorage::default());
    let node = Node::new_durable(storage.clone(), agent.clone());
    node.system.create().await?;
    node.wait_ready().await?;
    let events = LocalEventGetter::new(storage.clone(), false);
    let genesis = Event::genesis(
        Some(EntityId::from_bytes([3; 32])),
        AuthorId::Unknown,
        OperationSet(vec![Operation::Membership(Membership::Add(ModelId::EntityId(EntityId::from_bytes([4; 32])))), set(owner, "Alice")?]),
    );
    events.stage_event(genesis.clone());
    let candidate = RemoteTrxEntity::new(&genesis, node.entities.system_epoch())?;
    candidate.apply_events(&events, std::slice::from_ref(&Attested::from(genesis.clone()))).await?;
    let announcement = candidate.data().events_since_base(&events).await?;
    let mut transaction = storage.transaction();
    let created = EntityState { entity_id: candidate.id(), state: candidate.to_state()? };
    transaction.set_state(&proto::Clock::default(), &Attested::opt(created, None)).await?;
    transaction.add_events(&[Attested::opt(genesis.clone(), None)]).await?;
    transaction.commit().await?;
    let (entity, _) = candidate.commit(&node.entities, announcement)?.expect("creation").into_parts();

    let edit =
        Event::update(entity.id(), proto::Clock::singleton(&genesis), AuthorId::Unknown, OperationSet(vec![set(title, "Alice's edit")?]));
    events.stage_event(edit.clone());
    let (entered, entered_rx) = tokio::sync::oneshot::channel();
    let (release, release_rx) = tokio::sync::oneshot::channel();
    *storage.hold_commit.lock().unwrap() = Some((entered, release_rx));
    let pending = commit_transaction(&node, &DEFAULT_CONTEXT, proto::TransactionId::new(), vec![Attested::opt(edit.clone(), None)]);
    tokio::pin!(pending);
    assert!(futures::poll!(&mut pending).is_pending());
    entered_rx.await?;

    // Ownership changes after Alice's check but before her storage commit.
    let transfer = Event::update(entity.id(), proto::Clock::singleton(&genesis), AuthorId::Unknown, OperationSet(vec![set(owner, "Bob")?]));
    events.stage_event(transfer.clone());
    let candidate = RemoteTrxEntity::edit(&entity)?;
    candidate.apply_events(&events, std::slice::from_ref(&Attested::from(transfer.clone()))).await?;
    let announcement = candidate.data().events_since_base(&events).await?;
    let mut transaction = storage.transaction();
    let transferred = EntityState { entity_id: candidate.id(), state: candidate.to_state()? };
    transaction.set_state(&entity.head(), &Attested::opt(transferred, None)).await?;
    transaction.add_events(&[Attested::opt(transfer.clone(), None)]).await?;
    transaction.commit().await?;
    candidate.commit(&node.entities, announcement)?;
    release.send(()).unwrap();
    assert!(matches!(
        pending.await.unwrap_err().downcast_ref::<TransactionError>(),
        Some(TransactionError::Mutation(MutationError::AccessDenied(AccessDenied::ByPolicy(_))))
    ));
    assert_eq!(*agent.checked_owners.lock().unwrap(), vec![Some(Value::String("Alice".into())), Some(Value::String("Bob".into()))]);
    assert_eq!(storage.get_state(entity.id()).await?.payload.state.head, proto::Clock::singleton(&transfer));
    assert!(storage.get_events(vec![edit.id()]).await?.is_empty());
    assert_eq!(entity.value(&owner), Some(Value::String("Bob".into())));
    assert_eq!(entity.value(&title), None);
    Ok(())
}

/// A remote commit admits an update only at one more than the greatest generation among its parents, counting a
/// parent earlier in the same transaction: a claim above that is refused by the bound, and a refused transaction
/// stores none of its events.
#[tokio::test]
async fn remote_commit_admits_an_update_only_at_the_generation_its_parents_require() -> anyhow::Result<()> {
    let storage = Arc::new(TestStorage::default());
    let node = Node::new_durable(storage.clone(), crate::policy::PermissiveAgent::new());
    node.system.create().await?;
    node.wait_ready().await?;
    let model = ModelId::EntityId(EntityId::from_bytes([1; 32]));
    let genesis =
        Event::genesis(node.system.root_id(), AuthorId::Unknown, OperationSet(vec![Operation::Membership(Membership::Add(model))]));
    commit_transaction(&node, &DEFAULT_CONTEXT, proto::TransactionId::new(), vec![genesis.clone().into()]).await?;
    let update = |parent: &Event, claimed| {
        Event::update(
            genesis.entity_id,
            proto::Clock::new(vec![(claimed, parent.id())]).unwrap(),
            AuthorId::Unknown,
            OperationSet::default(),
        )
    };
    let honest = update(&genesis, 1);

    for (events, claimed, head) in [(vec![update(&genesis, 2)], 3, 1), (vec![honest.clone(), update(&honest, 3)], 4, 2)] {
        let attested = events.iter().cloned().map(Attested::from).collect();
        let error = commit_transaction(&node, &DEFAULT_CONTEXT, proto::TransactionId::new(), attested).await.unwrap_err();
        assert!(
            matches!(
                error.downcast_ref::<TransactionError>(),
                Some(TransactionError::Mutation(MutationError::LineageError(LineageError::BeyondHead { claimed: c, head: h, .. })))
                    if (*c, *h) == (claimed, head)
            ),
            "claimed {claimed}, head {head}: {error}"
        );
        assert!(storage.get_events(events.iter().map(Event::id).collect()).await?.is_empty());
        let stored = storage.get_state(genesis.entity_id).await?.payload.state;
        assert_eq!(stored.head, proto::Clock::singleton(&genesis));
    }

    commit_transaction(&node, &DEFAULT_CONTEXT, proto::TransactionId::new(), vec![honest.clone().into()]).await?;
    let stored = storage.get_state(genesis.entity_id).await?.payload.state;
    assert_eq!(stored.head, proto::Clock::singleton(&honest));
    Ok(())
}

/// A durable node holds the parents of everything it admits. An update naming a parent it does not hold claims more
/// than one above its head, so the bound refuses it before storing anything, rather than fetch that parent.
#[tokio::test]
async fn a_durable_node_refuses_an_update_whose_parent_it_does_not_hold() -> anyhow::Result<()> {
    let storage = Arc::new(TestStorage::default());
    let node = Node::new_durable(storage.clone(), crate::policy::PermissiveAgent::new());
    node.system.create().await?;
    node.wait_ready().await?;
    let model = ModelId::EntityId(EntityId::from_bytes([1; 32]));
    let genesis =
        Event::genesis(node.system.root_id(), AuthorId::Unknown, OperationSet(vec![Operation::Membership(Membership::Add(model))]));
    commit_transaction(&node, &DEFAULT_CONTEXT, proto::TransactionId::new(), vec![genesis.clone().into()]).await?;
    let unheld = Event::update(genesis.entity_id, proto::Clock::singleton(&genesis), AuthorId::Unknown, OperationSet::default());
    let child = Event::update(genesis.entity_id, proto::Clock::singleton(&unheld), AuthorId::Unknown, OperationSet::default());

    let error = commit_transaction(&node, &DEFAULT_CONTEXT, proto::TransactionId::new(), vec![child.clone().into()]).await.unwrap_err();
    assert!(
        matches!(
            error.downcast_ref::<TransactionError>(),
            Some(TransactionError::Mutation(MutationError::LineageError(LineageError::BeyondHead { event, claimed: 3, head: 1 })))
                if *event == child.id()
        ),
        "{error}"
    );
    assert!(storage.get_events(vec![child.id()]).await?.is_empty());
    let stored = storage.get_state(genesis.entity_id).await?.payload.state;
    assert_eq!(stored.head, proto::Clock::singleton(&genesis));
    Ok(())
}
