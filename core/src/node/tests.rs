use super::*;
use crate::connector::SendError;
use crate::node::handler::commit_transaction;
use crate::policy::{PermissiveAgent, DEFAULT_CONTEXT};
use crate::test_utils::TestStorage;
use ankurah_signals::Subscribe;

mod commit;
mod extensions;

#[derive(Clone)]
struct ClosedSender(proto::EntityId);

impl PeerSender for ClosedSender {
    fn send_message(&self, _: proto::NodeMessage) -> Result<(), SendError> { Err(SendError::ConnectionClosed) }
    fn recipient_node_id(&self) -> proto::EntityId { self.0 }
    fn cloned(&self) -> Box<dyn PeerSender> { Box::new(self.clone()) }
}

#[derive(Clone)]
struct RecordingSender(proto::EntityId, tokio::sync::mpsc::UnboundedSender<proto::NodeMessage>);

impl PeerSender for RecordingSender {
    fn send_message(&self, message: proto::NodeMessage) -> Result<(), SendError> {
        self.1.send(message).map_err(|_| SendError::ConnectionClosed)
    }
    fn recipient_node_id(&self) -> proto::EntityId { self.0 }
    fn cloned(&self) -> Box<dyn PeerSender> { Box::new(self.clone()) }
}

fn presence(id: proto::EntityId) -> proto::Presence { proto::Presence::new(id, false) }

#[tokio::test]
async fn presence_does_not_require_a_ready_catalog_but_rejects_a_halted_node() {
    let node = Node::new(Arc::new(TestStorage::default()), PermissiveAgent::new());
    let presence = tokio::time::timeout(std::time::Duration::from_secs(2), node.presence()).await.unwrap().unwrap();
    assert_eq!(presence.node_id, node.id);
    assert!(!presence.durable);
    assert_eq!(presence.protocol_version, proto::PROTOCOL_VERSION);
    assert_eq!(node.state().value(), NodeState::Startup);

    let halt_reason = node.lifecycle.halt(NodeHaltReason::CatalogLoad("test failure".into()));
    assert_eq!(node.state().value(), NodeState::Halted(halt_reason.clone()));
    assert_eq!(node.presence().await.unwrap_err(), PeerConnectionError::NodeHalted(halt_reason));
}

#[tokio::test]
async fn lifecycle_waits_for_the_catalog_and_never_revives_after_halting() {
    for halt_during_startup in [false, true] {
        let storage = Arc::new(TestStorage::default());
        let (entered, entered_rx) = oneshot::channel();
        let (release, release_rx) = oneshot::channel();
        storage.hold_fetch.lock().unwrap().insert(ComponentId::System(proto::SystemComponent::Model), (entered, release_rx));
        let node = Node::new_durable(storage, PermissiveAgent::new());
        let state = node.state();
        let run = node.run.clone();
        assert!(run.get());
        assert_eq!(state.value(), NodeState::Startup);
        assert_eq!(node.check_ready(), Err(NodeReadinessError::NotReady));
        let mut ready = Box::pin(node.wait_ready());
        assert!(futures::poll!(&mut ready).is_pending());
        let (changes, observed) = std::sync::mpsc::channel();
        let _subscription = state.subscribe(changes);
        entered_rx.await.unwrap();
        assert_eq!(state.value(), NodeState::Startup);
        assert!(run.get());
        assert_eq!(node.check_ready(), Err(NodeReadinessError::NotReady));
        assert!(futures::poll!(&mut ready).is_pending());

        let reason = NodeHaltReason::CatalogLoad("first reason".into());
        if halt_during_startup {
            node.lifecycle.halt(reason.clone());
            assert_eq!(ready.await, Err(NodeReadinessError::Halted(reason.clone())));
            release.send(()).unwrap();
        } else {
            release.send(()).unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(2), ready).await.unwrap().unwrap();
            assert_eq!(node.check_ready(), Ok(()));
            assert!(run.get());
            assert_eq!(observed.try_recv().unwrap(), NodeState::Running);
            node.lifecycle.halt(reason.clone());
        }
        assert_eq!(observed.try_recv().unwrap(), NodeState::Halted(reason.clone()));
        assert_eq!(node.lifecycle.halt(NodeHaltReason::CatalogLoad("later reason".into())), reason);
        node.lifecycle.mark_running();
        assert_eq!(node.check_ready(), Err(NodeReadinessError::Halted(reason.clone())));
        assert_eq!(node.wait_ready().await, Err(NodeReadinessError::Halted(reason.clone())));
        assert_eq!(state.value(), NodeState::Halted(reason));
        assert!(!run.get());
    }
}

#[tokio::test]
async fn dropping_a_starting_node_cancels_its_readiness_wait() {
    let storage = Arc::new(TestStorage::default());
    let weak_storage = Arc::downgrade(&storage);
    let node = Node::new(storage, PermissiveAgent::new());
    let weak = node.weak();
    let run = node.run.clone();
    drop(node);
    assert!(weak.upgrade().is_none());
    assert!(!run.get());
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while weak_storage.upgrade().is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn disconnect_releases_pending_requests() {
    let node = Node::new(Arc::new(TestStorage::default()), PermissiveAgent::new());
    let peer = proto::EntityId::random();
    let (sent, _messages) = tokio::sync::mpsc::unbounded_channel();
    node.register_peer(presence(peer), Box::new(RecordingSender(peer, sent))).await.unwrap();
    let request = node.request(peer, &DEFAULT_CONTEXT, proto::NodeRequestBody::Get { ids: vec![] });
    tokio::pin!(request);
    assert!(futures::poll!(&mut request).is_pending());

    node.deregister_peer(peer);
    assert!(matches!(futures::poll!(&mut request), std::task::Poll::Ready(Err(RequestError::InternalChannelClosed))));
}

#[tokio::test]
async fn reset_cancels_a_subscription_reply_before_it_can_write_to_the_empty_store() -> anyhow::Result<()> {
    let storage = Arc::new(TestStorage::default());
    let node = Node::new(storage.clone(), PermissiveAgent::new());
    let peer = proto::EntityId::random();
    let (sent, mut messages) = tokio::sync::mpsc::unbounded_channel();
    node.register_peer(proto::Presence { durable: true, ..presence(peer) }, Box::new(RecordingSender(peer, sent))).await?;

    // Startup subscribes to the catalog. Pause the first snapshot after the request has completed.
    let deadline = std::time::Duration::from_secs(2);
    let Some(proto::NodeMessage::Request { request, .. }) = tokio::time::timeout(deadline, messages.recv()).await? else {
        anyhow::bail!("expected a catalog request");
    };
    let proto::NodeRequestBody::SubscribeQuery { query_id, selection, .. } = request.body else {
        anyhow::bail!("expected a catalog subscription");
    };
    let model = selection.predicate.referenced_models().into_iter().next().unwrap();
    let genesis = proto::Event::genesis(
        proto::AuthorId::Unknown,
        proto::OperationSet(vec![proto::Operation::Membership(proto::Membership::Add(model))]),
    );
    let state = proto::State { memberships: [model].into(), head: proto::Clock::singleton(&genesis), ..Default::default() };
    let delta = proto::EntityDelta {
        entity_id: genesis.entity_id,
        content: proto::DeltaContent::StateSnapshot { state: proto::StateFragment { state, attestations: Default::default() } },
    };
    let (entered, writing) = oneshot::channel();
    let (release, resume) = oneshot::channel();
    *storage.hold_set_state.lock().unwrap() = Some((entered, resume));
    node.handle_message(proto::NodeMessage::Response(proto::NodeResponse {
        request_id: request.id,
        from: peer,
        to: node.id,
        body: proto::NodeResponseBody::QuerySubscribed { query_id, deltas: vec![delta] },
    }))
    .await?;
    tokio::time::timeout(deadline, writing).await??;
    tokio::time::timeout(deadline, node.reset()).await??;
    assert!(release.send(()).is_err(), "the pending write survived reset");
    assert!(matches!(storage.get_state(genesis.entity_id).await, Err(RetrievalError::EntityNotFound(_))));
    Ok(())
}

#[tokio::test]
async fn ephemeral_node_imports_locally_until_halted() -> anyhow::Result<()> {
    let node = Node::new(Arc::new(TestStorage::default()), PermissiveAgent::new());
    let model = ComponentId::EntityId(proto::EntityId::random());
    let operations = proto::OperationSet(vec![proto::Operation::Membership(proto::Membership::Add(model))]);
    let genesis = proto::Event::genesis(proto::AuthorId::Unknown, operations);
    let update = proto::Event::update(genesis.entity_id, proto::Clock::singleton(&genesis), proto::AuthorId::Unknown, Default::default());
    let events = [genesis.clone().into(), update.clone().into()];
    node.import_events(&events).await?;
    node.import_events(&events).await?;
    assert_eq!(node.storage.get_state(genesis.entity_id).await?.payload.state.head, proto::Clock::singleton(&update));

    node.reset().await?;
    assert!(matches!(node.import_events(&events).await, Err(MutationError::NodeHalted(NodeHaltReason::Reset))));
    Ok(())
}

#[tokio::test]
async fn halt_cancels_an_inflight_read_and_rejects_new_work() {
    let storage = Arc::new(TestStorage::default());
    let node = Node::new_durable(storage.clone(), PermissiveAgent::new());
    node.wait_ready().await.unwrap();
    let transaction = node.privileged_context().begin();
    let id = transaction.create(&crate::schema::catalog::SysModelRow { label: "test".into(), name: "Test".into() }).await.unwrap().id();
    transaction.commit().await.unwrap();
    let peer = proto::EntityId::random();
    node.register_peer(presence(peer), Box::new(ClosedSender(peer))).await.unwrap();

    let model = ComponentId::System(proto::SystemComponent::Model);
    let (entered, entered_rx) = oneshot::channel();
    let (release, release_rx) = oneshot::channel();
    storage.hold_fetch.lock().unwrap().insert(model, (entered, release_rx));
    let selection = ankql::ast::Selection::<Resolved> { predicate: ankql::ast::Predicate::member_of(model), order_by: None, limit: None };
    let read = node.fetch_entities_from_local(&selection);
    tokio::pin!(read);
    assert!(futures::poll!(&mut read).is_pending());
    entered_rx.await.unwrap();

    let reason = node.lifecycle.halt(NodeHaltReason::CatalogLoad("fixture".into()));
    assert!(matches!(read.await, Err(RetrievalError::NodeHalted(error)) if error == reason));
    assert!(release.send(()).is_err());
    assert!(matches!(node.fetch_entities_from_local(&selection).await, Err(RetrievalError::NodeHalted(error)) if error == reason));
    assert!(matches!(
        node.request(peer, &DEFAULT_CONTEXT, proto::NodeRequestBody::Get { ids: vec![id] }).await,
        Err(RequestError::NodeHalted(error)) if error == reason
    ));
    assert!(node.handle_message(proto::NodeMessage::UnsubscribeQuery { from: peer, query_id: proto::QueryId::new() }).await.is_err());
}

#[tokio::test]
async fn remote_creations_are_not_registered_or_published_before_storage_succeeds() -> anyhow::Result<()> {
    let storage = Arc::new(TestStorage::default());
    let node = Node::new_durable(storage.clone(), PermissiveAgent::new());
    node.wait_ready().await?;
    let a = ComponentId::EntityId(proto::EntityId::random());
    let b = ComponentId::EntityId(proto::EntityId::random());
    let membership = |model| proto::OperationSet(vec![proto::Operation::Membership(proto::Membership::Add(model))]);
    let genesis = proto::Event::genesis(proto::AuthorId::Unknown, membership(a));
    let update = proto::Event::update(genesis.entity_id, proto::Clock::singleton(&genesis), proto::AuthorId::Unknown, membership(b));
    let other_genesis = proto::Event::genesis(proto::AuthorId::Unknown, membership(b));
    let other_update =
        proto::Event::update(other_genesis.entity_id, proto::Clock::singleton(&other_genesis), proto::AuthorId::Unknown, membership(a));

    let events = vec![genesis.clone().into(), other_genesis.clone().into(), update.clone().into(), other_update.clone().into()];
    let subscription = node.reactor.subscribe();
    subscription.add_entity_subscriptions([genesis.entity_id, other_genesis.entity_id]);
    let (updates, received) = std::sync::mpsc::channel();
    let _guard = subscription.subscribe(move |update| updates.send(update).unwrap());

    storage.fail_next_commit();
    let error = commit_transaction(&node, &DEFAULT_CONTEXT, proto::TransactionId::new(), events.clone()).await.unwrap_err();
    assert!(error.to_string().contains("test storage commit failed"), "{error}");
    assert!(node.entities.get(&genesis.entity_id).is_none());
    assert!(storage.dump_entity_events(genesis.entity_id).await?.is_empty());
    assert!(node.entities.get(&other_genesis.entity_id).is_none());
    assert!(storage.dump_entity_events(other_genesis.entity_id).await?.is_empty());
    assert!(received.try_recv().is_err());

    commit_transaction(&node, &DEFAULT_CONTEXT, proto::TransactionId::new(), events).await?;
    let changes = received.try_recv()?.items;
    let resident = changes.iter().find(|change| change.entity.id() == genesis.entity_id).unwrap().entity.clone();
    let other_resident = changes.iter().find(|change| change.entity.id() == other_genesis.entity_id).unwrap().entity.clone();
    assert_eq!(resident.head(), proto::Clock::singleton(&update));
    assert_eq!(resident.memberships(), [a, b].into_iter().collect());
    assert_eq!(storage.dump_entity_events(genesis.entity_id).await?.len(), 2);
    assert_eq!(other_resident.head(), proto::Clock::singleton(&other_update));
    assert_eq!(other_resident.memberships(), [a, b].into_iter().collect());
    assert_eq!(storage.dump_entity_events(other_genesis.entity_id).await?.len(), 2);
    assert_eq!(changes.len(), 2, "one change per entity, not per event");
    for (entity, expected) in [
        (genesis.entity_id, vec![genesis.into(), update.into()]),
        (other_genesis.entity_id, vec![other_genesis.into(), other_update.into()]),
    ] {
        assert_eq!(changes.iter().find(|change| change.entity.id() == entity).unwrap().events, expected);
    }
    assert!(received.try_recv().is_err());
    assert_eq!(node.entities.get(&resident.id()), Some(resident));
    Ok(())
}

#[tokio::test]
async fn remote_commit_waits_for_the_winners_resident_publication() -> anyhow::Result<()> {
    let storage = Arc::new(TestStorage::default());
    let node = Node::new_durable(storage.clone(), PermissiveAgent::new());
    node.wait_ready().await?;
    let [a, b, c] = [1, 2, 3].map(|byte| ComponentId::EntityId(proto::EntityId::from_bytes([byte; 32])));
    let membership = |model| proto::OperationSet(vec![proto::Operation::Membership(proto::Membership::Add(model))]);
    let genesis = proto::Event::genesis(proto::AuthorId::Unknown, membership(a));
    let id = genesis.entity_id;
    commit_transaction(&node, &DEFAULT_CONTEXT, proto::TransactionId::new(), vec![Attested::opt(genesis.clone(), None)]).await?;
    let getter = LocalEventGetter::new(storage.clone(), true);
    let entity = node.entities.get_or_retrieve(&LocalStateGetter::new(storage.clone()), &getter, &id).await?.unwrap();
    let ours = proto::Event::update(id, proto::Clock::singleton(&genesis), proto::AuthorId::Unknown, membership(c));
    let other = proto::Event::update(id, proto::Clock::singleton(&genesis), proto::AuthorId::Unknown, membership(b));
    let expected_events = [other.id(), ours.id()];
    let subscription = node.reactor.subscribe();
    subscription.add_entity_subscriptions([id]);
    let (updates, received) = std::sync::mpsc::channel();
    let _guard = subscription.subscribe(move |update| updates.send(update).unwrap());
    let (entered, entered_rx) = tokio::sync::oneshot::channel();
    let (release, release_rx) = tokio::sync::oneshot::channel();
    *storage.hold_after_commit.lock().unwrap() = Some((entered, release_rx));
    let winner = commit_transaction(&node, &DEFAULT_CONTEXT, proto::TransactionId::new(), vec![Attested::opt(other, None)]);
    tokio::pin!(winner);
    assert!(futures::poll!(&mut winner).is_pending());
    entered_rx.await?;

    assert_eq!(storage.get_state(id).await?.payload.state.memberships, [a, b].into_iter().collect());
    assert_eq!(entity.memberships(), [a].into_iter().collect());
    let pending = commit_transaction(&node, &DEFAULT_CONTEXT, proto::TransactionId::new(), vec![Attested::opt(ours, None)]);
    tokio::pin!(pending);
    assert!(futures::poll!(&mut pending).is_pending());
    assert_eq!(entity.memberships(), [a].into_iter().collect());
    assert!(received.try_recv().is_err());
    release.send(()).unwrap();
    winner.await?;
    assert_eq!(entity.memberships(), [a, b].into_iter().collect());
    pending.await?;

    assert_eq!(entity.memberships(), [a, b, c].into_iter().collect());
    assert_eq!(entity.to_state()?, storage.get_state(id).await?.payload.state);
    let notified: Vec<_> =
        received.try_iter().flat_map(|update| update.items).flat_map(|item| item.events).map(|event| event.payload.id()).collect();
    assert_eq!(notified, expected_events);
    Ok(())
}
