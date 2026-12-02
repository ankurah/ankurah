mod common;

use ankurah::core::{
    entity::{Entity, EntityStateRef},
    error::ValidationError,
    node::NodeInner,
    policy::{AccessDenied, DefaultContext, PolicyAgent},
    storage::StorageTransaction,
    transaction::PeerSyncStatus,
    util::Iterable,
};
use ankurah::Mutable;
use common::*;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
};
use std::time::Duration;
use tokio::sync::Notify;

#[derive(Clone, Default)]
struct PeerPolicy {
    refuse_writes: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl PolicyAgent for PeerPolicy {
    type ContextData = &'static DefaultContext;

    fn sign_request<SE: StorageEngine, C: Iterable<Self::ContextData>>(
        &self,
        _: &NodeInner<SE, Self>,
        credentials: &C,
        _: &proto::NodeRequest,
    ) -> Result<Vec<proto::AuthData>, AccessDenied> {
        Ok(credentials.iterable().map(|_| proto::AuthData(vec![])).collect())
    }

    async fn check_request<SE: StorageEngine, A: Iterable<proto::AuthData> + Send + Sync>(
        &self,
        _: &Node<SE, Self>,
        auth: &A,
        _: &proto::NodeRequest,
    ) -> Result<Vec<Self::ContextData>, ValidationError> {
        Ok(auth.iterable().map(|_| DEFAULT_CONTEXT).collect())
    }

    fn check_write_event<SE: StorageEngine>(
        &self,
        _: &Node<SE, Self>,
        _: &Self::ContextData,
        _: Option<EntityStateRef<'_>>,
        _: EntityStateRef<'_>,
    ) -> Result<(), AccessDenied> {
        if self.refuse_writes.load(Ordering::Acquire) {
            Err(AccessDenied::ByPolicy("peer refuses this write"))
        } else {
            Ok(())
        }
    }

    fn validate_received_event<SE: StorageEngine>(
        &self,
        _: &Node<SE, Self>,
        _: &EntityId,
        _: &proto::Attested<proto::Event>,
    ) -> Result<(), AccessDenied> {
        Ok(())
    }

    fn attest_state<SE: StorageEngine>(&self, _: &Node<SE, Self>, _: &proto::EntityState) -> Option<proto::Attestation> { None }

    fn validate_received_state<SE: StorageEngine>(
        &self,
        _: &Node<SE, Self>,
        _: &EntityId,
        _: &proto::Attested<proto::EntityState>,
    ) -> Result<(), AccessDenied> {
        Ok(())
    }

    fn query_predicate<C: Iterable<Self::ContextData>>(&self, _: &C) -> Result<ankql::ast::Predicate<ankql::ast::Resolved>, AccessDenied> {
        Ok(ankql::ast::Predicate::True)
    }

    fn check_write(&self, _: &Self::ContextData, _: &Entity, _: Option<&proto::Event>) -> Result<(), AccessDenied> { Ok(()) }

    fn validate_causal_assertion<SE: StorageEngine>(
        &self,
        _: &Node<SE, Self>,
        _: &EntityId,
        _: &proto::CausalAssertion,
    ) -> Result<(), AccessDenied> {
        Ok(())
    }
}

enum PeerOutcome {
    Accept,
    Refuse,
    CancelWait,
}

/// Hold the actual outgoing commit request. Local persistence, view redirection, and reactor delivery must all
/// have finished before that request can reach the peer, regardless of its eventual delivery result.
async fn commits_locally_before_the_peer_answers(outcome: PeerOutcome) -> anyhow::Result<()> {
    let policy = PeerPolicy::default();
    let peer = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), policy.clone());
    peer.system.create().await?;
    let origin = Node::new(Arc::new(SledStorageEngine::new_test()?), PermissiveAgent::new());
    let target = Arc::new(Mutex::new(None));
    let sent = Arc::new(Notify::new());
    let sends = Arc::new(AtomicUsize::new(0));
    let (_connection, gate) = {
        let (target, sent, sends) = (target.clone(), sent.clone(), sends.clone());
        GatedConnection::new(&origin, &peer, move |message| {
            if let proto::NodeMessage::Request {
                request: proto::NodeRequest { body: proto::NodeRequestBody::CommitTransaction { events, .. }, .. },
                ..
            } = message
            {
                if events.iter().any(|event| Some(event.payload.entity_id) == *target.lock().unwrap()) {
                    sends.fetch_add(1, Ordering::SeqCst);
                    sent.notify_one();
                    return true;
                }
            }
            false
        })
        .await
    };
    let context = origin.context_async(DEFAULT_CONTEXT).await?;
    let query = context.query_wait::<AlbumView>("true").await?;
    query.wait_durable_answered().await?;
    let heard = Arc::new(Mutex::new(Vec::new()));
    let _listener = {
        let heard = heard.clone();
        query.subscribe(move |changes: ChangeSet<AlbumView>| {
            heard.lock().unwrap().extend(changes.changes.iter().filter(|change| change.kind() != ChangeKind::Initial).map(|change| {
                (change.kind(), change.entity().id(), change.events().iter().map(|event| event.payload.id()).collect::<Vec<_>>())
            }));
        })
    };

    let transaction = context.begin();
    let peer_sync = transaction.peer_sync();
    assert!(matches!(peer_sync.peek(), PeerSyncStatus::NotStarted));
    let mutable = transaction.create(&Album { name: "locally committed".into(), year: "2026".into() }).await?;
    let retained = mutable.read()?;
    let id = retained.id();
    *target.lock().unwrap() = Some(id);
    policy.refuse_writes.store(matches!(outcome, PeerOutcome::Refuse), Ordering::Release);
    let committing = tokio::spawn(transaction.commit_and_return_events());
    sent.notified().await;
    assert!(!committing.is_finished(), "the peer has not handled its request yet");
    assert!(matches!(peer_sync.peek(), PeerSyncStatus::Pending));

    let stored = origin.storage.get_state(id).await?;
    let stored_events = origin.storage.dump_entity_events(id).await?;
    assert_eq!(stored_events.len(), 1, "genesis has already been persisted locally");
    let resident = origin.get_resident_entity(id).expect("local publication preceded relay");
    assert_eq!(resident.to_state()?, stored.payload.state);
    assert_eq!(retained.entity().head(), resident.head());
    assert_eq!(retained.name()?, "locally committed");
    let probe = context.begin();
    retained.edit(&probe)?;
    probe.rollback();
    assert_eq!(
        *heard.lock().unwrap(),
        vec![(ChangeKind::Add, id, vec![stored_events[0].payload.id()])],
        "the reactor delivered the local creation before its peer request"
    );
    assert!(peer.storage.get_state(id).await.is_err(), "the peer has not seen this creation");

    match outcome {
        PeerOutcome::CancelWait => {
            committing.abort();
            assert!(committing.await.unwrap_err().is_cancelled());
            assert!(matches!(peer_sync.peek(), PeerSyncStatus::Interrupted));
        }
        PeerOutcome::Accept | PeerOutcome::Refuse => {
            gate.release_held(&peer).await;
            let events = committing.await??;
            assert_eq!(events, stored_events.iter().map(|event| event.payload.clone()).collect::<Vec<_>>());
            if matches!(outcome, PeerOutcome::Refuse) {
                let PeerSyncStatus::Failed(error) = peer_sync.peek() else { panic!("expected peer refusal") };
                assert!(error.contains("rejected: access denied"), "{error}");
                assert!(peer.storage.get_state(id).await.is_err(), "the peer refused persistence");
            } else {
                assert!(matches!(peer_sync.peek(), PeerSyncStatus::Complete));
                assert_eq!(peer.storage.get_state(id).await?.payload.state, stored.payload.state);
            }
        }
    }
    assert_eq!(sends.load(Ordering::SeqCst), 1, "peer outcomes must not restart the local storage retry loop");
    assert_eq!(origin.storage.get_state(id).await?, stored);
    assert_eq!(origin.storage.dump_entity_events(id).await?, stored_events);
    assert_eq!(retained.name()?, "locally committed", "transaction drop must not roll back committed views");
    assert_eq!(heard.lock().unwrap().len(), 1, "the local write was published once");
    Ok(())
}

#[tokio::test]
async fn peer_acceptance_follows_local_storage_resident_views_and_reactor() -> anyhow::Result<()> {
    tokio::time::timeout(Duration::from_secs(30), commits_locally_before_the_peer_answers(PeerOutcome::Accept)).await?
}

#[tokio::test]
async fn peer_refusal_updates_its_signal_without_failing_or_rolling_back_the_local_commit() -> anyhow::Result<()> {
    tokio::time::timeout(Duration::from_secs(30), commits_locally_before_the_peer_answers(PeerOutcome::Refuse)).await?
}

#[tokio::test]
async fn canceling_the_peer_wait_reports_interruption_without_rolling_back_the_local_commit() -> anyhow::Result<()> {
    tokio::time::timeout(Duration::from_secs(30), commits_locally_before_the_peer_answers(PeerOutcome::CancelWait)).await?
}

#[tokio::test]
async fn an_initialized_ephemeral_node_can_commit_without_a_connected_durable_peer() -> anyhow::Result<()> {
    tokio::time::timeout(Duration::from_secs(30), async {
        let peer = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), PermissiveAgent::new());
        peer.system.create().await?;
        let origin = Node::new(Arc::new(SledStorageEngine::new_test()?), PermissiveAgent::new());
        let connection = LocalProcessConnection::new(&origin, &peer).await?;
        let context = origin.context_async(DEFAULT_CONTEXT).await?;
        context.resolve_model_id::<Album>().await?;
        drop(connection);
        assert!(origin.get_durable_peers().is_empty());

        let transaction = context.begin();
        let peer_sync = transaction.peer_sync();
        let retained = transaction.create(&Album { name: "offline".into(), year: "2026".into() }).await?.read()?;
        let id = retained.id();
        transaction.commit().await?;
        assert!(matches!(peer_sync.peek(), PeerSyncStatus::Complete));
        assert_eq!(retained.name()?, "offline");
        assert_eq!(origin.storage.dump_entity_events(id).await?.len(), 1);
        assert_eq!(origin.get_resident_entity(id).unwrap().to_state()?, origin.storage.get_state(id).await?.payload.state);
        assert!(peer.storage.get_state(id).await.is_err());
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn a_durable_peers_refusal_does_not_prevent_delivery_to_the_remaining_peers() -> anyhow::Result<()> {
    tokio::time::timeout(Duration::from_secs(30), async {
        let origin = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), PermissiveAgent::new());
        origin.system.create().await?;
        let context = origin.context_async(DEFAULT_CONTEXT).await?;
        context.resolve_model_id::<Album>().await?;

        // Provision two independent durable stores with this system and catalog before connecting them.
        let initial = origin.storage.fetch_states(&ankql::ast::Predicate::True.into()).await?;
        let mut peers = Vec::new();
        for _ in 0..2 {
            let storage = Arc::new(SledStorageEngine::new_test()?);
            let mut snapshot = storage.transaction();
            for state in &initial {
                snapshot.add_events(&origin.storage.dump_entity_events(state.payload.entity_id).await?).await?;
                snapshot.set_state(&proto::Clock::default(), state).await?;
            }
            snapshot.commit().await?;
            let policy = PeerPolicy::default();
            let peer = Node::new_durable(storage.clone(), policy.clone());
            peer.wait_ready().await?;
            peers.push((peer, policy));
        }
        peers.sort_by_key(|(peer, _)| peer.id);
        let [(refusing, refusing_policy), (accepting, _)] = peers.as_slice() else { unreachable!() };
        let _first_connection = LocalProcessConnection::new(&origin, refusing).await?;
        let _second_connection = LocalProcessConnection::new(&origin, accepting).await?;
        assert_eq!(origin.get_durable_peers(), vec![refusing.id, accepting.id], "the refusing peer must be attempted first");
        refusing_policy.refuse_writes.store(true, Ordering::Release);

        let transaction = context.begin();
        let peer_sync = transaction.peer_sync();
        let retained = transaction.create(&Album { name: "replicated despite refusal".into(), year: "2026".into() }).await?.read()?;
        let id = retained.id();
        transaction.commit().await?;

        let PeerSyncStatus::Failed(error) = peer_sync.peek() else { panic!("the first peer refused the write") };
        assert!(error.contains(&refusing.id.to_string()), "{error}");
        assert!(error.contains("rejected: access denied"), "{error}");
        assert!(refusing.storage.get_state(id).await.is_err());
        assert_eq!(accepting.storage.get_state(id).await?, origin.storage.get_state(id).await?);
        assert_eq!(accepting.storage.dump_entity_events(id).await?, origin.storage.dump_entity_events(id).await?);
        assert_eq!(retained.name()?, "replicated despite refusal");
        Ok(())
    })
    .await?
}
