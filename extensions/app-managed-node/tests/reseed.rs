use std::{sync::Arc, time::Duration};

use ankurah::{
    ankql::ast::{Resolved, Selection},
    core::{
        connector::PeerConnectionError,
        error::NodeHaltReason,
        schema::CatalogResolver,
        storage::{LockName, MapRead, MapRows, MapWrite, StorageCommitOutcome, StorageEngine, StorageTransaction},
    },
    error::{MutationError, RetrievalError},
    policy::DEFAULT_CONTEXT,
    proto::{Attested, AuthorId, Clock, ComponentId, EntityState, Event, EventId, Membership, Operation, OperationSet, Presence},
    CallContext, EntityId, Node, NodeExtension, NodeState, PeerOrigin, PeerRefusal, PeerSender, PermissiveAgent, PresenceDataError,
};
use ankurah_app_managed_node::{AppManagedNode, ApplicationSeed, OnSeedMismatch, EXTENSION_ID};
use ankurah_connector_local_process::LocalProcessConnection;
use ankurah_storage_sled::SledStorageEngine;
use ankurah_websocket_client::{ConnectionError, WebsocketClient};
use ankurah_websocket_server::WebsocketServer;
use anyhow::Result;
use async_trait::async_trait;
use tokio::time::timeout;

type TestNode = Node<SledStorageEngine, PermissiveAgent>;
type TestApp = AppManagedNode<SledStorageEngine, PermissiveAgent>;
const TIMEOUT: Duration = Duration::from_secs(10);

fn storage() -> Arc<SledStorageEngine> { Arc::new(SledStorageEngine::new_test().unwrap()) }

fn authority(engine: Arc<SledStorageEngine>) -> TestNode {
    let app = AppManagedNode::authority();
    Node::builder(engine, PermissiveAgent::new()).durable().extension(app).unwrap().build()
}

fn follower<SE: StorageEngine + 'static>(engine: Arc<SE>, action: OnSeedMismatch) -> Node<SE, PermissiveAgent> {
    let app = AppManagedNode::follower(|_, sender| matches!(sender.origin(), PeerOrigin::LocalProcess), action);
    Node::builder(engine, PermissiveAgent::new()).extension(app).unwrap().build()
}

fn managed<SE: StorageEngine + 'static>(node: &Node<SE, PermissiveAgent>) -> &AppManagedNode<SE, PermissiveAgent> {
    node.with_ext(|app: &AppManagedNode<SE, PermissiveAgent>| app).unwrap()
}

#[tokio::test]
async fn borrowed_extension_creates_one_seed_and_does_not_keep_the_node_alive() -> Result<()> {
    let node = authority(storage());
    assert_eq!(managed(&node).seed().await?, None);
    assert!(node.presence().await?.extensions.is_empty());

    let create = || node.with_ext(|e: &TestApp| e.create_seed(None)).unwrap();
    let id = match tokio::join!(create(), create()) {
        (Ok(id), Err(MutationError::AlreadyExists)) | (Err(MutationError::AlreadyExists), Ok(id)) => id,
        result => panic!("only one seed should be created: {result:?}"),
    };
    let seed = managed(&node).seed().await?.expect("created seed");
    assert_eq!(seed.payload.entity_id, id);
    assert!(seed.attestations.is_empty());
    assert_eq!(seed, node.storage.dump_entity_events(id).await?[0]);
    assert_eq!(node.presence().await?.extensions[&EXTENSION_ID], bincode::serialize(&seed)?);

    timeout(TIMEOUT, node.wait_ready()).await??;
    let weak = node.weak();
    drop(node);
    timeout(TIMEOUT, async {
        while weak.upgrade().is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    Ok(())
}

#[tokio::test]
async fn extension_roles_are_independent_of_node_durability() -> Result<()> {
    let source_app = AppManagedNode::authority();
    let source = Node::builder(storage(), PermissiveAgent::new()).extension(source_app)?.build();
    let app = AppManagedNode::follower(|_, sender| matches!(sender.origin(), PeerOrigin::LocalProcess), OnSeedMismatch::Refuse);
    let node = Node::builder(storage(), PermissiveAgent::new()).durable().extension(app)?.build();
    let id = timeout(TIMEOUT, managed(&source).create_seed(None)).await??;
    let _connection = timeout(TIMEOUT, LocalProcessConnection::new(&node, &source)).await??;
    assert_eq!(managed(&node).seed().await?.map(|seed| seed.payload.entity_id), Some(id));
    assert!(node.presence().await?.extensions.is_empty());
    Ok(())
}

#[tokio::test]
async fn creating_a_seed_is_local_even_with_a_connected_durable_peer() -> Result<()> {
    let source = authority(storage());
    let node = follower(storage(), OnSeedMismatch::Refuse);
    let _connection = LocalProcessConnection::new(&node, &source).await?;
    timeout(TIMEOUT, node.wait_ready()).await??;
    let id = managed(&node).create_seed(None).await?;
    assert_eq!(managed(&node).seed().await?.map(|seed| seed.payload.entity_id), Some(id));
    assert_eq!(managed(&source).seed().await?, None);
    assert!(source.storage.get_state(id).await.is_err());
    Ok(())
}

#[tokio::test]
async fn adopts_the_original_genesis_before_registration_and_keeps_it_across_restarts() -> Result<()> {
    let db = storage();
    let cache = storage();
    let source = authority(db.clone());
    let id = managed(&source).create_seed(Some("Music".into())).await?;
    let original = managed(&source).seed().await?;
    assert_eq!(original.as_ref().map(|seed| seed.payload.entity_id), Some(id));
    let node = follower(cache.clone(), OnSeedMismatch::Reset);
    let connection = timeout(TIMEOUT, LocalProcessConnection::new(&node, &source)).await??;
    assert_eq!(managed(&node).seed().await?, original);
    assert_eq!(cache.dump_entity_events(id).await?, db.dump_entity_events(id).await?);
    assert!(node.session_registry().is_empty());
    timeout(TIMEOUT, node.wait_ready()).await??;
    drop((connection, node, source));

    let restarted = authority(db);
    let returning = follower(cache.clone(), OnSeedMismatch::Reset);
    assert_eq!(managed(&returning).seed().await?, original);
    assert_eq!(managed(&restarted).seed().await?, original);
    let _connection = LocalProcessConnection::new(&returning, &restarted).await?;
    timeout(TIMEOUT, returning.wait_ready()).await??;
    assert_eq!(cache.dump_entity_events(id).await?.len(), 1);
    let context = timeout(TIMEOUT, restarted.context_async(DEFAULT_CONTEXT)).await??;
    assert_eq!(context.get::<ApplicationSeed>(id).await?.application_name()?.as_deref(), Some("Music"));
    Ok(())
}

#[tokio::test]
async fn seed_attestations_survive_adoption_restart_and_republication() -> Result<()> {
    let source = authority(storage());
    let id = managed(&source).create_seed(None).await?;
    let mut seed = managed(&source).seed().await?.unwrap();
    seed.attestations.push(ankurah::proto::Attestation(vec![1, 2, 3]));
    let bytes = bincode::serialize(&seed)?;
    let publisher = TestPresenceData(Arc::new(std::sync::Mutex::new(bytes.clone())));
    let peer = Node::builder(storage(), PermissiveAgent::new()).durable().extension(publisher)?.build();
    let cache = storage();
    let node = follower(cache.clone(), OnSeedMismatch::Refuse);
    let connection = LocalProcessConnection::new(&node, &peer).await?;
    assert_eq!(managed(&node).seed().await?.as_ref(), Some(&seed));
    assert_eq!(cache.dump_entity_events(id).await?, [seed]);
    drop((connection, node));

    let restarted = authority(cache);
    // Make the current head differ from genesis before the extension first loads the seed.
    let edit = restarted.privileged_context().begin();
    edit.get::<ApplicationSeed>(&id).await?.application_name()?.set(&Some("Renamed".into()))?;
    edit.commit().await?;
    assert_eq!(restarted.storage.dump_entity_events(id).await?.len(), 2);
    assert_eq!(restarted.presence().await?.extensions[&EXTENSION_ID], bytes);
    Ok(())
}

#[tokio::test]
async fn concurrent_trusted_peers_share_the_same_seed() -> Result<()> {
    let a = authority(storage());
    let id = managed(&a).create_seed(None).await?;
    let bytes = a.presence().await?.extensions[&EXTENSION_ID].clone();
    let same_seed = TestPresenceData(Arc::new(std::sync::Mutex::new(bytes)));
    let b = Node::builder(storage(), PermissiveAgent::new()).durable().extension(same_seed)?.build();
    let node = follower(storage(), OnSeedMismatch::Refuse);

    let connect = async { tokio::try_join!(LocalProcessConnection::new(&node, &a), LocalProcessConnection::new(&node, &b)) };
    let _connections = timeout(TIMEOUT, connect).await??;
    assert_eq!(managed(&node).seed().await?.map(|seed| seed.payload.entity_id), Some(id));
    assert_eq!(node.storage.dump_entity_events(id).await?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn concurrent_trusted_peers_cannot_install_different_seeds() -> Result<()> {
    let a = authority(storage());
    let b = authority(storage());
    let id_a = managed(&a).create_seed(None).await?;
    let id_b = managed(&b).create_seed(None).await?;
    let node = follower(storage(), OnSeedMismatch::Refuse);

    let connect = async { tokio::join!(LocalProcessConnection::new(&node, &a), LocalProcessConnection::new(&node, &b)) };
    let (adopted, refused, err) = match timeout(TIMEOUT, connect).await? {
        (Ok(_), Err(err)) => (id_a, id_b, err),
        (Err(err), Ok(_)) => (id_b, id_a, err),
        _ => panic!("expected one accepted peer and one seed mismatch"),
    };
    assert!(matches!(err.downcast_ref::<PeerConnectionError>(), Some(PeerConnectionError::Refused(e)) if e.extension_id == EXTENSION_ID));
    assert_eq!(managed(&node).seed().await?.map(|seed| seed.payload.entity_id), Some(adopted));
    node.storage.get_state(adopted).await?;
    assert!(node.storage.get_state(refused).await.is_err());
    Ok(())
}

#[tokio::test]
async fn mismatch_refuses_or_resets_without_adopting_a_replacement_until_restart() -> Result<()> {
    let old = authority(storage());
    let original = managed(&old).create_seed(Some("Music".into())).await?;
    let new = authority(storage());
    let replacement = managed(&new).create_seed(Some("Music".into())).await?;
    assert_ne!(original, replacement);
    for action in [OnSeedMismatch::Refuse, OnSeedMismatch::Reset] {
        let cache = storage();
        let node = follower(cache.clone(), action);
        let connection = LocalProcessConnection::new(&node, &old).await?;
        timeout(TIMEOUT, node.wait_ready()).await??;
        drop(connection);
        let err = timeout(TIMEOUT, LocalProcessConnection::new(&node, &new)).await?.err().expect("different seed");
        assert!(
            matches!(err.downcast_ref::<PeerConnectionError>(), Some(PeerConnectionError::Refused(error)) if error.extension_id == EXTENSION_ID),
            "{err}"
        );
        assert!(cache.get_state(replacement).await.is_err());
        match action {
            OnSeedMismatch::Refuse => {
                assert_eq!(node.state().value(), NodeState::Running);
                assert_eq!(managed(&node).seed().await?.map(|seed| seed.payload.entity_id), Some(original));
                cache.get_state(original).await?;
            }
            OnSeedMismatch::Reset => {
                assert_eq!(node.state().value(), NodeState::Halted(NodeHaltReason::Reset));
                assert!(cache.get_state(original).await.is_err());
                assert!(matches!(managed(&node).seed().await, Err(RetrievalError::NodeHalted(NodeHaltReason::Reset))));
                drop(node);
                let fresh = follower(cache, OnSeedMismatch::Reset);
                let _conn = LocalProcessConnection::new(&fresh, &new).await?;
                assert_eq!(managed(&fresh).seed().await?.map(|seed| seed.payload.entity_id), Some(replacement));
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn an_authority_with_two_seed_records_refuses_peers_instead_of_resetting_them() -> Result<()> {
    let db = storage();
    let source = authority(db.clone());
    let original = managed(&source).create_seed(None).await?;
    let node = follower(storage(), OnSeedMismatch::Reset);
    let connection = LocalProcessConnection::new(&node, &source).await?;
    timeout(TIMEOUT, node.wait_ready()).await??;
    drop(connection);

    let txn = source.privileged_context().begin();
    txn.create(&ApplicationSeed { application_name: None }).await?;
    txn.commit().await?;
    drop(source);

    let restarted = authority(db);
    assert!(matches!(managed(&restarted).seed().await, Err(RetrievalError::InvalidState(_))));
    let err = timeout(TIMEOUT, LocalProcessConnection::new(&node, &restarted)).await?.err().expect("ambiguous seed");
    assert!(
        matches!(err.downcast_ref::<PeerConnectionError>(), Some(PeerConnectionError::PresenceData(e)) if e.extension_id == EXTENSION_ID),
        "{err}"
    );
    assert_eq!(node.state().value(), NodeState::Running);
    assert_eq!(managed(&node).seed().await?.map(|seed| seed.payload.entity_id), Some(original));
    Ok(())
}

struct TestPresenceData(Arc<std::sync::Mutex<Vec<u8>>>);
#[async_trait]
impl NodeExtension<SledStorageEngine, PermissiveAgent> for TestPresenceData {
    fn id(&self) -> EntityId { EXTENSION_ID }
    fn name(&self) -> &'static str { "TestPresenceData" }
    async fn provide_presence_data<'a>(
        &'a self,
        _: CallContext<'a, PresenceDataError>,
        _: (),
    ) -> Result<Option<Vec<u8>>, PresenceDataError> {
        Ok(Some(self.0.lock().unwrap().clone()))
    }
}

#[tokio::test]
async fn untrusted_missing_or_invalid_data_cannot_seed_or_reset_the_node() -> Result<()> {
    let source = authority(storage());
    let node = follower(storage(), OnSeedMismatch::Reset);
    drop(LocalProcessConnection::new(&node, &source).await?);
    assert_eq!(managed(&node).seed().await?, None);
    let id = managed(&source).create_seed(None).await?;

    let cautious = AppManagedNode::follower(|_, _| false, OnSeedMismatch::Reset);
    let other = Node::builder(storage(), PermissiveAgent::new()).extension(cautious)?.build();
    drop(LocalProcessConnection::new(&other, &source).await?);
    assert_eq!(managed(&other).seed().await?, None);
    let own = managed(&other).create_seed(None).await?;
    drop(LocalProcessConnection::new(&other, &source).await?);
    assert_eq!(managed(&other).seed().await?.map(|seed| seed.payload.entity_id), Some(own));

    let seed = managed(&source).seed().await?.unwrap().payload;
    let parented = Event { parent: Clock::singleton(&seed), ..seed.clone() };
    let wrong_id = Event { entity_id: EntityId::random(), ..seed.clone() };
    let update = Event::update(id, Clock::singleton(&seed), AuthorId::Unknown, seed.operations().clone());
    let extra = Operation::Membership(Membership::Add(ComponentId::EntityId(EntityId::random())));
    let unrelated = Event::genesis(AuthorId::Unknown, OperationSet(vec![extra.clone()]));
    let mut mixed = seed.operations().clone();
    mixed.push(extra);
    let mixed = Event::genesis(AuthorId::Unknown, mixed);
    let mut malformed = seed.operations().clone();
    malformed.push(Operation::Backend { backend: "lww".into(), operations: vec![ankurah::proto::BackendOperation { diff: vec![0xff] }] });
    let malformed = Event::genesis(AuthorId::Unknown, malformed);
    let bytes = Arc::new(std::sync::Mutex::new(vec![]));
    let invalid = Node::builder(storage(), PermissiveAgent::new()).durable().extension(TestPresenceData(bytes.clone()))?.build();
    let mut payloads = vec![id.to_bytes().to_vec(), bincode::serialize(&seed)?];
    for event in [wrong_id, parented, update, unrelated, mixed, malformed] {
        payloads.push(bincode::serialize(&Attested::from(event))?);
    }
    for payload in &payloads {
        *bytes.lock().unwrap() = payload.clone();
        drop(LocalProcessConnection::new(&node, &invalid).await?);
        assert_eq!(managed(&node).seed().await?, None);
    }
    let original = managed(&node).create_seed(None).await?;
    for payload in payloads {
        *bytes.lock().unwrap() = payload;
        drop(LocalProcessConnection::new(&node, &invalid).await?);
        assert_eq!(managed(&node).seed().await?.map(|seed| seed.payload.entity_id), Some(original));
        node.storage.get_state(original).await?;
    }
    Ok(())
}

const REFUSE_ID: EntityId = EntityId::from_bytes([1; 32]);

struct Refuse;
#[async_trait]
impl NodeExtension<SledStorageEngine, PermissiveAgent> for Refuse {
    fn id(&self) -> EntityId { REFUSE_ID }
    fn name(&self) -> &'static str { "Refuse" }

    async fn before_peer_registration<'a>(
        &'a self,
        _: CallContext<'a, PeerRefusal>,
        _: (&Presence, &dyn PeerSender),
    ) -> Result<Option<()>, PeerRefusal> {
        Err(PeerRefusal("declined".into()))
    }
}

#[tokio::test]
async fn refusal_by_another_extension_leaves_the_node_unseeded() -> Result<()> {
    let source = authority(storage());
    managed(&source).create_seed(None).await?;
    let app = AppManagedNode::follower(|_, _| true, OnSeedMismatch::Reset);
    let node = Node::builder(storage(), PermissiveAgent::new()).extension(app)?.extension(Refuse)?.build();
    let err = LocalProcessConnection::new(&node, &source).await.err().expect("later extension refuses");
    assert!(
        matches!(err.downcast_ref::<PeerConnectionError>(), Some(PeerConnectionError::Refused(error)) if error.extension_id == REFUSE_ID)
    );
    assert_eq!(managed(&node).seed().await?, None);
    Ok(())
}

#[derive(Clone, Copy, PartialEq)]
enum PausePoint {
    BeforeCommit,
    AfterCommit,
}

/// Sled, except that the first commit of `seed` to reach the pause point never returns.
struct PausingStorage {
    inner: SledStorageEngine,
    seed: EntityId,
    pause: std::sync::Mutex<Option<PausePoint>>,
    paused: tokio::sync::Notify,
}

impl PausingStorage {
    fn new(seed: EntityId, point: PausePoint) -> Arc<Self> {
        let inner = SledStorageEngine::new_test().unwrap();
        Arc::new(Self { inner, seed, pause: std::sync::Mutex::new(Some(point)), paused: tokio::sync::Notify::new() })
    }

    async fn pause_at(&self, point: PausePoint) {
        let reached = self.pause.lock().unwrap().take_if(|pause| *pause == point).is_some();
        if reached {
            self.paused.notify_one();
            std::future::pending::<()>().await;
        }
    }
}

#[async_trait]
impl StorageEngine for PausingStorage {
    type Value = <SledStorageEngine as StorageEngine>::Value;
    type Transaction<'a> = PausingTransaction<'a>;
    type Snapshot = <SledStorageEngine as StorageEngine>::Snapshot;

    fn transaction(&self) -> PausingTransaction<'_> {
        PausingTransaction { engine: self, inner: self.inner.transaction(), has_seed: false }
    }
    async fn map_snapshot(&self, locks: &[LockName]) -> Result<Self::Snapshot, RetrievalError> { self.inner.map_snapshot(locks).await }
    async fn get_state(&self, id: EntityId) -> Result<Attested<EntityState>, RetrievalError> { self.inner.get_state(id).await }
    async fn fetch_states(&self, selection: &Selection<Resolved>) -> Result<Vec<Attested<EntityState>>, RetrievalError> {
        self.inner.fetch_states(selection).await
    }
    async fn get_events(&self, ids: Vec<EventId>) -> Result<Vec<Attested<Event>>, RetrievalError> { self.inner.get_events(ids).await }
    async fn dump_entity_events(&self, id: EntityId) -> Result<Vec<Attested<Event>>, RetrievalError> {
        self.inner.dump_entity_events(id).await
    }
    async fn delete_all(&self) -> Result<bool, MutationError> { self.inner.delete_all().await }
    async fn list_materializations(&self) -> Result<Vec<ComponentId>, RetrievalError> { self.inner.list_materializations().await }
    fn set_catalog_resolver(&self, resolver: std::sync::Weak<dyn CatalogResolver>) { self.inner.set_catalog_resolver(resolver); }
}

struct PausingTransaction<'a> {
    engine: &'a PausingStorage,
    inner: <SledStorageEngine as StorageEngine>::Transaction<'a>,
    has_seed: bool,
}

#[async_trait]
impl StorageTransaction for PausingTransaction<'_> {
    async fn add_events(&mut self, events: &[Attested<Event>]) -> Result<(), MutationError> {
        self.has_seed |= events.iter().any(|event| event.payload.entity_id == self.engine.seed);
        self.inner.add_events(events).await
    }

    async fn commit(self) -> Result<StorageCommitOutcome, MutationError> {
        if !self.has_seed {
            return self.inner.commit().await;
        }
        self.engine.pause_at(PausePoint::BeforeCommit).await;
        let outcome = self.inner.commit().await?;
        if matches!(outcome, StorageCommitOutcome::Committed(_)) {
            self.engine.pause_at(PausePoint::AfterCommit).await;
        }
        Ok(outcome)
    }

    async fn set_state(&mut self, expected_head: &Clock, state: &Attested<EntityState>) -> Result<(), MutationError> {
        self.inner.set_state(expected_head, state).await
    }
    async fn map_lock_and_read(&mut self, locks: &[LockName], reads: Vec<MapRead>) -> Result<Vec<MapRows>, MutationError> {
        self.inner.map_lock_and_read(locks, reads).await
    }
    async fn map_write(&mut self, writes: Vec<MapWrite>) -> Result<(), MutationError> { self.inner.map_write(writes).await }
    fn poison(&mut self) { self.inner.poison(); }
}

struct RefuseAfterCommit(Arc<PausingStorage>);

#[async_trait]
impl NodeExtension<PausingStorage, PermissiveAgent> for RefuseAfterCommit {
    fn id(&self) -> EntityId { REFUSE_ID }
    fn name(&self) -> &'static str { "RefuseAfterCommit" }

    async fn before_peer_registration<'a>(
        &'a self,
        mut ctx: CallContext<'a, PeerRefusal>,
        _: (&Presence, &dyn PeerSender),
    ) -> Result<Option<()>, PeerRefusal> {
        ctx.on_complete(async move {
            self.0.paused.notified().await;
            Err(PeerRefusal("declined".into()))
        });
        Ok(None)
    }
}

#[tokio::test]
async fn refusal_after_commit_keeps_the_seed_and_rejects_the_peer() -> Result<()> {
    let source = authority(storage());
    let id = managed(&source).create_seed(None).await?;
    let cache = PausingStorage::new(id, PausePoint::AfterCommit);
    let app = AppManagedNode::follower(|_, _| true, OnSeedMismatch::Reset);
    let refuse = RefuseAfterCommit(cache.clone());
    let node = Node::builder(cache.clone(), PermissiveAgent::new()).extension(app)?.extension(refuse)?.build();

    let err = timeout(TIMEOUT, LocalProcessConnection::new(&node, &source)).await?.err().expect("later action refuses");
    assert!(
        matches!(err.downcast_ref::<PeerConnectionError>(), Some(PeerConnectionError::Refused(error)) if error.extension_id == REFUSE_ID)
    );
    assert!(node.get_durable_peers().is_empty());

    assert_eq!(managed(&node).seed().await?.map(|seed| seed.payload.entity_id), Some(id));
    assert_eq!(cache.dump_entity_events(id).await?.len(), 1);
    Ok(())
}

async fn serve(publisher: TestNode) -> Result<(String, tokio::task::JoinHandle<()>)> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("ws://{}", listener.local_addr()?);
    let router = axum::Router::new().route("/ws", axum::routing::get(WebsocketServer::new(publisher).route_handler()));
    let task = tokio::spawn(async move {
        axum::serve(listener, router.into_make_service_with_connect_info::<std::net::SocketAddr>()).await.unwrap();
    });
    Ok((url, task))
}

#[tokio::test]
async fn failed_local_presence_prevents_seed_adoption() -> Result<()> {
    struct Unavailable;

    #[async_trait]
    impl NodeExtension<SledStorageEngine, PermissiveAgent> for Unavailable {
        fn id(&self) -> EntityId { REFUSE_ID }
        fn name(&self) -> &'static str { "Unavailable" }
        async fn provide_presence_data<'a>(
            &'a self,
            _: CallContext<'a, PresenceDataError>,
            _: (),
        ) -> Result<Option<Vec<u8>>, PresenceDataError> {
            Err(PresenceDataError("unavailable".into()))
        }
    }

    let source = authority(storage());
    managed(&source).create_seed(None).await?;
    let app = AppManagedNode::follower(|_, _| true, OnSeedMismatch::Reset);
    let node = Node::builder(storage(), PermissiveAgent::new()).extension(app)?.extension(Unavailable)?.build();
    assert!(LocalProcessConnection::new(&node, &source).await.is_err());
    assert_eq!(managed(&node).seed().await?, None);

    let (url, task) = serve(source).await?;
    let socket = WebsocketClient::new(node.clone(), &url).await?;
    let error = timeout(TIMEOUT, socket.wait_connected()).await?.unwrap_err();
    assert!(matches!(error, ConnectionError::Peer(PeerConnectionError::PresenceData(_))));
    assert_eq!(managed(&node).seed().await?, None);
    socket.shutdown().await?;
    task.abort();
    Ok(())
}

#[tokio::test]
async fn websocket_detects_changed_seed_on_same_peer() -> Result<()> {
    let source = authority(storage());
    let original = managed(&source).create_seed(None).await?;
    let replacement = authority(storage());
    let replacement_id = managed(&replacement).create_seed(None).await?;
    let bytes = Arc::new(std::sync::Mutex::new(source.presence().await?.extensions[&EXTENSION_ID].clone()));
    let publisher = Node::builder(storage(), PermissiveAgent::new()).durable().extension(TestPresenceData(bytes.clone()))?.build();
    let (url, task) = serve(publisher).await?;
    let cache = storage();
    let open = || {
        let endpoint = format!("{url}/ws");
        let app = AppManagedNode::follower(
            move |_, sender| matches!(sender.origin(), PeerOrigin::Dialed(uri) if uri == endpoint),
            OnSeedMismatch::Reset,
        );
        Node::builder(cache.clone(), PermissiveAgent::new()).extension(app).unwrap().build()
    };
    let node = open();
    let socket = WebsocketClient::new(node.clone(), &url).await?;
    timeout(TIMEOUT, socket.wait_connected()).await??;
    assert_eq!(managed(&node).seed().await?.map(|seed| seed.payload.entity_id), Some(original));
    socket.shutdown().await?;

    *bytes.lock().unwrap() = replacement.presence().await?.extensions[&EXTENSION_ID].clone();
    let socket = WebsocketClient::new(node.clone(), &url).await?;
    assert_eq!(
        timeout(TIMEOUT, socket.wait_connected()).await?,
        Err(ConnectionError::Peer(PeerConnectionError::NodeHalted(NodeHaltReason::Reset)))
    );
    timeout(TIMEOUT, node.reset()).await??;
    assert!(cache.get_state(original).await.is_err());
    socket.shutdown().await?;
    drop(node);

    let fresh = open();
    let socket = WebsocketClient::new(fresh.clone(), &url).await?;
    timeout(TIMEOUT, socket.wait_connected()).await??;
    assert_eq!(managed(&fresh).seed().await?.map(|seed| seed.payload.entity_id), Some(replacement_id));
    socket.shutdown().await?;
    task.abort();
    Ok(())
}

struct Pause(Arc<tokio::sync::Notify>);

#[async_trait]
impl NodeExtension<SledStorageEngine, PermissiveAgent> for Pause {
    fn id(&self) -> EntityId { EntityId::from_bytes([2; 32]) }
    fn name(&self) -> &'static str { "Pause" }

    async fn before_peer_registration<'a>(
        &'a self,
        _: CallContext<'a, PeerRefusal>,
        _: (&Presence, &dyn PeerSender),
    ) -> Result<Option<()>, PeerRefusal> {
        self.0.notify_one();
        std::future::pending().await
    }
}

#[tokio::test]
async fn cancelling_registration_before_approval_does_not_adopt_the_seed() -> Result<()> {
    let entered = Arc::new(tokio::sync::Notify::new());
    let source = authority(storage());
    managed(&source).create_seed(None).await?;
    let app = AppManagedNode::follower(|_, _| true, OnSeedMismatch::Reset);
    let node = Node::builder(storage(), PermissiveAgent::new()).durable().extension(app)?.extension(Pause(entered.clone()))?.build();
    let mut pending = Box::pin(LocalProcessConnection::new(&source, &node));
    tokio::select! {
        result = &mut pending => panic!("unexpected result: {:?}", result.err()),
        result = timeout(TIMEOUT, entered.notified()) => result?,
    }
    assert_eq!(source.get_durable_peers(), [node.id]);
    drop(pending);
    assert!(source.get_durable_peers().is_empty());
    assert_eq!(managed(&node).seed().await?, None);
    Ok(())
}

#[tokio::test]
async fn reconnecting_after_a_cancelled_seed_import_keeps_one_genesis() -> Result<()> {
    let source = authority(storage());
    let id = managed(&source).create_seed(None).await?;
    let original = managed(&source).seed().await?;

    let cancel_and_reconnect = async {
        for (point, kept) in [(PausePoint::BeforeCommit, None), (PausePoint::AfterCommit, original.clone())] {
            let cache = PausingStorage::new(id, point);
            let node = follower(cache.clone(), OnSeedMismatch::Reset);

            let mut pending = Box::pin(LocalProcessConnection::new(&node, &source));
            tokio::select! {
                result = &mut pending => panic!("registration finished before the pause: {:?}", result.err()),
                _ = cache.paused.notified() => {}
            }
            drop(pending);
            assert_eq!(managed(&node).seed().await?, kept);

            let _connection = LocalProcessConnection::new(&node, &source).await?;
            assert_eq!(managed(&node).seed().await?, original);
            assert_eq!(cache.dump_entity_events(id).await?.len(), 1);
        }
        Ok(())
    };
    timeout(TIMEOUT, cancel_and_reconnect).await?
}
