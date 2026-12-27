//! Generations through real commits, storage reloads, and peer snapshots.

mod common;

use ankurah::{policy::DEFAULT_CONTEXT as c, proto, HistoryConfig, View};
use anyhow::Result;
use common::{
    durable_sled_setup, ephemeral_sled_setup, GatedConnection, MessageGate, Node, PermissiveAgent, Record, SledStorageEngine, StorageEngine,
};
use futures_util::TryStreamExt;
use std::num::NonZeroU32;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};

type TestNode = Node<SledStorageEngine, PermissiveAgent>;

/// Connect `client` to `server` through a tap on the wire that records every
/// event the client asks the server for and holds nothing.
async fn connect_recording_event_requests(
    client: &TestNode,
    server: &TestNode,
) -> (GatedConnection, MessageGate, Arc<Mutex<Vec<proto::EventId>>>) {
    let requested: Arc<Mutex<Vec<proto::EventId>>> = Arc::default();
    let recorder = requested.clone();
    let (connection, gate) = GatedConnection::new(client, server, move |message: &proto::NodeMessage| {
        if let proto::NodeMessage::Request { request, .. } = message {
            if let proto::NodeRequestBody::GetEvents { event_ids } = &request.body {
                recorder.lock().unwrap().extend(event_ids.iter().cloned());
            }
        }
        false
    })
    .await;
    (connection, gate, requested)
}

/// A chain counts 1, 2, 3; unequal concurrent tips survive resident eviction
/// and reload without event reads, and the next commit counts from their maximum.
#[tokio::test]
async fn commits_stamp_from_the_head_including_after_multitip_rehydration() -> Result<()> {
    let storage = CountEventReads::new()?;
    let node = Node::new_durable(storage.clone(), PermissiveAgent::new());
    node.wait_ready().await?;
    let ctx = node.context_async(c).await?;

    let trx = ctx.begin();
    let id = trx.create(&Record { title: "t0".to_owned(), artist: "a0".to_owned() }).await?.id();
    let mut chain = trx.commit_and_return_events().await?;
    let record = ctx.get::<Record>(id).await?;
    let stale = ctx.begin();
    record.edit(&stale)?.artist()?.set(&"stale".to_owned())?;
    for title in ["t1", "t2"] {
        let trx = ctx.begin();
        record.edit(&trx)?.title()?.set(&title.to_owned())?;
        chain.extend(trx.commit_and_return_events().await?);
    }
    assert_eq!(chain.iter().map(proto::Event::generation).collect::<Vec<_>>(), [1, 2, 3]);

    // Forked from the genesis before the chain, so it extends generation 1 however late it commits.
    let stale = stale.commit_and_return_events().await?.remove(0);
    assert_eq!(stale.generation(), 2);
    let stored = node.storage.get_state(id).await?.payload.state;
    assert_eq!(stored.head, proto::Clock::new(vec![(3, chain[2].id()), (2, stale.id())])?, "each tip retains its own generation");
    drop(record);
    assert!(node.get_resident_entity(id).is_none(), "the entity must actually be evicted");
    let reads_before = storage.reads.load(Ordering::SeqCst);
    let record = ctx.get::<Record>(id).await?;
    assert_eq!(record.entity().head(), stored.head, "reload retains each tip's generation");
    assert_eq!(storage.reads.load(Ordering::SeqCst), reads_before, "rehydration needs no event reads");

    let merge = ctx.begin();
    record.edit(&merge)?.title()?.set(&"merged".to_owned())?;
    let merged = merge.commit_and_return_events().await?;
    assert_eq!(merged[0].parent.len(), 2, "the merge extends both tips");
    assert_eq!(merged[0].generation(), 4, "one more than the greater tip, generation 3");
    let stored = node.storage.get_state(id).await?.payload.state;
    assert_eq!(stored.head, proto::Clock::singleton(&merged[0]));
    Ok(())
}

/// Sled preserves the update, including the parent annotations that determine its generation.
#[tokio::test]
async fn a_stamped_update_reads_back_from_sled_unchanged() -> Result<()> {
    let node = durable_sled_setup().await?;
    let ctx = node.context_async(c).await?;

    let trx = ctx.begin();
    let record = trx.create(&Record { title: "t0".to_owned(), artist: "a0".to_owned() }).await?;
    let id = record.id();
    // Editing after the id is demanded makes an update on the frozen genesis, in the same commit.
    record.title()?.set(&"t1".to_owned())?;
    let update = trx.commit_and_return_events().await?.into_iter().find(|event| !event.is_entity_create()).expect("an update");
    assert_eq!(update.entity_id, id);
    assert_eq!(update.generation(), 2);
    let stored = node.storage.get_attested_events(vec![update.id()]).await?;
    assert_eq!(stored.into_iter().map(|event| event.payload).collect::<Vec<_>>(), vec![update]);
    Ok(())
}

#[tokio::test]
async fn view_history_fetches_missing_ancestors_and_reuses_them_offline() -> Result<()> {
    let server = durable_sled_setup().await?;
    let client = ephemeral_sled_setup().await?;
    let (connection, _gate, requested) = connect_recording_event_requests(&client, &server).await;
    let writer = server.context_async(c).await?;
    let reader = client.context_async(c).await?;

    let trx = writer.begin();
    let id = trx.create(&Record { title: "original".into(), artist: "artist".into() }).await?.id();
    let genesis = trx.commit_and_return_events().await?.remove(0);
    let record = writer.get::<Record>(id).await?;
    let trx = writer.begin();
    record.edit(&trx)?.title()?.set(&"updated".to_owned())?;
    let update = trx.commit_and_return_events().await?.remove(0);

    let snapshot = reader.get::<Record>(id).await?;
    assert!(client.storage.dump_entity_events(id).await?.is_empty());
    requested.lock().unwrap().clear();
    let history = snapshot.history();
    let layer = history.current().await?.unwrap();
    assert_eq!(layer.events(), [proto::Attested::from(update.clone())]);
    assert_eq!(*requested.lock().unwrap(), [update.id()], "listing an edit does not load its ancestors");
    assert_eq!(layer.get::<Record>().await?.title()?, "updated");
    assert_eq!(history.genesis().await?.payload, genesis);
    assert_eq!(*requested.lock().unwrap(), [update.id(), genesis.id()]);

    drop(connection);
    assert_eq!(snapshot.entity().history(&reader).genesis().await?.payload, genesis);
    Ok(())
}

/// Editing a snapshot uses its parent annotations without fetching the head event.
#[tokio::test]
async fn an_ephemeral_node_stamps_an_edit_of_a_snapshot_without_fetching_its_head_event() -> Result<()> {
    let server = durable_sled_setup().await?;
    let client = ephemeral_sled_setup().await?;
    let (_connection, _gate, requested) = connect_recording_event_requests(&client, &server).await;
    client.wait_ready().await?;
    let server_ctx = server.context_async(c).await?;
    let client_ctx = client.context_async(c).await?;
    client.set_history_config(HistoryConfig { snapshot_interval: NonZeroU32::new(2), skip_intervals: vec![] });

    let trx = server_ctx.begin();
    let id = trx.create(&Record { title: "t0".to_owned(), artist: "a0".to_owned() }).await?.id();
    trx.commit().await?;
    let genesis = proto::EventId::from(id.to_bytes());
    let record = client_ctx.get::<Record>(id).await?;
    assert!(client.storage.get_events(vec![genesis.clone()]).await?.is_empty(), "a snapshot brings no events");
    let snapshot = client.storage.get_state(id).await?.payload.state;
    assert_eq!(snapshot.head, proto::Clock::genesis(genesis.clone()));

    let trx = client_ctx.begin();
    record.edit(&trx)?.title()?.set(&"edited".to_owned())?;
    let update = trx.commit_and_return_events().await?.remove(0);
    assert_eq!(update.generation(), 2);
    assert!(client.storage.get_snapshot(&update.id()).await?.is_none(), "the peer still controls ancestor reads");
    assert_eq!(record.entity().head(), proto::Clock::singleton(&update));
    assert!(!requested.lock().unwrap().contains(&genesis), "nothing asked the server for the head event");
    Ok(())
}

/// Receiving an honest direct extension of a snapshot needs no parent payloads.
#[tokio::test]
async fn an_ephemeral_node_admits_an_honest_update_over_parents_it_does_not_hold_without_fetching() -> Result<()> {
    let server = durable_sled_setup().await?;
    let client = ephemeral_sled_setup().await?;
    let (_connection, _gate, requested) = connect_recording_event_requests(&client, &server).await;
    client.wait_ready().await?;
    let server_ctx = server.context_async(c).await?;
    let client_ctx = client.context_async(c).await?;
    // A standing query with the server lets the client accept pushed updates from it.
    let _relay = client_ctx.query_wait::<Record>("title = 'no-such-title'").await?;

    let trx = server_ctx.begin();
    let id = trx.create(&Record { title: "t0".to_owned(), artist: "a0".to_owned() }).await?.id();
    trx.commit().await?;
    let genesis = proto::EventId::from(id.to_bytes());
    let record = client_ctx.get::<Record>(id).await?;
    let trx = server_ctx.begin();
    server_ctx.get::<Record>(id).await?.edit(&trx)?.title()?.set(&"t1".to_owned())?;
    let update = trx.commit_and_return_events().await?.remove(0);
    assert_eq!(update.parent, proto::Clock::genesis(genesis.clone()));

    let item = proto::SubscriptionUpdateItem {
        entity_id: id,
        content: proto::UpdateContent::EventOnly(vec![proto::Attested::opt(update, None).into()]),
        predicate_relevance: vec![],
    };
    let body = proto::NodeUpdateBody::SubscriptionUpdate { items: vec![item] };
    client
        .handle_message(proto::NodeMessage::Update(proto::NodeUpdate { id: proto::UpdateId::new(), from: server.id, to: client.id, body }))
        .await?;

    assert_eq!(record.title()?, "t1", "the honest update is admitted");
    assert!(!requested.lock().unwrap().contains(&genesis), "nothing asked the server for the parent");
    assert!(client.storage.get_events(vec![genesis]).await?.is_empty(), "nor was the parent cached");
    Ok(())
}

/// Count reads at the actual storage boundary while leaving Sled's behavior intact.
struct CountEventReads {
    inner: SledStorageEngine,
    reads: AtomicUsize,
    metadata_reads: AtomicUsize,
    snapshot_reads: AtomicUsize,
    block_snapshot: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
}

impl CountEventReads {
    fn new() -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            inner: SledStorageEngine::new_test()?,
            reads: AtomicUsize::new(0),
            metadata_reads: AtomicUsize::new(0),
            snapshot_reads: AtomicUsize::new(0),
            block_snapshot: Mutex::new(None),
        }))
    }
}

#[async_trait::async_trait]
impl StorageEngine for CountEventReads {
    type Value = <SledStorageEngine as StorageEngine>::Value;
    type Transaction<'a> = <SledStorageEngine as StorageEngine>::Transaction<'a>;
    type Snapshot = <SledStorageEngine as StorageEngine>::Snapshot;

    fn transaction(&self) -> Self::Transaction<'_> { self.inner.transaction() }

    async fn map_snapshot(&self, locks: &[ankurah::core::storage::LockName]) -> Result<Self::Snapshot, ankurah::error::RetrievalError> {
        self.metadata_reads.fetch_add(1, Ordering::SeqCst);
        self.inner.map_snapshot(locks).await
    }

    async fn get_snapshot(&self, id: &proto::EventId) -> Result<Option<proto::EntityState>, ankurah::error::RetrievalError> {
        self.snapshot_reads.fetch_add(1, Ordering::SeqCst);
        let blocked = self.block_snapshot.lock().unwrap().take();
        if let Some(entered) = blocked {
            entered.send(()).unwrap();
            return std::future::pending().await;
        }
        self.inner.get_snapshot(id).await
    }

    async fn get_state(&self, id: proto::EntityId) -> Result<proto::Attested<proto::EntityState>, ankurah::error::RetrievalError> {
        self.inner.get_state(id).await
    }

    async fn fetch_states(
        &self,
        selection: &ankql::ast::Selection<ankql::ast::Resolved>,
    ) -> Result<Vec<proto::Attested<proto::EntityState>>, ankurah::error::RetrievalError> {
        self.inner.fetch_states(selection).await
    }

    async fn get_attested_events(
        &self,
        ids: Vec<proto::EventId>,
    ) -> Result<Vec<proto::Attested<proto::Event>>, ankurah::error::RetrievalError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.inner.get_attested_events(ids).await
    }

    async fn dump_entity_events(&self, id: proto::EntityId) -> Result<Vec<proto::Attested<proto::Event>>, ankurah::error::RetrievalError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.inner.dump_entity_events(id).await
    }

    async fn delete_all(&self) -> Result<bool, ankurah::error::MutationError> { self.inner.delete_all().await }

    async fn list_materializations(&self) -> Result<Vec<proto::ComponentId>, ankurah::error::RetrievalError> {
        self.inner.list_materializations().await
    }

    fn set_catalog_resolver(&self, resolver: std::sync::Weak<dyn ankurah::core::schema::CatalogResolver>) {
        self.inner.set_catalog_resolver(resolver);
    }
}

#[tokio::test]
async fn reset_cancels_an_in_flight_snapshot_read() -> Result<()> {
    use ankurah::error::RetrievalError;
    use tokio::time::{timeout, Duration};

    let storage = CountEventReads::new()?;
    let node = Node::new_durable(storage.clone(), PermissiveAgent::new());
    node.set_history_config(HistoryConfig { snapshot_interval: NonZeroU32::new(1), skip_intervals: vec![] });
    let ctx = node.context_async(c).await?;
    let tx = ctx.begin();
    let id = tx.create(&Record { title: "1".into(), artist: "artist".into() }).await?.id();
    tx.commit().await?;
    let layer = ctx.get::<Record>(id).await?.history().current().await?.unwrap();
    let (entered, started) = tokio::sync::oneshot::channel();
    *storage.block_snapshot.lock().unwrap() = Some(entered);
    let read = tokio::spawn(async move { layer.get::<Record>().await });
    timeout(Duration::from_secs(5), started).await??;
    timeout(Duration::from_secs(5), node.reset()).await??;
    assert!(matches!(read.await?, Err(RetrievalError::NodeHalted(_))));
    Ok(())
}

#[tokio::test]
async fn history_uses_persisted_snapshots_and_links_after_restart() -> Result<()> {
    let storage = CountEventReads::new()?;
    let config =
        HistoryConfig { snapshot_interval: NonZeroU32::new(4), skip_intervals: [4, 2, 4].map(|n| NonZeroU32::new(n).unwrap()).into() };
    let (id, mut events) = {
        let node = Node::new_durable(storage.clone(), PermissiveAgent::new());
        node.wait_ready().await?;
        node.set_history_config(config.clone());
        let ctx = node.context_async(c).await?;
        let trx = ctx.begin();
        let id = trx.create(&Record { title: "1".into(), artist: "artist".into() }).await?.id();
        let mut events = trx.commit_and_return_events().await?;
        let record = ctx.get::<Record>(id).await?;
        for i in 2..=6 {
            let trx = ctx.begin();
            record.edit(&trx)?.title()?.set(&i.to_string())?;
            events.extend(trx.commit_and_return_events().await?);
        }
        (id, events)
    };
    let node = Node::new_durable(storage.clone(), PermissiveAgent::new());
    node.wait_ready().await?;
    node.set_history_config(config);
    let ctx = node.context_async(c).await?;
    let record = ctx.get::<Record>(id).await?;
    for i in 7..=9 {
        let trx = ctx.begin();
        record.edit(&trx)?.title()?.set(&i.to_string())?;
        events.extend(trx.commit_and_return_events().await?);
    }
    let checkpoint = storage.get_events(vec![events[7].id()]).await?.remove(0);
    assert!(checkpoint.metadata.has_snapshot);
    let links = &checkpoint.metadata.skip_links;
    assert_eq!(links.len(), 2);
    for (link, generation) in links.iter().zip([6, 4]) {
        assert_eq!(link.generation, generation);
        assert_eq!(link.event_id, events[generation as usize - 1].id());
    }
    let history = record.history();
    let reads = storage.reads.load(Ordering::SeqCst);
    let metadata = storage.metadata_reads.load(Ordering::SeqCst);
    let current = history.current().await?.unwrap();
    assert_eq!(storage.snapshot_reads.load(Ordering::SeqCst), 0);
    assert_eq!(current.get::<Record>().await?.title()?, "9");
    assert_eq!(storage.reads.load(Ordering::SeqCst) - reads, 2, "replay reads only 9 and 8");
    assert_eq!(storage.metadata_reads.load(Ordering::SeqCst) - metadata, 2);
    assert_eq!(storage.snapshot_reads.load(Ordering::SeqCst), 1);

    let reads = storage.reads.load(Ordering::SeqCst);
    assert_eq!(history.genesis().await?.payload, events[0]);
    assert_eq!(storage.reads.load(Ordering::SeqCst) - reads, 5, "9 → 8 → 4 → 2 → 1");
    assert_eq!(history.layers().try_collect::<Vec<_>>().await?.len(), 9);
    assert_eq!(storage.snapshot_reads.load(Ordering::SeqCst), 1, "browsing needs no snapshot bodies");

    let stale = current.previous().await?.unwrap();
    storage.set_snapshot(&events[7], None).await?;
    assert_eq!(stale.get::<Record>().await?.title()?, "8", "a stale marker falls back to replay");
    assert_eq!(storage.snapshot_reads.load(Ordering::SeqCst), 3, "miss at 8, hit at 4");
    let record = storage.get_events(vec![events[7].id()]).await?.remove(0);
    assert!(!record.metadata.has_snapshot);
    assert_eq!(record.metadata.skip_links, *links);
    Ok(())
}

#[tokio::test]
async fn snapshot_batch_reads_a_chain_once_and_returns_newest_first() -> Result<()> {
    use ankurah::Entity;

    let storage = CountEventReads::new()?;
    let node = Node::new_durable(storage.clone(), PermissiveAgent::new());
    node.wait_ready().await?;
    let ctx = node.context_async(c).await?;
    let trx = ctx.begin();
    let id = trx.create(&Record { title: "0".into(), artist: "artist".into() }).await?.id();
    trx.commit().await?;
    let record = ctx.get::<Record>(id).await?;
    for i in 1..10 {
        let trx = ctx.begin();
        record.edit(&trx)?.title()?.set(&i.to_string())?;
        trx.commit().await?;
    }

    let history = record.history();
    let batch = history.snapshots::<(Entity, Record)>(10);
    let trx = ctx.begin();
    record.edit(&trx)?.title()?.set(&"later".into())?;
    trx.commit().await?;

    let before = storage.reads.load(Ordering::SeqCst);
    assert!(history.snapshots::<Record>(0).await?.is_empty());
    assert_eq!(storage.reads.load(Ordering::SeqCst), before);
    let versions = batch.await?;
    assert_eq!(versions.len(), 10);
    for ((layer, (entity, typed)), i) in versions.iter().zip((0..10).rev()) {
        assert_eq!(typed.title()?, i.to_string());
        assert_eq!(entity.head().entries(), layer.key());
        assert_eq!(&layer.get::<Entity>().await?, entity);
    }
    assert_eq!(storage.reads.load(Ordering::SeqCst) - before, 10);

    let latest = history.snapshots::<Record>(2).await?;
    assert_eq!(latest.len(), 2);
    assert_eq!(latest[0].1.title()?, "later");
    assert_eq!(latest[1].1.title()?, "9");
    Ok(())
}

#[tokio::test]
async fn transaction_views_follow_only_committed_history() -> Result<()> {
    use ankurah::signals::{Peek, Subscribe};
    use ankurah::Mutable;

    let node = durable_sled_setup().await?;
    let ctx = node.context_async(c).await?;
    let create = ctx.begin();
    let draft = create.create(&Record { title: "initial".into(), artist: "artist".into() }).await?;
    let history = draft.read()?.history();
    assert!(history.current().await?.is_none());
    let id = draft.id();
    assert!(history.peek().is_empty());
    let mut before = history.layers();
    let (tx, rx) = std::sync::mpsc::channel();
    let _guard = history.subscribe(tx);
    draft.title()?.set(&"edited".into())?;
    assert!(rx.try_recv().is_err());
    create.commit().await?;
    assert!(before.try_next().await?.is_none());
    assert_eq!(rx.try_recv()?, history.peek());
    assert!(rx.try_recv().is_err());
    let genesis = history.genesis().await?;
    assert_eq!(genesis.payload.entity_id, id);

    let edit = ctx.begin();
    let record = edit.get::<Record>(&id).await?;
    record.title()?.set(&"private".to_owned())?;
    let editing = record.read()?.history();
    let original = editing.current().await?.unwrap();
    assert_eq!(original.get::<Record>().await?.title()?, "edited");
    assert!(rx.try_recv().is_err());
    edit.commit().await?;
    let latest = editing.current().await?.unwrap();
    assert_eq!(rx.try_recv()?.entries(), latest.key());
    assert!(rx.try_recv().is_err());
    assert_eq!(latest.get::<Record>().await?.title()?, "private");
    assert_eq!(latest.previous().await?.unwrap().key(), original.key());
    Ok(())
}

#[tokio::test]
async fn draft_history_stays_quiet_until_commit() -> Result<()> {
    use ankurah::signals::{CallbackObserver, Get, Subscribe};
    use ankurah::Mutable;

    let node = durable_sled_setup().await?;
    let ctx = node.context_async(c).await?;
    for commit in [false, true] {
        let create = ctx.begin();
        let draft = create.create(&Record { title: "draft".into(), artist: "artist".into() }).await?;
        let view = draft.read()?;
        let history = view.history();
        let (tx, heads) = std::sync::mpsc::channel();
        let _guard = history.subscribe(tx);
        let (tx, renders) = std::sync::mpsc::channel();
        let observer = CallbackObserver::new(Arc::new(move || tx.send(history.get()).unwrap()));
        observer.trigger();
        assert!(renders.try_recv()?.is_empty());

        // Tracking history first must not mask changes to the draft itself.
        let (tx, titles) = std::sync::mpsc::channel();
        let both = CallbackObserver::new(Arc::new(move || {
            let head = view.history().get();
            if head.is_empty() {
                tx.send(view.title()).unwrap();
            }
        }));
        both.trigger();
        assert_eq!(titles.try_recv()??, "draft");
        draft.title()?.set(&"edited".into())?;
        assert_eq!(titles.try_recv()??, "edited");
        assert!(renders.try_recv().is_err());
        assert!(heads.try_recv().is_err());

        if commit {
            let id = draft.id();
            create.commit().await?;
            let record = ctx.get::<Record>(id).await?;
            assert_eq!(renders.try_recv()?, record.entity().head());
            assert_eq!(heads.try_recv()?, record.entity().head());
        } else {
            create.rollback();
        }
        assert!(renders.try_recv().is_err());
        assert!(heads.try_recv().is_err());
    }
    Ok(())
}

#[tokio::test]
async fn history_observer_tracks_the_head_before_the_walk_is_polled() -> Result<()> {
    use ankurah::signals::CallbackObserver;

    let node = durable_sled_setup().await?;
    let ctx = node.context_async(c).await?;
    let trx = ctx.begin();
    let id = trx.create(&Record { title: "original".into(), artist: "artist".into() }).await?.id();
    let genesis = trx.commit_and_return_events().await?.remove(0);
    let record = ctx.get::<Record>(id).await?;

    let history = record.history();
    let walk = move || {
        let current = history.current();
        async move { current.await?.unwrap().branches().await }
    };
    let (tx, rx) = std::sync::mpsc::channel();
    let observer = CallbackObserver::new(Arc::new(move || tx.send(walk()).unwrap()));
    observer.trigger();
    let initial = rx.try_recv()?;

    // No future has been polled yet. Only the synchronous callback could have tracked the head.
    let left = ctx.begin();
    let right = ctx.begin();
    record.edit(&left)?.title()?.set(&"left".into())?;
    record.edit(&right)?.title()?.set(&"right".into())?;
    assert!(rx.try_recv().is_err());
    let first = left.commit_and_return_events().await?.remove(0);
    let single = rx.try_recv()?;
    let second = right.commit_and_return_events().await?.remove(0);
    let concurrent = rx.try_recv()?;

    let merge = ctx.begin();
    record.edit(&merge)?.title()?.set(&"merged".into())?;
    let merged = merge.commit_and_return_events().await?.remove(0);
    let joined = rx.try_recv()?;
    assert!(rx.try_recv().is_err());

    for (walk, expected) in [
        (initial, proto::Clock::singleton(&genesis)),
        (single, proto::Clock::singleton(&first)),
        (concurrent, proto::Clock::from_events([&first, &second])),
        (joined, proto::Clock::singleton(&merged)),
    ] {
        let branches = walk.await?;
        assert_eq!(branches.len(), expected.len());
        assert_eq!(proto::Clock::from_events(branches.iter().map(|b| &b.events()[0].payload)), expected);
    }
    Ok(())
}

#[tokio::test]
async fn history_follows_the_head_while_layers_keep_their_original_values() -> Result<()> {
    use ankurah::{signals::Subscribe, Entity, Value};

    let node = durable_sled_setup().await?;
    let ctx = node.context_async(c).await?;
    let trx = ctx.begin();
    let id = trx.create(&Record { title: "original".into(), artist: "artist".into() }).await?.id();
    trx.commit().await?;
    let record = ctx.get::<Record>(id).await?;
    let history = record.history();
    let (tx, rx) = std::sync::mpsc::channel();
    let _guard = history.subscribe(tx);
    let mut original = history.layers();

    let trx = ctx.begin();
    record.edit(&trx)?.title()?.set(&"changed".to_owned())?;
    trx.commit().await?;
    assert_eq!(rx.try_recv()?, record.entity().head());

    let old = original.try_next().await?.unwrap();
    let (entity, typed) = old.get::<(Entity, Record)>().await?;
    assert_eq!(typed.title()?, "original");
    assert_eq!(typed.entity(), entity.entity());
    let title = entity.values()?.into_iter().find(|(_, value)| *value == Some(Value::String("original".into()))).unwrap().0;
    assert_eq!(old.get_property(&title).await?, Some(Value::String("original".into())));
    let trx = ctx.begin();
    assert!(typed.edit(&trx).is_err());
    assert!(entity.edit(&trx).is_err());
    trx.rollback();

    let mut walk = ctx.get::<Entity>(id).await?.history().layers();
    let changed = walk.try_next().await?.unwrap();
    assert_ne!(changed.key(), old.key());
    assert_eq!(walk.try_next().await?.unwrap().key(), old.key());
    assert_eq!(changed.get::<Record>().await?.title()?, "changed");
    assert_eq!(record.title()?, "changed");
    assert!(rx.try_recv().is_err(), "private replay must not publish a change");
    Ok(())
}

#[tokio::test]
async fn history_replays_an_uneven_merge_and_its_parents_independently() -> Result<()> {
    use ankurah::Entity;

    let node = durable_sled_setup().await?;
    node.set_history_config(HistoryConfig { snapshot_interval: NonZeroU32::new(1), skip_intervals: vec![NonZeroU32::new(2).unwrap()] });
    let ctx = node.context_async(c).await?;
    let trx = ctx.begin();
    let id = trx.create(&Record { title: "initial".into(), artist: "original".into() }).await?.id();
    trx.commit().await?;
    let record = ctx.get::<Record>(id).await?;
    let right = ctx.begin();
    record.edit(&right)?.title()?.set(&"right".to_owned())?;
    record.edit(&right)?.artist()?.set(&"other".to_owned())?;
    let trx = ctx.begin();
    record.edit(&trx)?.title()?.set(&"left".to_owned())?;
    let left = trx.commit_and_return_events().await?.remove(0);
    let trx = ctx.begin();
    record.edit(&trx)?.title()?.set(&"tip".to_owned())?;
    let tip = trx.commit_and_return_events().await?.remove(0);
    let right = right.commit_and_return_events().await?.remove(0);
    assert!(node.storage.get_snapshot(&tip.id()).await?.is_some());
    assert!(node.storage.get_snapshot(&right.id()).await?.is_none(), "the combined state cannot be saved under one sibling");
    let live = record.history();
    let before_merge = live.current().await?.unwrap();
    let trx = ctx.begin();
    record.edit(&trx)?.title()?.set(&"merged".to_owned())?;
    trx.commit().await?;

    let merge = live.current().await?.unwrap();
    let stored = node.storage.get_events(vec![merge.events()[0].payload.id()]).await?.remove(0);
    // A valid jump for genesis can cross a merge. The branch walk must still
    // expose both parents, including the one outside this jump.
    assert_eq!(stored.metadata.skip_links[0].event_id, left.id());
    assert_eq!(live.genesis().await?.payload.id(), left.parent.ids().next().unwrap().clone());
    let previous = merge.previous().await?.unwrap();
    assert_eq!(previous.key(), before_merge.key());
    assert_eq!(previous.events().len(), 1);
    let branches = previous.branches().await?;
    assert_eq!(branches.len(), 2);
    for branch in branches {
        let view = branch.get::<Record>().await?;
        if branch.events()[0].payload == tip {
            assert_eq!((view.title()?, view.artist()?), ("tip".into(), "original".into()));
        } else {
            assert_eq!(branch.events()[0].payload, right);
            assert_eq!((view.title()?, view.artist()?), ("right".into(), "other".into()));
        }
    }

    // Materialize an older shared checkpoint first. Replaying from it must leave it frozen.
    let concurrent = previous.previous().await?.unwrap();
    let winner = if left.id() > right.id() { "left" } else { "right" };
    let older = concurrent.get::<Record>().await?;
    assert_eq!(older.title()?, winner);
    let view = previous.get::<Record>().await?;
    assert_eq!((view.title()?, view.artist()?), ("tip".into(), "other".into()));
    assert_eq!(view.entity().head(), proto::Clock::from_events([&tip, &right]));
    assert_eq!(merge.get::<Entity>().await?.to_model()?, record.cast::<ankurah::EntityView>()?.to_model()?);
    let versions = live.snapshots::<Entity>(10).await?;
    assert_eq!(versions.len(), 4);
    assert_eq!(versions[0].1.to_model()?, record.cast::<ankurah::EntityView>()?.to_model()?);
    assert_eq!(versions[1].1.head(), before_merge.get::<Entity>().await?.head());
    assert_eq!(older.title()?, winner);
    assert_eq!(view.title()?, "tip");
    Ok(())
}

#[tokio::test]
async fn history_replays_collaborative_text_from_genesis_or_a_retained_snapshot() -> Result<()> {
    use common::Pet;

    let node = durable_sled_setup().await?;
    node.set_history_config(HistoryConfig { snapshot_interval: NonZeroU32::new(2), skip_intervals: vec![] });
    let ctx = node.context_async(c).await?;
    let trx = ctx.begin();
    let id = trx.create(&Pet { name: "one".into(), age: "1".into() }).await?.id();
    trx.commit().await?;
    let pet = ctx.get::<Pet>(id).await?;
    for name in ["two", "three"] {
        let trx = ctx.begin();
        pet.edit(&trx)?.name()?.replace(name)?;
        trx.commit().await?;
    }
    let history = pet.history();
    let layers: Vec<_> = history.layers().try_collect().await?;
    assert_eq!(layers.len(), 3);
    for (layer, name) in layers.iter().rev().zip(["one", "two", "three"]) {
        assert_eq!(layer.get::<Pet>().await?.name()?, name);
    }
    let latest = history.current().await?.unwrap();
    assert_eq!(latest.get::<Pet>().await?.name()?, "three");
    Ok(())
}
