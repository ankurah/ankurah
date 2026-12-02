//! A live query hears committed creations and edits even if another query loads their stored state before
//! publication. Cover local writes on both durable and ephemeral nodes, and a peer's received transaction.
//! ANKURAH_TEST_PUBLICATION_DELAY_MS widens the storage-to-publication window; each concurrent-query case asserts
//! that it found the committed state before the watching query was notified.
mod common;
use ankurah::{
    changes::{ChangeKind, ChangeSet},
    policy::DEFAULT_CONTEXT,
    proto::EventId,
    signals::{Peek, Subscribe, SubscriptionGuard},
    Context, EntityId, LiveQuery, Node, PermissiveAgent,
};
use ankurah_connector_local_process::LocalProcessConnection;
use ankurah_storage_sled::SledStorageEngine;
use anyhow::Result;
use common::*;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Peer commits are observed on the durable receiver; local commits are observed on the named writer.
#[derive(Clone, Copy)]
enum Writer {
    Peer,
    DurableLocal,
    EphemeralLocal,
}

/// One change a live query told its subscriber of: its kind, its album, and the ids of the events
/// it carried.
type Change = (ChangeKind, EntityId, Vec<EventId>);

/// What the observing live query was told of one commit to `album`, after its initial
/// rows, beside the ids of the events that commit created.
struct Heard {
    album: EntityId,
    committed: Vec<EventId>,
    changes: Vec<Change>,
}

impl Heard {
    /// Whether the live query was told of the album by a change of `kind`.
    fn told(&self, kind: ChangeKind) -> bool { self.changes.iter().any(|(told, album, _)| *told == kind && *album == self.album) }
}

/// Record every change `query` tells its subscriber of after its initial rows.
fn record(query: &LiveQuery<AlbumView>) -> (Arc<Mutex<Vec<Change>>>, SubscriptionGuard) {
    let changes = Arc::new(Mutex::new(Vec::new()));
    let guard = {
        let changes = changes.clone();
        query.subscribe(move |cs: ChangeSet<AlbumView>| {
            changes.lock().unwrap().extend(
                cs.changes
                    .iter()
                    .filter(|change| change.kind() != ChangeKind::Initial)
                    .map(|change| (change.kind(), change.entity().id(), change.events().iter().map(|event| event.payload.id()).collect())),
            )
        })
    };
    (changes, guard)
}

/// The names of the albums `query` holds.
fn names(query: &LiveQuery<AlbumView>) -> Result<Vec<String>> {
    Ok(query.peek().iter().map(|album| album.name()).collect::<Result<_, _>>()?)
}

/// Local-first relay adds a preceding local publication for peer commits. Wait for the target state instead of
/// assuming all writers reach storage after the same delay; the caller verifies publication has not happened yet.
async fn load_before_publication(context: &Context, name: &str) -> Result<LiveQuery<AlbumView>> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let loaded = context.query_wait::<AlbumView>(format!("name = '{name}'")).await?;
            if names(&loaded)? == [name] {
                return Ok(loaded);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?
}

/// What a live query hears of an album `writer` creates, alone or with another query opened on the
/// observing node while the creation's publication waits. That query must find
/// the creation in storage before the live query is told of it, or the case missed the window.
async fn heard(writer: Writer, concurrent_query: bool) -> Result<Heard> {
    let durable = Node::new_durable(Arc::new(SledStorageEngine::new_test().unwrap()), PermissiveAgent::new());
    durable.system.create().await?;
    let ephemeral = Node::new(Arc::new(SledStorageEngine::new_test().unwrap()), PermissiveAgent::new());
    let _conn = LocalProcessConnection::new(&ephemeral, &durable).await?;
    ephemeral.wait_ready().await?;
    let ctx_d = durable.context_async(DEFAULT_CONTEXT).await?;
    let ctx_e = ephemeral.context_async(DEFAULT_CONTEXT).await?;
    let (writer_context, observer_context) = match writer {
        Writer::Peer => (ctx_e, ctx_d),
        Writer::DurableLocal => (ctx_d.clone(), ctx_d),
        Writer::EphemeralLocal => (ctx_e.clone(), ctx_e),
    };

    let watching = observer_context.query_wait::<AlbumView>("year = '2020'").await?;
    let (changes, _guard) = record(&watching);

    let create = tokio::spawn(async move {
        let trx = writer_context.begin();
        let id = trx.create(&Album { name: "the question".into(), year: "2020".into() }).await?.id();
        let events = trx.commit_and_return_events().await?;
        Ok::<_, anyhow::Error>((id, events))
    });
    // Held until the publication, so that the entity it loaded stays resident.
    let _loaded = if concurrent_query {
        let loaded = load_before_publication(&observer_context, "the question").await?;
        assert_eq!(names(&loaded)?, ["the question"], "the second query ran before the storage commit, missing the window");
        assert_eq!(*changes.lock().unwrap(), Vec::<Change>::new(), "the publication came before the second query, which missed the window");
        Some(loaded)
    } else {
        None
    };
    let (album, events) = create.await??;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let changes = changes.lock().unwrap().clone();
    Ok(Heard { album, committed: events.iter().map(|event| event.id()).collect(), changes })
}

/// What a live query hears of an edit `writer` commits to an album the query holds, alone or with
/// another query on the observing node opened while the edit's publication
/// waits. That query must find the edited value in storage before the live query is told of it, or
/// the case missed the window.
async fn heard_edit(writer: Writer, concurrent_query: bool) -> Result<Heard> {
    let durable = Node::new_durable(Arc::new(SledStorageEngine::new_test().unwrap()), PermissiveAgent::new());
    durable.system.create().await?;
    let ephemeral = Node::new(Arc::new(SledStorageEngine::new_test().unwrap()), PermissiveAgent::new());
    let _conn = LocalProcessConnection::new(&ephemeral, &durable).await?;
    ephemeral.wait_ready().await?;
    let ctx_d = durable.context_async(DEFAULT_CONTEXT).await?;
    let ctx_e = ephemeral.context_async(DEFAULT_CONTEXT).await?;
    let (writer_context, observer_context) = match writer {
        Writer::Peer => (ctx_e, ctx_d),
        Writer::DurableLocal => (ctx_d.clone(), ctx_d),
        Writer::EphemeralLocal => (ctx_e.clone(), ctx_e),
    };
    let id = {
        let trx = writer_context.begin();
        let id = trx.create(&Album { name: "the question".into(), year: "2020".into() }).await?.id();
        trx.commit().await?;
        id
    };

    let watching = observer_context.query_wait::<AlbumView>("year = '2020'").await?;
    let (changes, _guard) = record(&watching);

    let edit = tokio::spawn(async move {
        let album = writer_context.get::<AlbumView>(id).await?;
        let trx = writer_context.begin();
        album.edit(&trx)?.name()?.replace("the answer")?;
        Ok::<_, anyhow::Error>(trx.commit_and_return_events().await?)
    });
    let _loaded = if concurrent_query {
        let loaded = load_before_publication(&observer_context, "the answer").await?;
        assert_eq!(names(&loaded)?, ["the answer"], "the second query ran before the storage commit, missing the window");
        assert_eq!(*changes.lock().unwrap(), Vec::<Change>::new(), "the publication came before the second query, which missed the window");
        Some(loaded)
    } else {
        None
    };
    let events = edit.await??;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let changes = changes.lock().unwrap().clone();
    Ok(Heard { album: id, committed: events.iter().map(|event| event.id()).collect(), changes })
}

/// A live query hears of the album `writer` creates and then edits, alone and
/// with a query loading it before each publication, which ANKURAH_TEST_PUBLICATION_DELAY_MS holds
/// back; with that query, it hears of each commit exactly once, carrying the commit's events.
async fn hears_each_commit(writer: Writer) -> Result<()> {
    std::env::set_var("ANKURAH_TEST_PUBLICATION_DELAY_MS", "500");
    assert!(heard(writer, false).await?.told(ChangeKind::Add), "alone, the live query hears of the creation");
    let creation = heard(writer, true).await?;
    assert_eq!(
        creation.changes,
        [(ChangeKind::Add, creation.album, creation.committed.clone())],
        "with a query loading it before its publication, the live query hears of it too, once"
    );
    assert!(heard_edit(writer, false).await?.told(ChangeKind::Update), "alone, the live query hears of the edit");
    let edit = heard_edit(writer, true).await?;
    assert_eq!(
        edit.changes,
        [(ChangeKind::Update, edit.album, edit.committed.clone())],
        "with a query loading it before its publication, the live query hears of the edit too, once"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_commit_loaded_before_its_publication_still_reaches_live_queries() -> Result<()> { hears_each_commit(Writer::Peer).await }

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_local_commit_loaded_before_its_publication_still_reaches_live_queries() -> Result<()> {
    hears_each_commit(Writer::DurableLocal).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ephemeral_local_commit_loaded_before_its_publication_still_reaches_live_queries() -> Result<()> {
    hears_each_commit(Writer::EphemeralLocal).await
}
