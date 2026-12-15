use super::*;
use std::sync::atomic::AtomicUsize;
use tokio::sync::oneshot;

struct HeldRead {
    entered: Mutex<Option<oneshot::Sender<()>>>,
    resume: Mutex<Option<oneshot::Receiver<()>>>,
    entities: Vec<TestEntity>,
}

impl HeldRead {
    fn new(entities: Vec<TestEntity>) -> (Arc<Self>, oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered, observed) = oneshot::channel();
        let (release, resume) = oneshot::channel();
        (Arc::new(Self { entered: Mutex::new(Some(entered)), resume: Mutex::new(Some(resume)), entities }), observed, release)
    }

    async fn read(&self) -> Vec<TestEntity> {
        let resume = self.resume.lock().unwrap().take();
        if let Some(resume) = resume {
            self.entered.lock().unwrap().take().unwrap().send(()).unwrap();
            resume.await.unwrap();
        }
        self.entities.clone()
    }
}

#[async_trait::async_trait]
impl LocalEntitySource<TestEntity> for HeldRead {
    async fn fetch_entities_from_local(&self, _: &ankql::ast::Selection<Resolved>) -> Result<Vec<TestEntity>, RetrievalError> {
        Ok(self.read().await)
    }
}

struct CountPublications(Arc<AtomicUsize>);
impl PreNotifyHook for CountPublications {
    fn pre_notify(&self, _: u32) { self.0.fetch_add(1, Ordering::SeqCst); }
}

#[tokio::test]
async fn an_initial_read_completing_after_close_cannot_install_a_query() {
    let reactor = Reactor::<TestEntity, TestEvent>::new_test();
    let subscription = reactor.subscribe();
    let results = EntityResultSet::empty();
    let (source, entered, release) = HeldRead::new(vec![TestEntity::new("Old", "pending")]);
    let (listener, updates) = watcher();
    let _watch = subscription.subscribe(listener);
    let publications = Arc::new(AtomicUsize::new(0));
    let activation = reactor.upsert_query_and_notify(
        subscription.id(),
        QueryId::new(),
        sel("status = 'pending'"),
        source,
        results.clone(),
        Arc::new(MockGapFetcher::new()),
        1,
        CountPublications(publications.clone()),
    );
    tokio::pin!(activation);
    assert!(futures::poll!(&mut activation).is_pending());
    entered.await.unwrap();
    reactor.close().await;
    release.send(()).unwrap();
    assert!(activation.await.is_err());
    assert_eq!(results.len(), 0);
    assert!(!results.is_loaded());
    assert_eq!(publications.load(Ordering::SeqCst), 0);
    assert!(updates().is_empty());
    assert!(reactor.subscription(subscription.id()).is_none());
    let late = reactor.subscribe();
    assert!(reactor.subscription(late.id()).is_none(), "close also rejects later subscriptions");
}

#[tokio::test]
async fn overlapping_fetches_keep_the_only_matching_row_in_either_order() {
    for cache_finishes_last in [false, true] {
        let reactor = Reactor::<TestEntity, TestEvent>::new_test();
        let subscription = reactor.subscribe();
        let (listener, updates) = watcher();
        let _watch = subscription.subscribe(listener);
        let query = QueryId::new();
        let results = EntityResultSet::empty();
        let activate = |source| {
            reactor.upsert_query_and_notify(
                subscription.id(),
                query,
                sel("status = 'pending' ORDER BY name ASC LIMIT 1"),
                source,
                results.clone(),
                Arc::new(MockGapFetcher::new()),
                1,
                (),
            )
        };

        // The peer supplies Alpha after the cache finds Zulu. The limit hides Zulu in the second fetch.
        let zulu = TestEntity::new("Zulu", "pending");
        let alpha = TestEntity::new("Alpha", "pending");
        let (cache, cache_started, release_cache) = HeldRead::new(vec![zulu.clone()]);
        let (after_reply, reply_started, release_reply) = HeldRead::new(vec![alpha.clone()]);
        let cached = activate(cache);
        let replied = activate(after_reply);
        tokio::pin!(cached, replied);
        assert!(futures::poll!(&mut cached).is_pending());
        cache_started.await.unwrap();
        assert!(futures::poll!(&mut replied).is_pending());
        reply_started.await.unwrap();

        // Both fetches are still pending when Alpha stops matching. Only the cache can supply Zulu.
        alpha.state.lock().unwrap().insert(prop("status"), "done".into());
        if cache_finishes_last {
            release_reply.send(()).unwrap();
            replied.await.unwrap();
            release_cache.send(()).unwrap();
            cached.await.unwrap();
        } else {
            release_cache.send(()).unwrap();
            cached.await.unwrap();
            release_reply.send(()).unwrap();
            replied.await.unwrap();
        }

        assert!(results.is_loaded());
        assert_eq!(results.keys().collect::<Vec<_>>(), vec![zulu.id], "cache_finishes_last={cache_finishes_last}");
        // An initially empty result can signal readiness, but only Zulu should be announced.
        let items: Vec<_> = updates().into_iter().flat_map(|update| update.items).collect();
        assert_eq!(
            items,
            vec![ReactorUpdateItem { entity: zulu, events: vec![], predicate_relevance: vec![(query, MembershipChange::Initial)] }]
        );
    }
}

#[tokio::test]
async fn a_peer_refresh_can_replace_a_cache_read_that_finishes_first() {
    let reactor = Reactor::<TestEntity, TestEvent>::new_test();
    let subscription = reactor.subscribe();
    let query = QueryId::new();
    let results = EntityResultSet::empty();
    let activate = |source| {
        reactor.upsert_query_and_notify(
            subscription.id(),
            query,
            sel("status = 'pending'"),
            source,
            results.clone(),
            Arc::new(MockGapFetcher::new()),
            1,
            (),
        )
    };

    // A peer supplies the row after the cache read starts, before it publishes.
    let row = TestEntity::new("Album", "pending");
    let (cache, cache_started, release_cache) = HeldRead::new(vec![]);
    let (refresh, refresh_started, release_refresh) = HeldRead::new(vec![row.clone()]);
    let cached = activate(cache);
    let refreshed = activate(refresh);
    tokio::pin!(cached, refreshed);
    assert!(futures::poll!(&mut cached).is_pending());
    cache_started.await.unwrap();
    assert!(futures::poll!(&mut refreshed).is_pending());
    refresh_started.await.unwrap();

    release_cache.send(()).unwrap();
    cached.await.unwrap();
    assert!(results.is_loaded());
    assert_eq!(results.len(), 0);

    release_refresh.send(()).unwrap();
    refreshed.await.unwrap();
    assert_eq!(results.keys().collect::<Vec<_>>(), vec![row.id]);
}

#[tokio::test]
async fn queued_cache_and_refresh_reads_publish_the_initial_row_once() {
    let reactor = Reactor::<TestEntity, TestEvent>::new_test();
    let subscription = reactor.subscribe();
    let (listener, updates) = watcher();
    let _watch = subscription.subscribe(listener);
    let query = QueryId::new();
    let results = EntityResultSet::empty();
    let row = TestEntity::new("Album", "pending");
    let source = Arc::new(MockNode { entities: vec![row.clone()] });
    let activate = || {
        reactor.upsert_query_and_notify(
            subscription.id(),
            query,
            sel("status = 'pending'"),
            source.clone(),
            results.clone(),
            Arc::new(MockGapFetcher::new()),
            1,
            (),
        )
    };

    // Both reads have completed. Queue their installations in order, before either can publish.
    let notify = reactor.0.notify_lock.lock().await;
    let cached = activate();
    let refresh = activate();
    tokio::pin!(cached, refresh);
    assert!(futures::poll!(&mut cached).is_pending());
    assert!(futures::poll!(&mut refresh).is_pending());
    drop(notify);
    tokio::try_join!(cached, refresh).unwrap();

    assert!(results.is_loaded());
    let updates = updates();
    assert_eq!(updates.len(), 1);
    assert_eq!(
        updates[0].items,
        vec![ReactorUpdateItem { entity: row, events: vec![], predicate_relevance: vec![(query, MembershipChange::Initial)] }]
    );
}

#[tokio::test]
async fn close_waits_for_current_publication_and_is_idempotent() {
    let reactor = Reactor::<TestEntity, TestEvent>::new_test();
    let subscription = reactor.subscribe();
    let results = EntityResultSet::empty();
    reactor
        .upsert_query_and_notify(
            subscription.id(),
            QueryId::new(),
            sel("status = 'pending'"),
            Arc::new(MockNode { entities: vec![TestEntity::new("Old", "pending")] }),
            results.clone(),
            Arc::new(MockGapFetcher::new()),
            1,
            (),
        )
        .await
        .unwrap();
    let publication = reactor.0.notify_lock.lock().await;
    let close = reactor.close();
    tokio::pin!(close);
    assert!(futures::poll!(&mut close).is_pending());
    assert!(results.is_loaded());
    drop(publication);
    close.await;
    reactor.close().await;
    assert_eq!(results.len(), 0);
    assert!(!results.is_loaded());
}
