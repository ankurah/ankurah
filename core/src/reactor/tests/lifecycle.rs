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

#[async_trait::async_trait]
impl GapFetcher<TestEntity> for HeldRead {
    async fn fetch_gap(
        &self,
        _: &ankql::ast::Selection<Resolved>,
        _: Option<&TestEntity>,
        _: usize,
    ) -> Result<Vec<TestEntity>, RetrievalError> {
        Ok(self.read().await)
    }
}

#[tokio::test]
async fn a_refill_respects_query_replacement_and_revoked_access() {
    struct Source {
        initial: TestEntity,
        allowed: AtomicBool,
    }
    #[async_trait::async_trait]
    impl LocalEntitySource<TestEntity> for Source {
        fn can_read(&self, _: &TestEntity) -> bool { self.allowed.load(Ordering::Acquire) }
        async fn fetch_entities_from_local(&self, _: &ankql::ast::Selection<Resolved>) -> Result<Vec<TestEntity>, RetrievalError> {
            Ok(vec![self.initial.clone()])
        }
    }

    for replace in [false, true] {
        let reactor = Reactor::<TestEntity, TestEvent>::new_test();
        let handle = reactor.subscribe();
        let subscription = reactor.subscription(handle.id()).unwrap();
        let query = QueryId::new();
        let results = EntityResultSet::empty();
        let source = Arc::new(Source { initial: TestEntity::new("First", "pending"), allowed: AtomicBool::new(true) });
        let (fetcher, entered, release) = HeldRead::new(vec![TestEntity::new("Next", "pending")]);
        let install = |filter, version| {
            reactor.upsert_query_and_notify(handle.id(), query, sel(filter), source.clone(), results.clone(), fetcher.clone(), version, ())
        };
        install("status = 'pending' LIMIT 1", 1).await.unwrap();
        results.write().remove(source.initial.id);
        let refill = subscription.fill_query_gap(query, 1);
        tokio::pin!(refill);
        assert!(futures::poll!(&mut refill).is_pending());
        entered.await.unwrap();
        if replace {
            install("status = 'done' LIMIT 1", 2).await.unwrap();
        } else {
            source.allowed.store(false, Ordering::Release);
        }
        release.send(()).unwrap();
        assert!(refill.await.is_empty());
        assert_eq!(results.len(), 0);
    }
}

struct CountPublications(Arc<AtomicUsize>);
impl PreNotifyHook for CountPublications {
    fn pre_notify(&self, _: u32) { self.0.fetch_add(1, Ordering::SeqCst); }
}

#[tokio::test]
async fn an_edit_during_fetch_leaves_one_query_and_enters_another() {
    let reactor = Reactor::<TestEntity, TestEvent>::new_test();
    let subscription = reactor.subscribe();
    let (listener, updates) = watcher();
    let _watch = subscription.subscribe(listener);
    let before = TestEntity::new("Task", "pending");
    let after = TestEntity { id: before.id, ..TestEntity::new("Task", "done") };
    let pending = EntityResultSet::empty();
    let done = EntityResultSet::empty();
    let (source, started, release) = HeldRead::new(vec![before.clone()]);
    let (other, other_started, other_release) = HeldRead::new(vec![]);
    let open = |filter, source, results| {
        reactor.upsert_query_and_notify(
            subscription.id(),
            QueryId::new(),
            sel(filter),
            source,
            results,
            Arc::new(MockGapFetcher::new()),
            1,
            (),
        )
    };
    let first = open("status = 'pending'", source, pending.clone());
    // A comparison without an index still needs to see the reverse transition.
    let second = open("status IN ('done', 'archived')", other, done.clone());
    tokio::pin!(first, second);
    assert!(futures::poll!(&mut first).is_pending());
    assert!(futures::poll!(&mut second).is_pending());
    started.await.unwrap();
    other_started.await.unwrap();
    let mut change = reactor.transaction();
    change.before_change(&before);
    change.after_change(TestChange { entity: after.clone(), events: vec![] });
    change.commit().await;
    assert!(updates().is_empty());
    release.send(()).unwrap();
    other_release.send(()).unwrap();
    first.await.unwrap();
    second.await.unwrap();
    assert_eq!(pending.len(), 0);
    assert_eq!(done.keys().collect::<Vec<_>>(), vec![after.id]);
    let items = updates().into_iter().flat_map(|update| update.items).collect::<Vec<_>>();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].entity, after);

    // The live queries must also see the reverse transition without tracking each row by ID.
    assert!(reactor.0.watcher_set.lock().unwrap().debug_data().2.is_empty());
    let reopened = TestEntity { id: after.id, ..TestEntity::new("Task", "pending") };
    let mut change = reactor.transaction();
    change.before_change(&after);
    change.after_change(TestChange { entity: reopened.clone(), events: vec![] });
    change.commit().await;
    assert_eq!(pending.keys().collect::<Vec<_>>(), vec![reopened.id]);
    assert_eq!(done.len(), 0);
    let changes = updates();
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0].items.len(), 1);
    let transitions = &changes[0].items[0].predicate_relevance;
    assert!(transitions.iter().any(|(_, change)| *change == MembershipChange::Remove));
    assert!(transitions.iter().any(|(_, change)| *change == MembershipChange::Add));
}

#[tokio::test]
async fn a_merged_batch_catches_departures_for_queries_opened_or_replaced_during_a_write() {
    for replace in [false, true] {
        let reactor = Reactor::<TestEntity, TestEvent>::new_test();
        let subscription = reactor.subscribe();
        let (listener, updates) = watcher();
        let _watch = subscription.subscribe(listener);
        let query = QueryId::new();
        let results = EntityResultSet::empty();
        let task = TestEntity::new("Task", "pending");
        let install = |filter, version| {
            reactor.upsert_query_and_notify(
                subscription.id(),
                query,
                sel(filter),
                Arc::new(MockNode { entities: vec![task.clone()] }),
                results.clone(),
                Arc::new(MockGapFetcher::new()),
                version,
                (),
            )
        };
        if replace {
            install("status = 'archived'", 1).await.unwrap();
        }
        let mut transaction = reactor.transaction();
        transaction.before_change(&task);
        install("status = 'pending'", 2).await.unwrap();
        assert!(results.contains_key(&task.id));
        updates();
        task.state.lock().unwrap().insert(prop("status"), "done".into());
        transaction.after_change(TestChange { entity: task.clone(), events: vec![] });

        // The batch starts after registration, but the earlier delta must still reach this query.
        let mut batch = reactor.transaction();
        batch.after_change(TestChange { entity: TestEntity::new("Other", "done"), events: vec![] });
        batch.merge(transaction);
        batch.commit().await;
        assert_eq!(results.len(), 0);
        let changes = updates();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].items.len(), 1);
        assert_eq!(changes[0].items[0].entity.id, task.id);
        assert_eq!(changes[0].items[0].predicate_relevance, vec![(query, MembershipChange::Remove)]);
    }
}

#[tokio::test]
async fn late_delivery_cannot_restore_obsolete_membership() {
    let reactor = Reactor::<TestEntity, TestEvent>::new_test();
    let subscription = reactor.subscribe();
    let (listener, updates) = watcher();
    let _watch = subscription.subscribe(listener);
    let row = TestEntity::new("Item", "new");
    let results = EntityResultSet::empty();
    reactor
        .upsert_query_and_notify(
            subscription.id(),
            QueryId::new(),
            sel("status = 'pending'"),
            Arc::new(MockNode { entities: vec![row.clone()] }),
            results.clone(),
            Arc::new(MockGapFetcher::new()),
            1,
            (),
        )
        .await
        .unwrap();
    updates();

    let edit = |status: &str| {
        let mut trx = reactor.transaction();
        trx.before_change(&row);
        row.state.lock().unwrap().insert(prop("status"), status.into());
        trx.after_change(TestChange { entity: row.clone(), events: vec![] });
        trx
    };
    let older = edit("pending");
    let newer = edit("done");
    assert!(updates().is_empty());
    newer.commit().await;
    older.commit().await;
    assert_eq!(results.len(), 0);
    assert!(updates().is_empty());

    edit("pending").commit().await;
    assert!(results.contains_key(&row.id));
    assert_eq!(updates().len(), 1);
}

#[tokio::test]
async fn staging_without_commit_leaves_the_query_untouched() {
    let reactor = Reactor::<TestEntity, TestEvent>::new_test();
    let subscription = reactor.subscribe();
    let (listener, updates) = watcher();
    let _watch = subscription.subscribe(listener);
    let row = TestEntity::new("Task", "pending");
    let results = EntityResultSet::empty();
    reactor
        .upsert_query_and_notify(
            subscription.id(),
            QueryId::new(),
            sel("status = 'pending'"),
            Arc::new(MockNode { entities: vec![row.clone()] }),
            results.clone(),
            Arc::new(MockGapFetcher::new()),
            1,
            (),
        )
        .await
        .unwrap();
    updates();
    let mut transaction = reactor.transaction::<TestChange>();
    transaction.before_change(&row);
    drop(transaction);
    assert!(results.contains_key(&row.id));
    assert!(updates().is_empty());
}

#[tokio::test]
async fn cancelling_a_read_removes_its_watcher() {
    let reactor = Reactor::<TestEntity, TestEvent>::new_test();
    let subscription = reactor.subscribe();
    let (source, started, _release) = HeldRead::new(vec![]);
    let mut open = Box::pin(reactor.upsert_query_and_notify(
        subscription.id(),
        QueryId::new(),
        sel("true"),
        source,
        EntityResultSet::empty(),
        Arc::new(MockGapFetcher::new()),
        1,
        (),
    ));
    assert!(futures::poll!(&mut open).is_pending());
    started.await.unwrap();
    assert_eq!(reactor.0.watcher_set.lock().unwrap().debug_data().1.len(), 1);
    drop(open);
    assert!(reactor.0.watcher_set.lock().unwrap().debug_data().1.is_empty());
}

#[tokio::test]
async fn changes_during_the_initial_read_are_in_the_first_result() {
    let reactor = Reactor::<TestEntity, TestEvent>::new_test();
    let subscription = reactor.subscribe();
    let (listener, updates) = watcher();
    let _watch = subscription.subscribe(listener);
    let query = QueryId::new();
    let results = EntityResultSet::empty();
    let (source, entered, release) = HeldRead::new(vec![TestEntity::new("Zulu", "pending")]);
    let activation = reactor.upsert_query_and_notify(
        subscription.id(),
        query,
        sel("status = 'pending' ORDER BY name ASC LIMIT 1"),
        source,
        results.clone(),
        Arc::new(MockGapFetcher::new()),
        1,
        (),
    );
    tokio::pin!(activation);
    assert!(futures::poll!(&mut activation).is_pending());
    entered.await.unwrap();

    let alpha = TestEntity::new("Alpha", "pending");
    let mut transaction = reactor.transaction();
    for entity in [alpha.clone(), TestEntity::new("Aardvark", "done")] {
        transaction.after_change(TestChange { entity, events: vec![] });
    }
    tokio::time::timeout(std::time::Duration::from_secs(2), transaction.commit()).await.unwrap();
    assert!(updates().is_empty());
    release.send(()).unwrap();
    activation.await.unwrap();

    assert_eq!(results.keys().collect::<Vec<_>>(), vec![alpha.id]);
    assert_eq!(
        updates(),
        vec![ReactorUpdate {
            items: vec![ReactorUpdateItem { entity: alpha, events: vec![], predicate_relevance: vec![(query, MembershipChange::Initial)] }]
        }]
    );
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
