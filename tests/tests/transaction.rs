mod common;

use ankurah::core::{entity::Entity, error::ValidationError, node::NodeInner, storage::StorageEngine, util::Iterable};
use ankurah::policy::{AccessDenied, DefaultContext, PolicyAgent};
use ankurah::{error::RetrievalError, Mutable};
use anyhow::Result;
use common::*;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Condvar, Mutex,
};
use std::time::Duration;

#[derive(Clone)]
struct WriteProbe(Arc<dyn Fn() -> Result<(), AccessDenied> + Send + Sync>);

#[async_trait::async_trait]
impl PolicyAgent for WriteProbe {
    type ContextData = &'static DefaultContext;

    fn sign_request<SE: StorageEngine, C>(
        &self,
        _node: &NodeInner<SE, Self>,
        cdata: &C,
        _request: &proto::NodeRequest,
    ) -> Result<Vec<proto::AuthData>, AccessDenied>
    where
        C: Iterable<Self::ContextData>,
    {
        Ok(cdata.iterable().map(|_| proto::AuthData(vec![])).collect())
    }

    async fn check_request<SE: StorageEngine, A>(
        &self,
        _node: &Node<SE, Self>,
        auth: &A,
        _request: &proto::NodeRequest,
    ) -> Result<Vec<Self::ContextData>, ValidationError>
    where
        A: Iterable<proto::AuthData> + Send + Sync,
    {
        Ok(auth.iterable().map(|_| DEFAULT_CONTEXT).collect())
    }

    fn check_write_event<SE: StorageEngine>(
        &self,
        _node: &Node<SE, Self>,
        _cdata: &Self::ContextData,
        _entity_before: &Entity,
        _entity_after: &Entity,
        _event: &proto::Event,
    ) -> Result<Option<proto::Attestation>, AccessDenied> {
        Ok(None)
    }

    fn validate_received_event<SE: StorageEngine>(
        &self,
        _node: &Node<SE, Self>,
        _from: &proto::NodeId,
        _event: &proto::Attested<proto::Event>,
    ) -> Result<(), AccessDenied> {
        Ok(())
    }

    fn attest_state<SE: StorageEngine>(&self, _node: &Node<SE, Self>, _state: &proto::EntityState) -> Option<proto::Attestation> { None }

    fn validate_received_state<SE: StorageEngine>(
        &self,
        _node: &Node<SE, Self>,
        _from: &proto::NodeId,
        _state: &proto::Attested<proto::EntityState>,
    ) -> Result<(), AccessDenied> {
        Ok(())
    }

    fn query_predicate<C>(&self, _data: &C) -> Result<ankql::ast::Predicate<ankql::ast::Resolved>, AccessDenied>
    where C: Iterable<Self::ContextData> {
        Ok(ankql::ast::Predicate::True)
    }

    fn check_write(&self, _data: &Self::ContextData, _entity: &Entity, _event: Option<&proto::Event>) -> Result<(), AccessDenied> {
        (self.0)()
    }

    fn validate_causal_assertion<SE: StorageEngine>(
        &self,
        _node: &Node<SE, Self>,
        _peer: &proto::NodeId,
        _assertion: &proto::CausalAssertion,
    ) -> Result<(), AccessDenied> {
        Ok(())
    }
}

async fn seed_album(context: &Context) -> Result<EntityId> {
    let trx = context.begin();
    let id = trx.create(&Album { name: "Initial".into(), year: "2024".into() }).await?.id();
    trx.commit().await?;
    Ok(id)
}

#[tokio::test]
async fn get_enforces_the_same_write_policy_as_edit() -> Result<()> {
    let allow_write = Arc::new(AtomicBool::new(true));
    let agent = WriteProbe(Arc::new({
        let allow_write = allow_write.clone();
        move || if allow_write.load(Ordering::SeqCst) { Ok(()) } else { Err(AccessDenied::ByPolicy("read-only test context")) }
    }));
    let node = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), agent);
    node.wait_ready().await?;
    let context = node.context_async(DEFAULT_CONTEXT).await?;
    let id = seed_album(&context).await?;
    allow_write.store(false, Ordering::SeqCst);

    let view = context.get::<AlbumView>(id).await?;
    let trx = context.begin();
    assert!(matches!(view.edit(&trx), Err(RetrievalError::AccessDenied(AccessDenied::ByPolicy("read-only test context")))));
    assert!(matches!(trx.get::<Album>(&id).await, Err(RetrievalError::AccessDenied(AccessDenied::ByPolicy("read-only test context")))));

    allow_write.store(true, Ordering::SeqCst);
    let album = trx.get::<Album>(&id).await?;
    assert_eq!(album.entity(), view.edit(&trx)?.entity());

    allow_write.store(false, Ordering::SeqCst);
    let review = Review { text: "Denied".into(), rating: Rating::Stars(5) };
    assert!(matches!(album.add_components(review).await, Err(MutationError::AccessDenied(_))));
    assert_eq!(album.entity().memberships().len(), 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_get_and_edit_share_one_snapshot() -> Result<()> {
    for (left_get, right_get) in [(false, false), (true, false), (true, true)] {
        let armed = Arc::new(AtomicBool::new(false));
        let rendezvous = Arc::new((Mutex::new(0), Condvar::new()));
        let agent = WriteProbe(Arc::new({
            let armed = armed.clone();
            move || {
                if armed.load(Ordering::SeqCst) {
                    // Both callers must pass their first lookup before either can insert.
                    let (arrived, ready) = &*rendezvous;
                    let mut count = arrived.lock().unwrap();
                    *count += 1;
                    ready.notify_all();
                    let (count, _) = ready.wait_timeout_while(count, Duration::from_secs(2), |count| *count < 2).unwrap();
                    assert!(*count >= 2, "snapshot acquisition did not reach both write checks");
                }
                Ok(())
            }
        }));
        let node = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), agent);
        node.wait_ready().await?;
        let context = node.context_async(DEFAULT_CONTEXT).await?;
        let id = seed_album(&context).await?;
        let view = context.get::<AlbumView>(id).await?;
        let trx = context.begin();
        let runtime = tokio::runtime::Handle::current();
        armed.store(true, Ordering::SeqCst);

        let acquire = |use_get| -> Result<ankurah::core::entity::LocalTrxEntity> {
            let album = if use_get { runtime.block_on(trx.get::<Album>(&id))? } else { view.edit(&trx)? };
            Ok(album.entity().clone())
        };
        let (left, right) = std::thread::scope(|scope| -> Result<_> {
            let left = scope.spawn(|| acquire(left_get));
            let right = scope.spawn(|| acquire(right_get));
            Ok((left.join().unwrap()?, right.join().unwrap()?))
        })?;
        assert_eq!(left, right, "both callers must receive the same transaction snapshot");
        assert_ne!(&left.read(), view.entity(), "the snapshot must be detached from the resident entity");

        trx.get::<Album>(&id).await?.name()?.replace("Updated")?;
        assert_eq!(view.edit(&trx)?.name()?.value().as_deref(), Some("Updated"));
        assert_eq!(view.name()?, "Initial");
        let events = trx.commit_and_return_events().await?;
        assert_eq!(events.len(), 1);
        assert_eq!(view.name()?, "Updated");
    }
    Ok(())
}

#[tokio::test]
async fn get_reuses_an_uncommitted_created_entity() -> Result<()> {
    let context = durable_sled_setup().await?.context_async(DEFAULT_CONTEXT).await.unwrap();
    let trx = context.begin();
    let created = trx.create(&Album { name: "Initial".into(), year: "2024".into() }).await?;
    created.name()?.replace("Updated")?;
    let fetched = trx.get::<Album>(&created.id()).await?;
    assert_eq!(created.entity(), fetched.entity());
    assert_eq!(fetched.name()?.value().as_deref(), Some("Updated"));
    trx.commit().await?;
    Ok(())
}

#[derive(Debug, Clone, ankurah::Property, serde::Serialize, serde::Deserialize)]
#[property(no_ffi)]
enum Rating {
    #[serde(skip_serializing)]
    Draft,
    Stars(u8),
}

#[derive(Debug, Component)]
struct Review {
    text: String,
    rating: Rating,
}

#[tokio::test]
async fn create_tuple_returns_mutables_for_one_entity() -> Result<()> {
    let ctx = durable_sled_setup().await?.context_async(DEFAULT_CONTEXT).await?;
    let trx = ctx.begin();
    let album = Album { name: "Original".into(), year: "2024".into() };
    let review = Review { text: "Good".into(), rating: Rating::Stars(4) };
    let (album, review) = trx.create(&(album, review)).await?;
    assert_eq!(album.entity(), review.entity());
    assert!(album.entity().head().is_empty(), "creation must not force an ID");
    album.name()?.replace("Updated")?;
    review.text()?.replace("Great")?;
    let id = album.id();
    assert_eq!(review.id(), id);
    trx.commit().await?;
    assert_eq!(ctx.get::<AlbumView>(id).await?.name()?, "Updated");
    assert_eq!(ctx.get::<ReviewView>(id).await?.text()?, "Great");
    Ok(())
}

#[tokio::test]
async fn create_tuple_rejects_duplicate_components() -> Result<()> {
    let ctx = durable_sled_setup().await?.context_async(DEFAULT_CONTEXT).await?;
    let trx = ctx.begin();
    let album = || Album { name: "Original".into(), year: "2024".into() };
    assert!(matches!(trx.create(&(album(), album())).await, Err(MutationError::DuplicateComponent(_))));
    trx.commit().await?;
    assert!(ctx.fetch::<AlbumView>("true").await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn failed_component_conversion_leaves_the_pending_entity_unchanged() -> Result<()> {
    let ctx = durable_sled_setup().await?.context_async(DEFAULT_CONTEXT).await?;
    let trx = ctx.begin();
    let album = trx.create(&Album { name: "Original".into(), year: "2024".into() }).await?;
    let before = album.state()?;
    let record = Record { title: "Original".into(), artist: "Muse".into() };
    let draft = Review { text: "Must not be written".into(), rating: Rating::Draft };
    assert!(matches!(album.add_components((record, draft)).await, Err(MutationError::PropertyAccessError(_))));
    assert_eq!(album.state()?, before);

    let review = album.add_components(Review { text: "Good".into(), rating: Rating::Stars(4) }).await?;
    assert_eq!(review.entity(), album.entity());
    assert!(album.entity().head().is_empty(), "adding a component must not assign an ID");
    assert_eq!(review.read()?.text()?, "Good");
    review.text()?.replace("Great")?;
    let id = album.id();
    trx.commit().await?;
    assert_eq!(ctx.get::<ReviewView>(id).await?.text()?, "Great");
    Ok(())
}

#[tokio::test]
async fn adding_components_notifies_once_with_the_complete_tuple() -> Result<()> {
    let ctx = durable_sled_setup().await?.context_async(DEFAULT_CONTEXT).await?;
    let id = seed_album(&ctx).await?;
    let trx = ctx.begin();
    let album = trx.get::<Album>(&id).await?;
    let observed = Arc::new(Mutex::new(Vec::new()));
    let subscription = album.read()?.subscribe({
        let observed = observed.clone();
        move |album: AlbumView| {
            let record = album.cast::<RecordView>().unwrap();
            let review = album.cast::<ReviewView>().unwrap();
            observed.lock().unwrap().push((record.artist().unwrap(), review.text().unwrap()));
        }
    });
    let record = Record { title: "Initial".into(), artist: "Muse".into() };
    let review = Review { text: "Good".into(), rating: Rating::Stars(4) };
    let (record, review) = album.add_components((record, review)).await?;
    assert_eq!((record.id(), review.id()), (id, id));
    assert_eq!(*observed.lock().unwrap(), [("Muse".to_owned(), "Good".to_owned())]);
    drop(subscription);
    let duplicate = Review { text: "Again".into(), rating: Rating::Stars(5) };
    assert!(matches!(album.add_components(duplicate).await, Err(MutationError::DuplicateComponent(_))));
    trx.commit().await?;
    assert_eq!(ctx.get::<RecordView>(id).await?.artist()?, "Muse");
    assert_eq!(ctx.get::<AlbumView>(id).await?.name()?, "Initial");
    assert_eq!(ctx.get::<ReviewView>(id).await?.text()?, "Good");
    Ok(())
}

#[tokio::test]
async fn only_the_creating_transaction_can_edit_a_pending_view() -> Result<()> {
    let context = durable_sled_setup().await?.context_async(DEFAULT_CONTEXT).await?;
    let owner = context.begin();
    let other = context.begin();
    let album = owner.create(&Album { name: "Original".into(), year: "2024".into() }).await?;
    let view = album.read()?;

    assert!(matches!(view.edit(&other), Err(RetrievalError::PropertyAccessError(error))
        if matches!(&*error, ankurah::property::PropertyAccessError::Uncommitted)));
    let reopened = view.edit(&owner)?;
    assert_eq!(reopened.entity(), album.entity());
    reopened.name()?.replace("Edited")?;
    assert_eq!(view.name()?, "Edited");
    assert!(album.entity().head().is_empty());
    Ok(())
}

#[tokio::test]
async fn creation_freezes_only_when_identity_is_needed() -> Result<()> {
    let context = durable_sled_setup().await?.context_async(DEFAULT_CONTEXT).await?;
    for early_reference in [false, true] {
        let trx = context.begin();
        let album = trx.create(&Album { name: "Initial".into(), year: "2024".into() }).await?;
        let view = album.read()?;
        let name = album.name()?;
        assert!(album.entity().head().is_empty(), "constructing and reading a Mutable must not freeze genesis");
        assert_eq!(view.name()?, "Initial");
        let reference = early_reference.then(|| ankurah::property::Ref::<Album>::from(&view));
        if let Some(reference) = &reference {
            assert!(matches!(context.get::<AlbumView>(reference.id()?).await, Err(RetrievalError::EntityNotFound(_))));
        }
        let editing = view.edit(&trx)?;
        assert_eq!(editing.entity(), album.entity(), "the View reuses its own transaction's entity");
        assert_eq!(album.entity().head().is_empty(), !early_reference, "reopening an edit must not freeze genesis");
        name.replace("Edited before commit")?;
        assert_eq!(view.name()?, "Edited before commit");
        let events = trx.commit_and_return_events().await?;
        assert_eq!(events.len(), if early_reference { 2 } else { 1 });
        assert!(events[0].is_entity_create());
        assert_eq!(view.id(), events[0].entity_id);
        assert_eq!(view.name()?, "Edited before commit");
        if let Some(reference) = reference {
            assert_eq!(reference.id()?, view.id());
        }
        assert!(name.replace("too late").is_err());
        assert_eq!(context.get::<AlbumView>(view.id()).await?.name()?, "Edited before commit");
    }
    Ok(())
}

#[tokio::test]
async fn transaction_views_follow_commit_and_rollback() -> Result<()> {
    let context = durable_sled_setup().await?.context_async(DEFAULT_CONTEXT).await?;
    let trx = context.begin();
    let record = trx.create(&Record { title: "Original".into(), artist: "Artist".into() }).await?;
    let created_view = record.read()?;
    record.title()?.set(&"Created".into())?;
    assert_eq!(created_view.title()?, "Created");
    trx.commit().await?;

    let trx = context.begin();
    let edit = created_view.edit(&trx)?;
    let edited_view = edit.read()?;
    let observed = Arc::new(Mutex::new(Vec::new()));
    let _subscription = edited_view.subscribe({
        let observed = observed.clone();
        move |view: RecordView| observed.lock().unwrap().push(view.title().unwrap())
    });
    edit.title()?.set(&"Rolled back".into())?;
    assert_eq!(edited_view.title()?, "Rolled back");
    assert_eq!(created_view.title()?, "Created");
    trx.rollback();
    assert_eq!(edited_view.title()?, "Created");

    let trx = context.begin();
    created_view.edit(&trx)?.title()?.set(&"Committed".into())?;
    trx.commit().await?;
    assert_eq!(edited_view.title()?, "Committed");
    assert_eq!(created_view.title()?, "Committed");
    assert_eq!(*observed.lock().unwrap(), vec!["Rolled back", "Created", "Committed"]);

    let trx = context.begin();
    let rolled_back = trx.create(&Record { title: "Never created".into(), artist: "Artist".into() }).await?.read()?;
    trx.rollback();
    assert!(matches!(rolled_back.title(), Err(ankurah::property::PropertyAccessError::TransactionClosed)));
    assert!(matches!(
        Record::from_entity(rolled_back.entity()),
        Err(RetrievalError::PropertyAccessError(error)) if matches!(*error, ankurah::property::PropertyAccessError::TransactionClosed)
    ));
    // Handles to a rolled-back creation report no history or memberships, and fail rather than panic.
    assert!(rolled_back.entity().head().is_empty() && rolled_back.entity().memberships().is_empty());
    let _ = rolled_back.entity().to_string();
    // Nothing asked for this draft's id before the rollback; asking now derives it instead of panicking.
    let id = rolled_back.id();
    assert_eq!(rolled_back.id(), id);
    assert!(rolled_back.entity().head().is_empty());
    let trx = context.begin();
    let Err(RetrievalError::PropertyAccessError(error)) = rolled_back.edit(&trx) else {
        panic!("editing a rolled-back creation must fail")
    };
    assert!(matches!(*error, ankurah::property::PropertyAccessError::TransactionClosed));
    let trx = context.begin();
    let outlived = trx.create(&Record { title: "Also never created".into(), artist: "Artist".into() }).await?.into_core();
    trx.rollback();
    let Err(RetrievalError::PropertyAccessError(error)) = outlived.read() else { panic!("reading a rolled-back creation must fail") };
    assert!(matches!(*error, ankurah::property::PropertyAccessError::TransactionClosed));
    Ok(())
}
