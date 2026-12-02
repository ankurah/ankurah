//! Commits that storage refuses because it holds another head than the write expected.

use super::commit::{set, OwnerOnlyAgent};
use crate::node::handler::commit_transaction;
use crate::{
    entity::{Entity, LocalTrxEntity, RemoteTrxEntity},
    error::{MutationError, RetrievalError},
    node::Node,
    policy::{AccessDenied, DEFAULT_CONTEXT},
    property::backend::LWWBackend,
    retrieval::{LocalEventGetter, LocalStateGetter},
    selection::filter::Filterable,
    storage::{StorageEngine, StorageTransaction},
    test_utils::{store_ahead_of_resident, TestStorage},
    transaction::TransactionError,
    value::Value,
};
use ankurah_proto::{self as proto, Attested, AuthorId, Clock, EntityId, Event, Membership, ModelId, Operation, OperationSet, PropertyId};
use ankurah_signals::Subscribe;
use std::sync::Arc;

/// Two transactions carry the same creation, each expecting the entity to be absent, so storage refuses the second.
/// The resident already holds what storage holds, so the second's fork takes in the resident's head, and the write goes
/// through without changing what storage or the resident holds.
#[tokio::test]
async fn a_remote_transaction_recovers_when_storage_already_holds_its_event() -> anyhow::Result<()> {
    let storage = Arc::new(TestStorage::default());
    let node = Node::new_durable(storage.clone(), crate::policy::PermissiveAgent::new());
    node.system.create().await?;
    node.wait_ready().await?;
    let policy = crate::policy::ContextPolicy::from_credentials(&node.policy_agent, &DEFAULT_CONTEXT);
    let event: Attested<Event> = Event::genesis(
        node.system.root_id(),
        AuthorId::Unknown,
        OperationSet(vec![Operation::Membership(Membership::Add(ModelId::EntityId(EntityId::from_bytes([1; 32]))))]),
    )
    .into();
    let mut first = crate::transaction::remote::RemoteTransaction::new(&node, &policy);
    let mut second = crate::transaction::remote::RemoteTransaction::new(&node, &policy);
    first.add_event(&event).await?;
    second.add_event(&event).await?;
    first.commit().await?;
    let id = event.payload.entity_id;
    let stored = storage.get_state(id).await?;
    // A query that matched the creation would hold its resident, as this does.
    let getter = LocalEventGetter::new(storage.clone(), true);
    let resident = node.entities.get_or_retrieve(&LocalStateGetter::new(storage.clone()), &getter, &id).await?.expect("committed");

    second.commit().await?;

    assert_eq!(storage.refused_commits(), 1, "storage refused the second transaction's first write");
    assert_eq!(storage.get_state(id).await?, stored);
    assert_eq!(resident.to_state()?, stored.payload.state);
    Ok(())
}

/// A received commit carries two chained edits to one entity, and storage is ahead of the resident by another node's
/// update, so storage refuses the write once. Policy checks the complete write initially and again against the
/// updated resident after rebase, and the commit goes through.
#[tokio::test]
async fn a_received_commit_with_two_events_is_checked_as_one_write_after_rebase() -> anyhow::Result<()> {
    let fixture = AliceOwns::new().await?;
    let id = fixture.resident.id();
    let [title, artist] = [3, 4].map(|byte| PropertyId::EntityId(EntityId::from_bytes([byte; 32])));
    let original = fixture.resident.head();
    let theirs = Event::update(id, original.clone(), AuthorId::Unknown, OperationSet(vec![set(artist, "theirs")?]));
    let stored = store_ahead_of_resident(&fixture.storage, &fixture.resident, &[theirs]).await?;
    let first = Event::update(id, original.clone(), AuthorId::Unknown, OperationSet(vec![set(title, "first")?]));
    let second = Event::update(id, Clock::singleton(&first), AuthorId::Unknown, OperationSet(vec![set(title, "second")?]));

    commit_transaction(&fixture.node, &DEFAULT_CONTEXT, proto::TransactionId::new(), vec![first.into(), second.clone().into()]).await?;

    assert_eq!(fixture.storage.refused_commits(), 1, "storage refused the first write");
    assert_eq!(
        *fixture.agent.checked_owners.lock().unwrap(),
        vec![Some(Value::String("Alice".into())); 2],
        "the complete write is checked twice"
    );
    let befores = fixture.agent.checked_befores.lock().unwrap().clone();
    assert_eq!(befores, vec![Some(original), Some(stored.head.clone())]);
    assert_eq!(
        *fixture.agent.checked_afters.lock().unwrap(),
        vec![Clock::singleton(&second), fixture.resident.head()],
        "policy sees the final event both times, with upstream history incorporated on retry"
    );
    assert_eq!(fixture.resident.value(&title), Some(Value::String("second".into())));
    assert_eq!(fixture.resident.value(&artist), Some(Value::String("theirs".into())));
    assert_eq!(fixture.storage.get_state(id).await?.payload.state, fixture.resident.to_state()?);
    Ok(())
}

/// A durable node whose policy admits only Alice's writes, holding a resident entity that Alice owns.
struct AliceOwns {
    agent: OwnerOnlyAgent,
    storage: Arc<TestStorage>,
    node: Node<TestStorage, OwnerOnlyAgent>,
    resident: Entity,
}

impl AliceOwns {
    async fn new() -> anyhow::Result<Self> {
        let agent = OwnerOnlyAgent {
            owner: PropertyId::EntityId(EntityId::from_bytes([1; 32])),
            checked_owners: Arc::default(),
            checked_befores: Arc::default(),
            checked_afters: Arc::default(),
        };
        let storage = Arc::new(TestStorage::default());
        let node = Node::new_durable(storage.clone(), agent.clone());
        node.system.create().await?;
        node.wait_ready().await?;
        let resident = Self::import_resident(&node, agent.owner).await?;
        Ok(Self { agent, storage, node, resident })
    }

    /// Store a new entity that Alice owns, and hold it as a resident.
    async fn import_resident(node: &Node<TestStorage, OwnerOnlyAgent>, owner: PropertyId) -> anyhow::Result<Entity> {
        let model = ModelId::EntityId(EntityId::from_bytes([2; 32]));
        let genesis = Event::genesis(
            node.system.root_id(),
            AuthorId::Unknown,
            OperationSet(vec![Operation::Membership(Membership::Add(model)), set(owner, "Alice")?]),
        );
        // Imported with the node's own authority, as policy admits no write to an entity nobody owns yet.
        node.import_events(&[genesis.clone().into()]).await?;
        let getter = LocalEventGetter::new(node.storage.clone(), true);
        let states = LocalStateGetter::new(node.storage.clone());
        Ok(node.entities.get_or_retrieve(&states, &getter, &genesis.entity_id).await?.expect("imported"))
    }
}

/// Listen to the reactor for `ids` while the first value returned lives. The receiver gets each entity the reactor
/// is told of, with the number of events it is told.
fn hear(node: &Node<TestStorage, OwnerOnlyAgent>, ids: &[EntityId]) -> (impl Sized, std::sync::mpsc::Receiver<(EntityId, usize)>) {
    let subscription = node.reactor.subscribe();
    subscription.add_entity_subscriptions(ids.iter().copied());
    let (heard, receiver) = std::sync::mpsc::channel();
    let guard = subscription.subscribe(move |update: crate::reactor::ReactorUpdate| {
        for item in update.items {
            heard.send((item.entity.id(), item.events.len())).unwrap();
        }
    });
    ((subscription, guard), receiver)
}

/// A node behind storage commits its own edit, which policy allows against the resident, where Alice owns the
/// entity. Storage refuses the write, since it holds a state in which Bob owns it, so policy judges the edit again
/// against that state and denies it. The resident has taken in what storage holds all the same, and its readers have
/// heard of it.
#[tokio::test]
async fn a_nodes_own_edit_is_judged_again_after_storage_refuses_it() -> anyhow::Result<()> {
    let fixture = AliceOwns::new().await?;
    let id = fixture.resident.id();
    let transfer = Event::update(id, fixture.resident.head(), AuthorId::Unknown, OperationSet(vec![set(fixture.agent.owner, "Bob")?]));
    let stored = store_ahead_of_resident(&fixture.storage, &fixture.resident, &[transfer]).await?;
    let stored_events = fixture.storage.dump_entity_events(id).await?;
    let (_listening, heard) = hear(&fixture.node, &[id]);

    let trx = fixture.node.context(DEFAULT_CONTEXT)?.begin();
    let edit = trx.add_entity(LocalTrxEntity::edit(&fixture.resident, AuthorId::Unknown, trx.alive.clone())?);
    let title = PropertyId::EntityId(EntityId::from_bytes([3; 32]));
    edit.get_backend::<LWWBackend>()?.set(title, Some(Value::String("Alice's edit".into())));
    let error = trx.commit().await.expect_err("Bob owns the entity in storage");

    assert!(matches!(error, TransactionError::Mutation(MutationError::AccessDenied(AccessDenied::ByPolicy(_)))), "{error}");
    assert_eq!(*fixture.agent.checked_owners.lock().unwrap(), vec![Some(Value::String("Alice".into())), Some(Value::String("Bob".into()))]);
    assert_eq!(fixture.storage.get_state(id).await?.payload.state, stored);
    assert_eq!(fixture.storage.dump_entity_events(id).await?, stored_events);
    assert_eq!(fixture.resident.to_state()?, stored);
    assert_eq!(heard.try_iter().collect::<Vec<_>>(), vec![(id, 0)], "the reactor heard the resident take in what storage holds");
    Ok(())
}

/// A node behind storage receives a commit of an edit, which policy allows against the resident, where Alice owns the
/// entity. Storage refuses the write, since it holds a state in which Bob owns it, so policy judges the edit again
/// against that state and denies it. The resident has taken in what storage holds all the same, and its readers have
/// heard of it.
#[tokio::test]
async fn a_received_edit_is_judged_again_after_storage_refuses_it() -> anyhow::Result<()> {
    let fixture = AliceOwns::new().await?;
    let id = fixture.resident.id();
    let title = PropertyId::EntityId(EntityId::from_bytes([3; 32]));
    let edit = Event::update(id, fixture.resident.head(), AuthorId::Unknown, OperationSet(vec![set(title, "Alice's edit")?]));
    let transfer = Event::update(id, fixture.resident.head(), AuthorId::Unknown, OperationSet(vec![set(fixture.agent.owner, "Bob")?]));
    let stored = store_ahead_of_resident(&fixture.storage, &fixture.resident, &[transfer]).await?;
    let stored_events = fixture.storage.dump_entity_events(id).await?;
    let (_listening, heard) = hear(&fixture.node, &[id]);

    let received = commit_transaction(&fixture.node, &DEFAULT_CONTEXT, proto::TransactionId::new(), vec![edit.into()]).await;
    let error = received.expect_err("Bob owns the entity in storage");

    let denied = matches!(
        error.downcast_ref::<TransactionError>(),
        Some(TransactionError::Mutation(MutationError::AccessDenied(AccessDenied::ByPolicy(_))))
    );
    assert!(denied, "{error}");
    assert_eq!(*fixture.agent.checked_owners.lock().unwrap(), vec![Some(Value::String("Alice".into())), Some(Value::String("Bob".into()))]);
    assert_eq!(fixture.storage.get_state(id).await?.payload.state, stored);
    assert_eq!(fixture.storage.dump_entity_events(id).await?, stored_events);
    assert_eq!(fixture.resident.to_state()?, stored);
    assert_eq!(heard.try_iter().collect::<Vec<_>>(), vec![(id, 0)], "the reactor heard the resident take in what storage holds");
    Ok(())
}

/// While a commit's first write waits, a read loads what storage holds into the resident without telling the reactor.
/// Storage refuses the write, and policy denies the edit when it judges it again. The resident's readers have still
/// heard what storage holds.
async fn readers_hear_what_storage_holds_though_a_read_loaded_it_silently(received: bool) -> anyhow::Result<()> {
    let fixture = AliceOwns::new().await?;
    let id = fixture.resident.id();
    let title = PropertyId::EntityId(EntityId::from_bytes([3; 32]));
    let edit = Event::update(id, fixture.resident.head(), AuthorId::Unknown, OperationSet(vec![set(title, "Alice's edit")?]));
    let transfer = Event::update(id, fixture.resident.head(), AuthorId::Unknown, OperationSet(vec![set(fixture.agent.owner, "Bob")?]));
    let stored = store_ahead_of_resident(&fixture.storage, &fixture.resident, &[transfer]).await?;
    let (_listening, heard) = hear(&fixture.node, &[id]);
    let (entered, entered_rx) = tokio::sync::oneshot::channel();
    let (release, release_rx) = tokio::sync::oneshot::channel();
    *fixture.storage.hold_set_state.lock().unwrap() = Some((entered, release_rx));

    let commit = async {
        if received {
            commit_transaction(&fixture.node, &DEFAULT_CONTEXT, proto::TransactionId::new(), vec![edit.into()]).await.map(drop)
        } else {
            let trx = fixture.node.context(DEFAULT_CONTEXT)?.begin();
            let local = trx.add_entity(LocalTrxEntity::edit(&fixture.resident, AuthorId::Unknown, trx.alive.clone())?);
            local.get_backend::<LWWBackend>()?.set(title, Some(Value::String("Alice's edit".into())));
            Ok(trx.commit().await?)
        }
    };
    let read = async {
        entered_rx.await?;
        let getter = LocalEventGetter::new(fixture.storage.clone(), true);
        fixture.node.entities.with_state(&LocalStateGetter::new(fixture.storage.clone()), &getter, id, stored.clone()).await?;
        release.send(()).unwrap();
        anyhow::Ok(())
    };
    let (committed, read) = tokio::join!(commit, read);
    read?;
    committed.expect_err("Bob owns the entity in storage");

    assert_eq!(fixture.resident.to_state()?, stored);
    assert_eq!(heard.try_iter().collect::<Vec<_>>(), vec![(id, 0)], "the reactor heard what storage holds");
    Ok(())
}

#[tokio::test]
async fn readers_of_a_nodes_own_edit_hear_what_storage_holds_though_a_read_loaded_it_silently() -> anyhow::Result<()> {
    readers_hear_what_storage_holds_though_a_read_loaded_it_silently(false).await
}

#[tokio::test]
async fn readers_of_a_received_edit_hear_what_storage_holds_though_a_read_loaded_it_silently() -> anyhow::Result<()> {
    readers_hear_what_storage_holds_though_a_read_loaded_it_silently(true).await
}

/// One transaction edits two entities whose residents are both behind storage, and storage refuses the write. Policy
/// denies the first edit against what storage holds. The second resident has taken in what storage holds all the same,
/// and its readers have heard of it.
#[tokio::test]
async fn a_denied_edit_does_not_stop_another_resident_catching_up() -> anyhow::Result<()> {
    let fixture = AliceOwns::new().await?;
    let other = AliceOwns::import_resident(&fixture.node, fixture.agent.owner).await?;
    let [title, artist] = [3, 4].map(|byte| PropertyId::EntityId(EntityId::from_bytes([byte; 32])));
    let transfer = Event::update(
        fixture.resident.id(),
        fixture.resident.head(),
        AuthorId::Unknown,
        OperationSet(vec![set(fixture.agent.owner, "Bob")?]),
    );
    store_ahead_of_resident(&fixture.storage, &fixture.resident, &[transfer]).await?;
    let theirs = Event::update(other.id(), other.head(), AuthorId::Unknown, OperationSet(vec![set(artist, "theirs")?]));
    let stored = store_ahead_of_resident(&fixture.storage, &other, &[theirs]).await?;
    let (_listening, heard) = hear(&fixture.node, &[other.id()]);

    let trx = fixture.node.context(DEFAULT_CONTEXT)?.begin();
    for resident in [&fixture.resident, &other] {
        let edit = trx.add_entity(LocalTrxEntity::edit(resident, AuthorId::Unknown, trx.alive.clone())?);
        edit.get_backend::<LWWBackend>()?.set(title, Some(Value::String("mine".into())));
    }
    trx.commit().await.expect_err("Bob owns the first entity in storage");

    assert_eq!(other.to_state()?, stored);
    assert_eq!(heard.try_iter().collect::<Vec<_>>(), vec![(other.id(), 0)], "the reactor heard the second resident catch up");
    Ok(())
}

/// A node behind storage commits an edit that hands ownership to Bob, and another node sharing the storage stores
/// that same event first, so storage refuses this node's write. Judged against the stored state, where Bob owns the
/// entity, the edit would be denied; the head storage reports holds it already, so it is not judged again, and the
/// commit goes through.
#[tokio::test]
async fn an_event_of_ours_that_storage_already_holds_is_not_judged_again() -> anyhow::Result<()> {
    let fixture = AliceOwns::new().await?;
    let trx = fixture.node.context(DEFAULT_CONTEXT)?.begin();
    let handover = trx.add_entity(LocalTrxEntity::edit(&fixture.resident, AuthorId::Unknown, trx.alive.clone())?);
    handover.get_backend::<LWWBackend>()?.set(fixture.agent.owner, Some(Value::String("Bob".into())));
    handover.mint_event()?;
    let events = handover.data().events();
    let stored = store_ahead_of_resident(&fixture.storage, &fixture.resident, std::slice::from_ref(&events[0].payload)).await?;

    trx.commit().await?;

    assert_eq!(fixture.storage.refused_commits(), 1, "storage refused the first write");
    assert_eq!(*fixture.agent.checked_owners.lock().unwrap(), vec![Some(Value::String("Alice".into()))], "judged once");
    assert_eq!(fixture.storage.get_state(fixture.resident.id()).await?.payload.state, stored);
    assert_eq!(fixture.resident.value(&fixture.agent.owner), Some(Value::String("Bob".into())));
    Ok(())
}

/// A node behind storage commits an edit that hands ownership to Bob, and another node stores only the state whose
/// head is that edit, without the event itself, as a snapshot delivery does on an ephemeral node. The head storage
/// reports holds the edit, so it is not judged again, and the commit goes through.
#[tokio::test]
async fn an_event_under_the_head_storage_reports_is_not_judged_again_without_its_row() -> anyhow::Result<()> {
    let fixture = AliceOwns::new().await?;
    let trx = fixture.node.context(DEFAULT_CONTEXT)?.begin();
    let handover = trx.add_entity(LocalTrxEntity::edit(&fixture.resident, AuthorId::Unknown, trx.alive.clone())?);
    handover.get_backend::<LWWBackend>()?.set(fixture.agent.owner, Some(Value::String("Bob".into())));
    handover.mint_event()?;
    let events = handover.data().events();
    fixture.storage.set_state(Attested::from(handover.read().to_entity_state()?));

    trx.commit().await?;

    assert_eq!(fixture.storage.refused_commits(), 1, "storage refused the first write");
    assert_eq!(*fixture.agent.checked_owners.lock().unwrap(), vec![Some(Value::String("Alice".into()))], "judged once");
    assert_eq!(fixture.storage.get_events(vec![events[0].payload.id()]).await?.len(), 1, "the commit stored the handover");
    assert_eq!(fixture.resident.value(&fixture.agent.owner), Some(Value::String("Bob".into())));
    Ok(())
}

/// A node receives a commit of an edit, and another node stores only the state whose head is that edit, without the
/// event itself. The head storage reports holds the edit, so it is not judged again, and the commit goes through.
#[tokio::test]
async fn a_received_event_under_the_head_storage_reports_is_not_judged_again_without_its_row() -> anyhow::Result<()> {
    let fixture = AliceOwns::new().await?;
    let id = fixture.resident.id();
    let title = PropertyId::EntityId(EntityId::from_bytes([3; 32]));
    let edit = Event::update(id, fixture.resident.head(), AuthorId::Unknown, OperationSet(vec![set(title, "theirs")?]));
    let fork = RemoteTrxEntity::edit(&fixture.resident)?;
    let getter = LocalEventGetter::new(fixture.storage.clone(), true);
    fork.apply_events(&getter, &[edit.clone().into()]).await?;
    fixture.storage.set_state(Attested::from(proto::EntityState { entity_id: id, state: fork.to_state()? }));

    commit_transaction(&fixture.node, &DEFAULT_CONTEXT, proto::TransactionId::new(), vec![edit.clone().into()]).await?;

    assert_eq!(fixture.storage.refused_commits(), 1, "storage refused the first write");
    assert_eq!(*fixture.agent.checked_owners.lock().unwrap(), vec![Some(Value::String("Alice".into()))], "judged once");
    assert_eq!(fixture.storage.get_events(vec![edit.id()]).await?.len(), 1, "the commit stored the edit");
    assert_eq!(fixture.resident.value(&title), Some(Value::String("theirs".into())));
    Ok(())
}

/// A node behind storage commits Alice's edit. Storage holds a state in which Bob owns the entity and which lacks the
/// edit, and also holds the edit's event, as a history fetch can leave. The head storage reports lacks the edit, so it
/// is judged again, and denied.
#[tokio::test]
async fn a_stored_copy_of_our_event_outside_the_head_storage_reports_is_judged_again() -> anyhow::Result<()> {
    let fixture = AliceOwns::new().await?;
    let id = fixture.resident.id();
    let transfer = Event::update(id, fixture.resident.head(), AuthorId::Unknown, OperationSet(vec![set(fixture.agent.owner, "Bob")?]));
    let stored = store_ahead_of_resident(&fixture.storage, &fixture.resident, &[transfer]).await?;

    let trx = fixture.node.context(DEFAULT_CONTEXT)?.begin();
    let edit = trx.add_entity(LocalTrxEntity::edit(&fixture.resident, AuthorId::Unknown, trx.alive.clone())?);
    let title = PropertyId::EntityId(EntityId::from_bytes([3; 32]));
    edit.get_backend::<LWWBackend>()?.set(title, Some(Value::String("Alice's edit".into())));
    let mut fetched = fixture.storage.transaction();
    edit.mint_event()?;
    fetched.add_events(&edit.data().events()).await?;
    fetched.commit().await?;
    let error = trx.commit().await.expect_err("Bob owns the entity in storage");

    assert!(matches!(error, TransactionError::Mutation(MutationError::AccessDenied(AccessDenied::ByPolicy(_)))), "{error}");
    assert_eq!(*fixture.agent.checked_owners.lock().unwrap(), vec![Some(Value::String("Alice".into())), Some(Value::String("Bob".into()))]);
    assert_eq!(fixture.storage.get_state(id).await?.payload.state, stored);
    Ok(())
}

/// The node holds a resident, but storage has since lost the entity. Storage refuses the edit's write, and the commit
/// fails, since an entity the transaction forked must still be in storage.
#[tokio::test]
async fn an_edit_to_an_entity_storage_no_longer_holds_is_refused() -> anyhow::Result<()> {
    let fixture = AliceOwns::new().await?;
    let id = fixture.resident.id();
    fixture.storage.delete_all().await?;

    let trx = fixture.node.context(DEFAULT_CONTEXT)?.begin();
    let edit = trx.add_entity(LocalTrxEntity::edit(&fixture.resident, AuthorId::Unknown, trx.alive.clone())?);
    let title = PropertyId::EntityId(EntityId::from_bytes([3; 32]));
    edit.get_backend::<LWWBackend>()?.set(title, Some(Value::String("Alice's edit".into())));
    let error = trx.commit().await.expect_err("storage holds nothing for the entity");

    assert!(
        matches!(&error, TransactionError::Mutation(MutationError::RetrievalError(RetrievalError::EntityNotFound(missing))) if *missing == id),
        "{error}"
    );
    assert!(matches!(fixture.storage.get_state(id).await, Err(RetrievalError::EntityNotFound(_))));
    Ok(())
}

/// One transaction edits two entities, and storage is ahead of the resident for one of them. Storage refuses the write
/// once; only that resident takes in what storage holds, only that entity's event is judged again, and both edits
/// commit.
#[tokio::test]
async fn a_commit_across_two_entities_recovers_only_the_one_storage_refused() -> anyhow::Result<()> {
    let fixture = AliceOwns::new().await?;
    let other = AliceOwns::import_resident(&fixture.node, fixture.agent.owner).await?;
    let [title, artist] = [3, 4].map(|byte| PropertyId::EntityId(EntityId::from_bytes([byte; 32])));
    let theirs =
        Event::update(fixture.resident.id(), fixture.resident.head(), AuthorId::Unknown, OperationSet(vec![set(artist, "theirs")?]));
    store_ahead_of_resident(&fixture.storage, &fixture.resident, &[theirs]).await?;

    let trx = fixture.node.context(DEFAULT_CONTEXT)?.begin();
    for resident in [&other, &fixture.resident] {
        let edit = trx.add_entity(LocalTrxEntity::edit(resident, AuthorId::Unknown, trx.alive.clone())?);
        edit.get_backend::<LWWBackend>()?.set(title, Some(Value::String("mine".into())));
    }
    trx.commit().await?;

    assert_eq!(fixture.storage.refused_commits(), 1, "storage refused the first write");
    assert_eq!(fixture.agent.checked_owners.lock().unwrap().len(), 3, "each edit judged once, the refused entity's again");
    for resident in [&other, &fixture.resident] {
        assert_eq!(resident.value(&title), Some(Value::String("mine".into())));
        assert_eq!(fixture.storage.get_state(resident.id()).await?.payload.state, resident.to_state()?);
    }
    assert_eq!(fixture.resident.value(&artist), Some(Value::String("theirs".into())));
    Ok(())
}

/// Another node's update refuses a durable node's write, which goes through on the second attempt. A read loads the
/// committed state into the resident before the commit merges into it, telling the reactor nothing; the commit still
/// tells the reactor of its event, which no other path announced.
#[tokio::test]
async fn a_refused_local_commit_announces_its_event_though_a_read_loaded_it_first() -> anyhow::Result<()> {
    let fixture = AliceOwns::new().await?;
    let id = fixture.resident.id();
    let [title, artist] = [3, 4].map(|byte| PropertyId::EntityId(EntityId::from_bytes([byte; 32])));
    let theirs = Event::update(id, fixture.resident.head(), AuthorId::Unknown, OperationSet(vec![set(artist, "theirs")?]));
    store_ahead_of_resident(&fixture.storage, &fixture.resident, &[theirs]).await?;
    let subscription = fixture.node.reactor.subscribe();
    subscription.add_entity_subscriptions([id]);
    let (updates, heard) = std::sync::mpsc::channel();
    let _guard = subscription.subscribe(move |update| updates.send(update).unwrap());

    let trx = fixture.node.context(DEFAULT_CONTEXT)?.begin();
    let edit = trx.add_entity(LocalTrxEntity::edit(&fixture.resident, AuthorId::Unknown, trx.alive.clone())?);
    edit.get_backend::<LWWBackend>()?.set(title, Some(Value::String("mine".into())));
    edit.mint_event()?;
    let ours = edit.data().events();
    let (entered, entered_rx) = tokio::sync::oneshot::channel();
    let (release, release_rx) = tokio::sync::oneshot::channel();
    *fixture.storage.hold_after_commit.lock().unwrap() = Some((entered, release_rx));
    let read = async {
        entered_rx.await?;
        let committed = fixture.storage.get_state(id).await?.payload.state;
        let getter = LocalEventGetter::new(fixture.storage.clone(), true);
        fixture.node.entities.with_state(&LocalStateGetter::new(fixture.storage.clone()), &getter, id, committed).await?;
        release.send(()).unwrap();
        anyhow::Ok(())
    };
    let (committed, read) = tokio::join!(trx.commit(), read);
    committed?;
    read?;

    assert_eq!(fixture.storage.refused_commits(), 1, "storage refused the first write");
    let announced: Vec<_> =
        heard.try_iter().flat_map(|update| update.items).flat_map(|item| item.events).map(|event| event.payload.id()).collect();
    assert_eq!(announced, vec![ours[0].payload.id()]);
    Ok(())
}
