use super::*;
use crate::{
    entity::state::EntityState,
    node::Node,
    policy::PermissiveAgent,
    storage::{StorageEngine, StorageTransaction},
    test_utils::TestStorage,
};
use ankurah_proto::{AuthorId, Clock, EntityState as StoredEntity, EventStructureError, State};
use futures::TryStreamExt;
use std::sync::Arc;

type TestNode = Node<TestStorage, PermissiveAgent>;

fn node() -> TestNode { Node::new_durable(Arc::new(TestStorage::default()), PermissiveAgent::new()) }

fn resident(node: &TestNode, id: EntityId, head: Clock) -> anyhow::Result<Entity> {
    let state = EntityState::empty();
    state.set_head(head);
    Ok(Entity::from_resident(node.entities.publish_new(id, &state)?.1))
}

fn update(parents: &[&Event]) -> Event {
    Event::update(parents[0].entity_id, Clock::from_events(parents.iter().copied()), AuthorId::Unknown, Default::default())
}

async fn store(storage: &TestStorage, events: &[&Event]) -> anyhow::Result<()> {
    let mut txn = storage.transaction();
    let events: Vec<_> = events.iter().map(|&event| Attested::opt(event.clone(), None)).collect();
    txn.add_events(&events).await?;
    txn.commit().await?.committed()?;
    Ok(())
}

#[tokio::test]
async fn uneven_branches_share_one_genesis() -> anyhow::Result<()> {
    let node = node();
    let genesis = Event::genesis(AuthorId::Unknown, Default::default());
    let left = update(&[&genesis]);
    let right = update(&[&genesis]);
    let tip = update(&[&left]);
    let merge = update(&[&tip, &right]);
    store(&node.storage, &[&genesis, &left, &right, &tip, &merge]).await?;
    let state = State { head: Clock::singleton(&merge), ..Default::default() };
    node.storage.set_state(Attested::opt(StoredEntity { entity_id: genesis.entity_id, state }, None));

    let mut history = EntityHistoryView::from_id(genesis.entity_id, &node.privileged_context()).await?.layers();
    assert_eq!(history.try_next().await?.unwrap().events(), [Attested::from(merge)]);
    assert_eq!(history.try_next().await?.unwrap().events(), [Attested::from(tip)]);
    let layer = history.try_next().await?.unwrap();
    assert_eq!(Clock::from_events(layer.events().iter().map(AsRef::as_ref)), Clock::from_events([&left, &right]));
    assert_eq!(history.try_next().await?.unwrap().events(), [Attested::from(genesis)]);
    assert!(history.try_next().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn stepping_back_past_a_merge_keeps_only_concurrent_tips() -> anyhow::Result<()> {
    let node = node();
    let genesis = Event::genesis(AuthorId::Unknown, Default::default());
    let shared = update(&[&genesis]);
    let other = update(&[&shared]);
    let left = update(&[&genesis]);
    let middle = update(&[&left]);
    let tip = update(&[&middle]);
    let merge = update(&[&tip, &shared]);
    store(&node.storage, &[&genesis, &shared, &other, &left, &middle, &tip, &merge]).await?;

    // The merge saw "shared" but not its concurrent continuation "other".
    let expected = Clock::from_events([&tip, &other]);
    let entity = resident(&node, genesis.entity_id, expected.clone())?;
    let history = entity.history(&node.privileged_context());
    let original = history.current().await?.unwrap();
    entity.resident()?.state.set_head(Clock::from_events([&merge, &other]));
    let head = history.current().await?.unwrap();
    let previous = head.previous().await?.unwrap();
    assert_eq!(previous.key(), original.key());
    assert_eq!(previous.get::<Entity>().await?.head(), expected);
    let branches = previous.branches().await?;
    assert_eq!(branches.len(), 2);
    assert_eq!(Clock::from_events(branches.iter().map(|branch| &branch.events()[0].payload)), expected);

    // An equally deep tip on an unrelated branch must leave "shared" visible.
    let separate = update(&[&genesis]);
    let unrelated = update(&[&separate]);
    store(&node.storage, &[&separate, &unrelated]).await?;
    entity.resident()?.state.set_head(Clock::from_events([&merge, &unrelated]));
    let previous = history.current().await?.unwrap().previous().await?.unwrap();
    assert_eq!(previous.key(), Clock::from_events([&tip, &shared, &unrelated]).entries());
    assert_eq!(previous.branches().await?.len(), 3);
    Ok(())
}

#[tokio::test]
async fn concurrent_merges_exclude_indirect_ancestors_on_both_sides() -> anyhow::Result<()> {
    let node = node();
    let genesis = Event::genesis(AuthorId::Unknown, Default::default());
    let a = update(&[&genesis]);
    let b = update(&[&genesis]);
    let left = update(&[&a]);
    let right = update(&[&b]);
    let x = update(&[&left]);
    let y = update(&[&right]);
    let first = update(&[&x, &b]);
    let second = update(&[&y, &a]);
    store(&node.storage, &[&genesis, &a, &b, &left, &right, &x, &y, &first, &second]).await?;
    let entity = resident(&node, genesis.entity_id, Clock::from_events([&first, &second]))?;
    let layers: Vec<_> = entity.history(&node.privileged_context()).layers().try_collect().await?;
    assert_eq!(layers.len(), 5);
    assert_eq!(layers[1].key(), Clock::from_events([&x, &y]).entries());
    assert_eq!(layers[1].branches().await?.len(), 2);
    for layer in layers.iter().rev() {
        assert_eq!(layer.key(), layer.get::<Entity>().await?.head().entries());
    }
    Ok(())
}

#[tokio::test]
async fn a_failed_walk_ends_but_its_last_layer_can_retry() -> anyhow::Result<()> {
    let node = node();
    let genesis = Event::genesis(AuthorId::Unknown, Default::default());
    let first = update(&[&genesis]);
    store(&node.storage, &[&first]).await?;
    let entity = resident(&node, genesis.entity_id, Clock::singleton(&first))?;
    let mut history = entity.history(&node.privileged_context()).layers();
    entity.resident()?.state.set_head(Clock::singleton(&update(&[&first])));

    let layer = history.try_next().await?.unwrap();
    assert_eq!(layer.events(), [Attested::from(first)]);
    assert!(matches!(history.try_next().await, Err(RetrievalError::EventNotFound(id)) if id == genesis.id()));
    assert!(history.next().await.is_none());
    store(&node.storage, &[&genesis]).await?;
    assert_eq!(layer.previous().await?.unwrap().events(), [Attested::from(genesis)]);
    Ok(())
}

#[tokio::test]
async fn walking_a_draft_does_not_assign_an_id_or_expose_a_rolled_back_creation() -> anyhow::Result<()> {
    use crate::entity::{LocalTrxEntity, RemoteTrxEntity};
    use std::sync::atomic::AtomicBool;

    let node = node();
    let context = node.privileged_context();
    let draft = LocalTrxEntity::new(AuthorId::Unknown, node.epoch(), Arc::new(AtomicBool::new(true)));
    let history = draft.read().history(&context);
    assert!(history.current().await?.is_none());
    assert!(draft.assigned_id().is_none());
    let genesis = draft.prepare_events()?.remove(0);
    assert!(history.current().await?.is_none());
    draft.rollback();
    assert!(history.current().await?.is_none());

    let fork = RemoteTrxEntity::new(&genesis.payload, node.epoch())?;
    assert!(fork.read().history(&context).current().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn context_reads_event_ids_across_entities_and_generations() -> anyhow::Result<()> {
    let node = node();
    let first = Event::genesis(AuthorId::Unknown, Default::default());
    let second = Event::genesis(AuthorId::Unknown, Default::default());
    let edit = update(&[&second]);
    store(&node.storage, &[&first, &second, &edit]).await?;
    let _resident = resident(&node, first.entity_id, Clock::singleton(&first))?;
    let state = State { head: Clock::singleton(&edit), ..Default::default() };
    node.storage.set_state(Attested::from(StoredEntity { entity_id: second.entity_id, state }));

    let context = node.privileged_context();
    let events = context.0.get_events(BTreeSet::from([first.id(), edit.id()])).await?;
    assert_eq!(events.len(), 2);
    assert_eq!(Clock::from_events(events.iter().map(|record| &record.event.payload)), Clock::from_events([&first, &edit]));
    Ok(())
}

#[tokio::test]
async fn history_checks_the_node_and_claimed_generation() -> anyhow::Result<()> {
    let owner = node();
    let other = node();
    let genesis = Event::genesis(AuthorId::Unknown, Default::default());
    store(&owner.storage, &[&genesis]).await?;
    let entity = resident(&owner, genesis.entity_id, Clock::new(vec![(2, genesis.id())])?)?;
    let mut foreign = entity.history(&other.privileged_context()).layers();
    assert!(matches!(
        foreign.try_next().await,
        Err(RetrievalError::MutationError(error)) if matches!(&*error, crate::error::MutationError::ForeignEntity)
    ));
    let mut history = entity.history(&owner.privileged_context()).layers();
    assert!(matches!(
        history.try_next().await,
        Err(RetrievalError::EventStructure(EventStructureError::GenerationMismatch { claimed: 2, known: 1, .. }))
    ));
    assert!(history.next().await.is_none());
    Ok(())
}

#[tokio::test]
async fn genesis_must_belong_to_the_entity_and_match_its_contents() -> anyhow::Result<()> {
    let node = node();
    let id = EntityId::from_bytes([1; 32]);
    let mut foreign = Event::genesis(AuthorId::Unknown, Default::default());
    let entity = resident(&node, id, Clock::singleton(&foreign))?;
    store(&node.storage, &[&foreign]).await?;
    let history = || entity.history(&node.privileged_context());
    assert!(matches!(history().genesis().await, Err(RetrievalError::EntityNotFound(id)) if id == foreign.entity_id));
    let _other = resident(&node, foreign.entity_id, Clock::singleton(&foreign))?;
    assert!(matches!(history().genesis().await, Err(RetrievalError::InvalidState(_))));

    foreign.entity_id = id;
    store(&node.storage, &[&foreign]).await?;
    assert!(matches!(history().genesis().await, Err(RetrievalError::EventStructure(EventStructureError::GenesisIdMismatch { .. }))));
    Ok(())
}

#[tokio::test]
async fn saturated_parents_follow_their_children() -> anyhow::Result<()> {
    let node = node();
    let id = EntityId::from_bytes([1; 32]);
    let missing = EventId::from_bytes([2; 32]);
    let parent = Event::update(id, Clock::new(vec![(u32::MAX - 1, missing.clone())])?, AuthorId::Unknown, Default::default());
    let child = update(&[&parent]);
    let tip = update(&[&child]);
    let sibling = update(&[&parent]);
    store(&node.storage, &[&parent, &child, &tip, &sibling]).await?;

    let entity = resident(&node, id, Clock::from_events([&tip, &sibling]))?;
    let mut history = entity.history(&node.privileged_context()).layers();
    // Every event here has the same generation. Only ancestry distinguishes the tips.
    let merge = update(&[&tip, &sibling]);
    let other = update(&[&sibling]);
    store(&node.storage, &[&merge, &other]).await?;
    entity.resident()?.state.set_head(Clock::from_events([&merge, &other]));
    let merged = entity.history(&node.privileged_context()).current().await?.unwrap();
    assert_eq!(merged.previous().await?.unwrap().key(), Clock::from_events([&tip, &other]).entries());

    assert_eq!(history.try_next().await?.unwrap().events(), [Attested::from(tip)]);
    let layer = history.try_next().await?.unwrap();
    assert_eq!(Clock::from_events(layer.events().iter().map(AsRef::as_ref)), Clock::from_events([&child, &sibling]));
    assert_eq!(history.try_next().await?.unwrap().events(), [Attested::from(parent)]);
    assert!(matches!(history.try_next().await, Err(RetrievalError::EventNotFound(id)) if id == missing));
    Ok(())
}

#[tokio::test]
async fn a_late_branch_changes_keys_only_until_the_shared_ancestor() -> anyhow::Result<()> {
    let node = node();
    let genesis = Event::genesis(AuthorId::Unknown, Default::default());
    let left = update(&[&genesis]);
    let tip = update(&[&left]);
    let right = update(&[&genesis]);
    store(&node.storage, &[&genesis, &left, &tip, &right]).await?;
    let entity = resident(&node, genesis.entity_id, Clock::singleton(&tip))?;
    let history = entity.history(&node.privileged_context());
    let before = history.layers();
    let captured = history.current();
    entity.resident()?.state.set_head(Clock::from_events([&tip, &right]));
    let old: Vec<_> = before.try_collect().await?;
    let new: Vec<_> = history.layers().try_collect().await?;

    assert_eq!(captured.await?.unwrap().key(), old[0].key());
    assert_eq!(history.current().await?.unwrap().key(), new[0].key());
    assert_eq!(old[0].events(), new[0].events());
    assert_ne!(old[0].key(), new[0].key());
    assert_ne!(old[1].key(), new[1].key());
    assert_eq!(old[2].key(), new[2].key());
    assert_eq!(old[0].get::<Entity>().await?.head(), Clock::singleton(&tip));
    assert_eq!(new[0].get::<Entity>().await?.head(), Clock::from_events([&tip, &right]));

    let branches = new[0].branches().await?;
    assert_eq!(branches.len(), 2);
    let short = branches.iter().find(|b| b.key() == Clock::singleton(&right).entries()).unwrap();
    assert_eq!(short.previous().await?.unwrap().key(), old[2].key());
    let long = branches.iter().find(|b| b.key() == old[0].key()).unwrap();
    assert_eq!(long.previous().await?.unwrap().key(), old[1].key());
    assert!(old[2].previous().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn snapshot_reads_retry_missing_history_without_exposing_a_partial_state() -> anyhow::Result<()> {
    let node = node();
    let genesis = Event::genesis(AuthorId::Unknown, Default::default());
    let edit = update(&[&genesis]);
    store(&node.storage, &[&edit]).await?;
    let entity = resident(&node, genesis.entity_id, Clock::singleton(&edit))?;
    let layer = entity.history(&node.privileged_context()).current().await?.unwrap();
    assert!(matches!(layer.get::<Entity>().await, Err(RetrievalError::EventNotFound(id)) if id == genesis.id()));
    store(&node.storage, &[&genesis]).await?;
    let (one, two) = tokio::try_join!(layer.get::<Entity>(), layer.get::<Entity>())?;
    assert_eq!(one, two);
    assert_eq!(one.head(), Clock::singleton(&edit));
    assert_ne!(&*one, &entity);
    Ok(())
}

#[tokio::test]
async fn keeping_a_layer_does_not_keep_the_entity_resident() -> anyhow::Result<()> {
    let node = node();
    let genesis = Event::genesis(AuthorId::Unknown, Default::default());
    let edit = update(&[&genesis]);
    store(&node.storage, &[&genesis, &edit]).await?;
    let id = genesis.entity_id;
    let state = State { head: Clock::singleton(&edit), ..Default::default() };
    node.storage.set_state(Attested::from(StoredEntity { entity_id: id, state }));

    let history = EntityHistoryView::from_id(id, &node.privileged_context()).await?;
    let layer = history.current().await?.unwrap();
    assert!(node.get_resident_entity(id).is_some());
    drop(history);
    assert!(node.get_resident_entity(id).is_none());

    let previous = layer.previous().await?.unwrap();
    assert_eq!(previous.get::<Entity>().await?.head(), Clock::singleton(&genesis));
    assert_eq!(layer.get::<Entity>().await?.head(), Clock::singleton(&edit));
    assert!(node.get_resident_entity(id).is_none());
    Ok(())
}
