use super::*;
use crate::{
    entity::state::EntityState,
    node::Node,
    policy::PermissiveAgent,
    storage::{StorageEngine, StorageTransaction},
    test_utils::TestStorage,
};
use ankurah_proto::{AuthorId, Clock, EntityState as StoredEntity, EventStructureError, State};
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

    let mut history = EntityHistory::from_id(genesis.entity_id, &node.privileged_context()).await?;
    assert_eq!(history.next().await?.unwrap().events, [merge]);
    assert_eq!(history.next().await?.unwrap().events, [tip]);
    assert_eq!(Clock::from_events(&history.next().await?.unwrap().events), Clock::from_events([&left, &right]));
    assert_eq!(history.next().await?.unwrap().events, [genesis]);
    assert!(history.next().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn resident_history_snapshots_the_head_and_retries_missing_events() -> anyhow::Result<()> {
    let node = node();
    let genesis = Event::genesis(AuthorId::Unknown, Default::default());
    let first = update(&[&genesis]);
    store(&node.storage, &[&first]).await?;
    let entity = resident(&node, genesis.entity_id, Clock::singleton(&first))?;
    let mut history = entity.history(&node.privileged_context());
    entity.resident()?.state.set_head(Clock::singleton(&update(&[&first])));

    assert_eq!(history.next().await?.unwrap().events, [first]);
    assert!(matches!(history.next().await, Err(RetrievalError::EventNotFound(id)) if id == genesis.id()));
    store(&node.storage, &[&genesis]).await?;
    assert_eq!(history.genesis().await?, genesis);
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
    let mut history = entity.history(&node.privileged_context());
    assert_eq!(history.next().await?.unwrap().events, [tip]);
    assert_eq!(Clock::from_events(&history.next().await?.unwrap().events), Clock::from_events([&child, &sibling]));
    assert_eq!(history.next().await?.unwrap().events, [parent]);
    assert!(matches!(history.next().await, Err(RetrievalError::EventNotFound(id)) if id == missing));
    Ok(())
}
