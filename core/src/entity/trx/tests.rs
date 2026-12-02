use super::*;
use crate::{
    property::backend::LWWBackend, retrieval::LocalEventGetter, selection::filter::Filterable, test_utils::TestStorage, value::Value,
};
use ankurah_proto::{AuthorId, ModelId, PropertyId};
use std::sync::atomic::AtomicBool;

/// Taking a creation's identity mints its current edits as genesis. Later mints append updates without changing that
/// identity, and a mint with no new edits leaves the retained events unchanged.
#[tokio::test]
async fn a_creation_can_mint_genesis_for_its_id_and_mint_later_edits_as_updates() -> anyhow::Result<()> {
    let [title, artist] = [1, 2].map(|byte| PropertyId::EntityId(EntityId::from_bytes([byte; 32])));
    let creation = LocalTrxEntity::new(None, AuthorId::Unknown, SystemEpoch::allocate(), Arc::new(AtomicBool::new(true)));
    let model = ModelId::EntityId(EntityId::from_bytes([3; 32]));
    creation.add_membership(model)?;
    let lww = creation.get_backend::<LWWBackend>()?;
    lww.set(title, Some(Value::String("title".into())));
    let id = creation.id();
    let first = creation.data().events();
    assert_eq!(first.len(), 1);
    assert!(first[0].payload.is_entity_create());
    assert_eq!(first[0].payload.entity_id, id);
    assert_eq!(creation.head(), Clock::singleton(&first[0].payload));

    lww.set(artist, Some(Value::String("artist".into())));
    creation.mint_event()?;
    let events = creation.data().events();
    let [genesis, update] = [&events[0].payload, &events[1].payload];
    assert_eq!(events.len(), 2);
    assert_eq!(events[0], first[0]);
    assert_eq!(update.parent, Clock::singleton(genesis));
    assert_eq!(update.entity_id, id);
    assert_eq!(creation.head(), Clock::singleton(update));
    assert_eq!(creation.id(), id);
    creation.mint_event()?;
    assert_eq!(creation.data().events(), events, "no edits means no extra event");

    // Replaying each payload verifies that the first mint included existing edits and drained them before the second.
    let getter = LocalEventGetter::new(Arc::new(TestStorage::default()), true);
    let received = RemoteTrxEntity::new(genesis, creation.system_epoch())?;
    received.apply_events(&getter, &events[..1]).await?;
    assert_eq!(received.read().value(&title), Some(Value::String("title".into())));
    assert_eq!(received.read().value(&artist), None);
    assert!(received.read().has_membership(&model));
    received.apply_events(&getter, &events[1..]).await?;
    assert_eq!(received.to_state()?, creation.to_state()?);
    Ok(())
}

struct History {
    events: Vec<Event>,
    reads: Mutex<Vec<EventId>>,
}

impl History {
    fn of(events: &[&Event]) -> Self { Self { events: events.iter().map(|event| (*event).clone()).collect(), reads: Mutex::default() } }
}

#[async_trait::async_trait]
impl GetEvents for History {
    async fn get_event(&self, id: &EventId) -> Result<Event, RetrievalError> {
        self.reads.lock().unwrap().push(id.clone());
        self.events.iter().find(|event| event.id() == *id).cloned().ok_or_else(|| RetrievalError::EventNotFound(id.clone()))
    }

    async fn event_stored(&self, id: &EventId) -> Result<bool, RetrievalError> { Ok(self.events.iter().any(|event| event.id() == *id)) }
}

/// These events carry no operations, so their heads completely describe the fixture states.
fn pending_write(base: Clock, head: Clock, events: &[&Event]) -> anyhow::Result<TrxEntity> {
    let state = crate::entity::state::EntityInnerState::from_state(&State { head, ..State::default() })?;
    let entity = TrxEntity::new(EntityState::new(state), SystemEpoch::allocate());
    *entity.base_head.lock().unwrap() = base;
    entity.events.lock().unwrap().extend(events.iter().map(|event| Attested::from((*event).clone())));
    Ok(entity)
}

#[tokio::test]
async fn an_event_named_by_a_sparse_base_needs_no_other_tip_payloads() -> anyhow::Result<()> {
    let genesis = Event::genesis(None, AuthorId::Unknown, ankurah_proto::OperationSet::default());
    let a = Event::update(genesis.entity_id, Clock::singleton(&genesis), AuthorId::Unknown, ankurah_proto::OperationSet::default());
    let b = Event::update(genesis.entity_id, Clock::singleton(&genesis), AuthorId::Unknown, ankurah_proto::OperationSet::default());
    let base = Clock::from_events([&a, &b]);
    let entity = pending_write(base.clone(), base.clone(), &[&a])?;
    let no_history = History::of(&[]);

    assert!(entity.events_since_base(&no_history).await?.is_empty());
    assert!(no_history.reads.lock().unwrap().is_empty(), "the other snapshot tip may have no stored event");
    assert_eq!(entity.events(), vec![Attested::from(a.clone())], "its payload is still retained for storage");

    for known in [1, 3] {
        *entity.base_head.lock().unwrap() = Clock::new([(known, a.id()), (b.generation(), b.id())])?;
        assert!(matches!(
            entity.events_since_base(&no_history).await,
            Err(MutationError::EventStructure(ankurah_proto::EventStructureError::GenerationMismatch {
                event, claimed: 2, known: k,
            })) if event == a.id() && k == known
        ));
    }
    assert!(no_history.reads.lock().unwrap().is_empty(), "contradictory tip annotations are already known");
    Ok(())
}

#[tokio::test]
async fn a_partial_rebase_announces_only_uncovered_events_once_and_retains_every_payload() -> anyhow::Result<()> {
    use ankurah_proto::OperationSet;
    let genesis = Event::genesis(None, AuthorId::Unknown, OperationSet::default());
    let covered = Event::update(genesis.entity_id, Clock::singleton(&genesis), AuthorId::Unknown, OperationSet::default());
    let accepted = Event::update(genesis.entity_id, Clock::singleton(&covered), AuthorId::Unknown, OperationSet::default());
    let pending = Event::update(genesis.entity_id, Clock::singleton(&covered), AuthorId::Unknown, OperationSet::default());
    let entity = pending_write(Clock::singleton(&accepted), Clock::from_events([&accepted, &pending]), &[&covered, &pending, &pending])?;
    let retained = entity.events();
    let history = History::of(&[&genesis, &covered, &accepted, &pending]);

    assert_eq!(entity.events_since_base(&history).await?, vec![Attested::from(pending.clone())]);
    assert_eq!(entity.events(), retained, "notification selection must not prune stored payloads");
    assert_eq!(entity.base_head(), Clock::singleton(&accepted));
    assert_eq!(entity.head(), Clock::from_events([&accepted, &pending]));
    Ok(())
}

#[tokio::test]
async fn saturated_generations_require_causal_membership_for_announcements() -> anyhow::Result<()> {
    use ankurah_proto::OperationSet;
    let id = EntityId::from_bytes([1; 32]);
    // Retain the event just below saturation so the breadth-first walk can establish the common prefix.
    let opaque = Clock::new([(u32::MAX - 2, EventId::from_bytes([2; 32]))])?;
    let prefix = Event::update(id, opaque, AuthorId::Unknown, OperationSet::default());
    let covered = Event::update(id, Clock::singleton(&prefix), AuthorId::Unknown, OperationSet::default());
    let accepted = Event::update(id, Clock::singleton(&covered), AuthorId::Unknown, OperationSet::default());
    let pending = Event::update(id, Clock::singleton(&covered), AuthorId::Unknown, OperationSet::default());
    assert_eq!([covered.generation(), accepted.generation(), pending.generation()], [u32::MAX; 3]);
    let entity = pending_write(Clock::singleton(&accepted), Clock::from_events([&accepted, &pending]), &[&covered, &pending])?;
    let history = History::of(&[&prefix, &covered, &accepted, &pending]);

    assert_eq!(entity.events_since_base(&history).await?, vec![Attested::from(pending)]);
    assert_eq!(entity.events().len(), 2);
    assert!(history.reads.lock().unwrap().contains(&accepted.id()), "equal generations alone do not establish membership");
    Ok(())
}
