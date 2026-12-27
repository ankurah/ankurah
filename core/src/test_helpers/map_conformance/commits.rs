//! How a transaction's map writes land with its commit, or not at all: with
//! its entity records, dropped, poisoned, or written part way; and a
//! transaction that makes no map call, which commits as it would if engines
//! kept no maps.

use std::pin::pin;
use std::task::Poll;

use ankurah_proto::Clock;

use super::fixtures::{commit, committed, entity, entries, everything, found, get, lock, only, poll_once, put, ranged};
use crate::error::{MutationError, RetrievalError};
use crate::storage::{CommittedEntityWrite, StorageCommitOutcome, StorageEngine, StorageTransaction};

/// A transaction's map writes land with its entity records when it commits,
/// all together, and a commit that conflicts on an entity lands nothing: not
/// its map writes, and not the records it holds for other entities.
pub async fn map_writes_land_with_the_transactions_entity_records_or_not_at_all<E: StorageEngine>(engine: &E) -> anyhow::Result<()> {
    let (state, event) = entity!(1);
    let id = state.payload.entity_id;

    let mut trx = engine.transaction();
    trx.add_events(std::slice::from_ref(&event)).await?;
    trx.set_state(&Clock::default(), &state).await?;
    trx.map_write(vec![put!("m", "a", 1), put!("n", "b", 2)]).await?;
    trx.commit().await?.committed()?;

    assert_eq!(engine.get_state(id).await?.payload, state.payload);
    assert_eq!(engine.get_events(vec![event.payload.id()]).await?.len(), 1);
    assert_eq!(found(committed(engine, get!("m", ["a"])).await?), [Some(1)]);
    assert_eq!(found(committed(engine, get!("n", ["b"])).await?), [Some(2)]);

    let (other, other_event) = entity!(2);
    let mut stale = engine.transaction();
    stale.add_events(std::slice::from_ref(&other_event)).await?;
    stale.set_state(&Clock::default(), &state).await?;
    stale.set_state(&Clock::default(), &other).await?;
    stale.map_write(vec![put!("m", "a", 10), put!("n", "c", 3)]).await?;
    assert!(matches!(stale.commit().await?, StorageCommitOutcome::Conflict { .. }), "the entity's head has moved");

    assert_eq!(engine.get_state(id).await?.payload, state.payload);
    assert!(matches!(engine.get_state(other.payload.entity_id).await, Err(RetrievalError::EntityNotFound(_))));
    assert!(engine.get_events(vec![other_event.payload.id()]).await?.is_empty());
    assert_eq!(found(committed(engine, get!("m", ["a"])).await?), [Some(1)]);
    assert_eq!(found(committed(engine, get!("n", ["b", "c"])).await?), [Some(2), None]);
    Ok(())
}

/// An interval due twice within a batch must see its own advancement.
/// Other intervals can still refer to a head in an earlier transaction.
pub async fn history_links_use_prior_commits_and_earlier_heads_in_the_same_batch<E: StorageEngine>(engine: &E) -> anyhow::Result<()> {
    use crate::storage::{HistoryAnchor, SkipLink};
    use ankurah_proto::{AuthorId, Event};
    use std::num::NonZeroU32;

    let (mut state, genesis) = entity!(1);
    let entity_id = state.payload.entity_id;
    let mut head = Clock::default();
    let mut events = vec![genesis];
    for generation in 2..=8 {
        let parent = Clock::singleton(&events.last().unwrap().payload);
        let event = Event::update(entity_id, parent, AuthorId::Unknown, Default::default());
        assert_eq!(event.generation(), generation);
        events.push(event.into());
    }
    let tip = |i: usize| SkipLink { event_id: events[i - 1].payload.id(), generation: i as u32 };
    for batch in events.chunks(4) {
        let mut tx = engine.transaction();
        tx.add_events(batch).await?;
        let mut anchors = Vec::new();
        for event in batch {
            state.payload.state.head = Clock::singleton(&event.payload);
            tx.set_state(&head, &state).await?;
            head = state.payload.state.head.clone();
            let generation = event.payload.generation();
            if generation % 2 == 0 {
                let intervals = [2, 4].into_iter().filter(|n| generation % n == 0).filter_map(NonZeroU32::new).collect();
                anchors.push(HistoryAnchor { entity_id, tip: tip(generation as usize), intervals });
            }
        }
        tx.record_skip_links(&anchors).await?;
        tx.commit().await?.committed()?;
    }
    for (i, expected) in [(2, vec![]), (4, vec![tip(2)]), (6, vec![tip(4)]), (8, vec![tip(6), tip(4)])] {
        let record = engine.get_events(vec![tip(i).event_id]).await?.remove(0);
        assert_eq!(record.metadata.skip_links, expected);
        assert!(!record.metadata.has_snapshot);
    }
    engine.delete_all().await?;
    let mut tx = engine.transaction();
    tx.add_events(&events).await?;
    tx.commit().await?.committed()?;
    assert!(engine.get_events(vec![tip(8).event_id]).await?[0].metadata.skip_links.is_empty());
    Ok(())
}

/// A snapshot, its marker, and unrelated values at the same key live in
/// distinct maps. A failed commit can never leave just half a snapshot.
pub async fn history_snapshots_commit_and_evict_with_their_markers<E: StorageEngine>(engine: &E) -> anyhow::Result<()> {
    use crate::storage::{MapId, MapRead, MapRows, MapWrite};

    let (state, event) = entity!(1);
    let id = event.payload.id();
    let key = id.as_bytes().to_vec();
    let map = MapId::new("application/history/snapshots");
    let mut trx = engine.transaction();
    trx.add_events(std::slice::from_ref(&event)).await?;
    trx.set_state(&Clock::default(), &state).await?;
    trx.map_write(vec![MapWrite::Put { map: map.clone(), key: key.clone(), value: vec![42] }]).await?;
    trx.set_snapshot(&event.payload, Some(&state.payload)).await?;
    trx.commit().await?.committed()?;

    let mut conflict = engine.transaction();
    conflict.set_state(&Clock::default(), &state).await?;
    conflict.set_snapshot(&event.payload, None).await?;
    assert!(matches!(conflict.commit().await?, StorageCommitOutcome::Conflict { .. }));
    let record = engine.get_events(vec![id.clone()]).await?.remove(0);
    assert_eq!(record.event, event);
    assert!(record.metadata.has_snapshot);
    assert!(record.metadata.skip_links.is_empty());
    assert_eq!(engine.get_snapshot(&id).await?.as_ref(), Some(&state.payload));

    engine.set_snapshot(&event.payload, None).await?;
    let record = engine.get_events(vec![id.clone()]).await?.remove(0);
    assert_eq!(record.event, event);
    assert!(!record.metadata.has_snapshot);
    assert!(engine.get_snapshot(&id).await?.is_none());
    assert_eq!(committed(engine, MapRead::Get { map, keys: vec![key] }).await?, MapRows::Got(vec![Some(vec![42])]));

    let (other, _) = entity!(2);
    assert!(engine.transaction().set_snapshot(&event.payload, Some(&other.payload)).await.is_err());
    engine.set_snapshot(&event.payload, Some(&state.payload)).await?;
    assert!(engine.get_events(vec![id.clone()]).await?[0].metadata.has_snapshot);
    assert_eq!(engine.get_snapshot(&id).await?, Some(state.payload));
    engine.delete_all().await?;
    assert!(engine.get_snapshot(&id).await?.is_none());
    Ok(())
}

/// A transaction sets its entity states before its first map call: one set
/// after it is refused at once.
pub async fn a_state_set_after_a_map_call_is_refused<E: StorageEngine>(engine: &E) -> anyhow::Result<()> {
    let (state, _) = entity!(1);

    let mut trx = engine.transaction();
    trx.map_read(vec![get!("m", ["a"])]).await?;

    let set = trx.set_state(&Clock::default(), &state).await;
    assert!(matches!(set, Err(MutationError::InvalidUpdate(_))), "{set:?}");
    Ok(())
}

/// A transaction dropped uncommitted lands none of its map writes, and its
/// locks go with it: the next transaction takes them and commits.
pub async fn a_dropped_transaction_lands_none_of_its_map_writes<E: StorageEngine>(engine: &E) -> anyhow::Result<()> {
    commit(engine, vec![put!("m", "a", 1)]).await?;

    let mut trx = engine.transaction();
    trx.map_lock_and_read(&[lock!("l")], vec![]).await?;
    trx.map_write(vec![put!("m", "a", 2), put!("m", "b", 2)]).await?;
    drop(trx);

    assert_eq!(found(committed(engine, get!("m", ["a", "b"])).await?), [Some(1), None]);

    let mut next = engine.transaction();
    assert_eq!(found(only(next.map_lock_and_read(&[lock!("l")], vec![get!("m", ["a"])]).await?)), [Some(1)]);
    next.map_write(vec![put!("m", "a", 3)]).await?;
    next.commit().await?.committed()?;

    assert_eq!(found(committed(engine, get!("m", ["a"])).await?), [Some(3)]);
    Ok(())
}

/// A poisoned transaction fails every later call, of its entity records or
/// its maps, and its commit, and lands nothing: neither its entity records
/// nor its map writes.
pub async fn a_poisoned_transaction_fails_every_later_call_and_its_commit<E: StorageEngine>(engine: &E) -> anyhow::Result<()> {
    let (state, _) = entity!(1);
    let (other, event) = entity!(2);

    let mut trx = engine.transaction();
    trx.set_state(&Clock::default(), &state).await?;
    trx.map_write(vec![put!("m", "a", 1)]).await?;
    trx.poison();

    assert!(matches!(trx.add_events(&[event]).await, Err(MutationError::TransactionFailed)));
    assert!(matches!(trx.set_state(&Clock::default(), &other).await, Err(MutationError::TransactionFailed)));
    assert!(matches!(trx.map_read(vec![get!("m", ["a"])]).await, Err(MutationError::TransactionFailed)));
    assert!(matches!(trx.map_lock_and_read(&[lock!("l")], vec![]).await, Err(MutationError::TransactionFailed)));
    assert!(matches!(trx.map_write(vec![put!("m", "b", 2)]).await, Err(MutationError::TransactionFailed)));
    assert!(matches!(trx.commit().await, Err(MutationError::TransactionFailed)));

    assert!(matches!(engine.get_state(state.payload.entity_id).await, Err(RetrievalError::EntityNotFound(_))));
    assert_eq!(ranged(committed(engine, everything!("m")).await?), entries![]);
    Ok(())
}

/// A map write dropped before it returns leaves its transaction unable to
/// commit, and lands nothing of it. A write that returns before it can be
/// dropped has finished, and lands with the commit.
pub async fn a_map_write_dropped_part_way_leaves_the_transaction_unable_to_commit<E: StorageEngine>(engine: &E) -> anyhow::Result<()> {
    let mut trx = engine.transaction();

    let finished = {
        let mut writing = pin!(trx.map_write(vec![put!("m", "a", 1), put!("m", "b", 2)]));
        match poll_once(writing.as_mut()) {
            Poll::Ready(result) => {
                result?;
                true
            }

            Poll::Pending => false,
        }
    };

    if finished {
        trx.commit().await?.committed()?;
        assert_eq!(ranged(committed(engine, everything!("m")).await?), entries!["a" => 1, "b" => 2]);
    } else {
        assert!(matches!(trx.commit().await, Err(MutationError::TransactionFailed)));
        assert_eq!(ranged(committed(engine, everything!("m")).await?), entries![]);
    }

    Ok(())
}

/// A transaction that makes no map call takes no lock and commits as it
/// would if engines kept no maps: it lands its records, and does so after a
/// `delete_all` that came before its commit too.
pub async fn a_transaction_that_touches_no_map_commits_as_without_maps<E: StorageEngine>(engine: &E) -> anyhow::Result<()> {
    let (state, event) = entity!(1);
    let id = state.payload.entity_id;

    let mut trx = engine.transaction();
    trx.add_events(std::slice::from_ref(&event)).await?;
    trx.set_state(&Clock::default(), &state).await?;
    let result = trx.commit().await?.committed()?;

    assert_eq!(result.entities, [CommittedEntityWrite { entity_id: id, canonical_changed: true }]);
    assert_eq!(engine.get_state(id).await?.payload, state.payload);
    assert_eq!(
        engine.get_attested_events(vec![event.payload.id()]).await?.into_iter().map(|event| event.payload).collect::<Vec<_>>(),
        [event.payload]
    );

    let (later, _) = entity!(2);
    let mut trx = engine.transaction();
    trx.set_state(&Clock::default(), &later).await?;

    engine.delete_all().await?;
    trx.commit().await?.committed()?;

    assert_eq!(engine.get_state(later.payload.entity_id).await?.payload, later.payload);
    Ok(())
}
