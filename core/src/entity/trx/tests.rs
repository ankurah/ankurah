use super::*;
use crate::{
    property::backend::LWWBackend, retrieval::LocalEventGetter, selection::filter::Filterable, test_utils::TestStorage, value::Value,
};
use ankurah_proto::{Attestation, AuthorId, ModelId, PropertyId};
use std::sync::atomic::AtomicBool;

/// A transaction creates an entity, takes its id, which mints the genesis, and then writes another property, so it
/// commits a genesis and an update. Policy sees the genesis beside the state the genesis left, and the update beside
/// the final state. Each event keeps the attestation its own judgment returned.
#[tokio::test]
async fn a_creation_edited_after_its_id_was_taken_is_judged_event_by_event() -> anyhow::Result<()> {
    let [title, artist] = [1, 2].map(|byte| PropertyId::EntityId(EntityId::from_bytes([byte; 32])));
    let creation = LocalTrxEntity::new(None, AuthorId::Unknown, SystemEpoch::allocate(), Arc::new(AtomicBool::new(true)));
    creation.add_membership(ModelId::EntityId(EntityId::from_bytes([3; 32])))?;
    let lww = creation.get_backend::<LWWBackend>()?;
    lww.set(title, Some(Value::String("title".into())));
    // Taking the id mints the genesis, so the next write goes into an update.
    creation.id();
    lww.set(artist, Some(Value::String("artist".into())));
    let events = creation.finalize_events()?;

    let mut shown = Vec::new();
    let getter = LocalEventGetter::new(Arc::new(TestStorage::default()), true);
    creation
        .check_events(&getter, |after, event| {
            shown.push((event.id(), after.head(), after.value(&title), after.value(&artist)));
            Ok(Some(Attestation(vec![shown.len() as u8])))
        })
        .await?;

    let [genesis, update] = [&events[0].payload, &events[1].payload];
    assert_eq!(
        shown,
        vec![
            (genesis.id(), Clock::singleton(genesis), Some(Value::String("title".into())), None),
            (update.id(), Clock::singleton(update), Some(Value::String("title".into())), Some(Value::String("artist".into()))),
        ]
    );

    let attested: Vec<Vec<Attestation>> = creation.events().iter().map(|event| event.attestations.to_vec()).collect();
    assert_eq!(attested, vec![vec![Attestation(vec![1])], vec![Attestation(vec![2])]]);
    Ok(())
}
