mod common;
use common::*;

async fn catalog_definition_events(node: &Node<SledStorageEngine, PermissiveAgent>) -> anyhow::Result<Vec<proto::Attested<proto::Event>>> {
    let mut events = Vec::new();
    for model in [proto::SystemComponent::Model, proto::SystemComponent::Property, proto::SystemComponent::ModelProperty] {
        let selection = ankurah::ankql::ast::Selection {
            predicate: ankurah::ankql::ast::Predicate::MemberOf(proto::ComponentId::System(model)),
            order_by: None,
            limit: None,
        };
        for state in node.storage.fetch_states(&selection).await? {
            events.extend(node.storage.dump_entity_events(state.payload.entity_id).await?);
        }
    }
    Ok(events)
}

#[tokio::test]
async fn imported_definitions_bind_another_nodes_struct() -> anyhow::Result<()> {
    let a = durable_sled_setup().await?;
    let b = durable_sled_setup().await?;
    let album_model = a.context_async(DEFAULT_CONTEXT).await?.resolve_model_id::<Album>().await?;
    b.import_events(&catalog_definition_events(&a).await?).await?;
    assert_eq!(b.context_async(DEFAULT_CONTEXT).await?.resolve_model_id::<Album>().await?, album_model);
    Ok(())
}

#[tokio::test]
async fn import_preserves_intermediate_snapshots_and_does_not_recreate_them_on_duplicate_events() -> anyhow::Result<()> {
    use ankurah::HistoryConfig;
    use std::num::NonZeroU32;

    let a = durable_sled_setup().await?;
    let b = durable_sled_setup().await?;
    let ctx = a.context_async(DEFAULT_CONTEXT).await?;
    let trx = ctx.begin();
    let id = trx.create(&Record { title: "1".into(), artist: "artist".into() }).await?.id();
    let mut events = trx.commit_and_return_events().await?;
    let record = ctx.get::<Record>(id).await?;
    for generation in 2..=4 {
        let trx = ctx.begin();
        record.edit(&trx)?.title()?.set(&generation.to_string())?;
        events.extend(trx.commit_and_return_events().await?);
    }
    b.import_events(&catalog_definition_events(&a).await?).await?;
    b.set_history_config(HistoryConfig { snapshot_interval: NonZeroU32::new(2), skip_intervals: vec![NonZeroU32::new(2).unwrap()] });
    let batch: Vec<_> = events.into_iter().map(proto::Attested::from).collect();
    b.import_events(&batch).await?;
    let second = &batch[1].payload;
    let fourth = &batch[3].payload;
    let metadata = b.storage.get_events(vec![fourth.id()]).await?.remove(0).metadata;
    assert!(metadata.has_snapshot);
    assert_eq!(metadata.skip_links[0].event_id, second.id());
    assert_eq!(b.storage.get_snapshot(&second.id()).await?.unwrap().state.head, proto::Clock::singleton(second));

    b.storage.set_snapshot(fourth, None).await?;
    b.import_events(&batch[3..]).await?;
    let metadata = b.storage.get_events(vec![fourth.id()]).await?.remove(0).metadata;
    assert!(!metadata.has_snapshot);
    assert_eq!(metadata.skip_links[0].event_id, second.id());
    Ok(())
}
