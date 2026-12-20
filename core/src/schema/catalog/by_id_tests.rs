//! Tests for property and component lookups with missing, delayed or changing catalog rows.

use super::{SysModelRow, SysPropertyRow};
use crate::{
    context::Context,
    entity::{EntityProperty, EntityView},
    error::{MutationError, RetrievalError},
    node::Node,
    policy::{PermissiveAgent, DEFAULT_CONTEXT},
    test_utils::TestStorage,
    value::Value,
};
use ankurah_derive::{selection, Component};
use ankurah_proto::{ComponentId, EntityId, PropertyId, SystemComponent};
use std::{sync::Arc, time::Duration};

#[derive(Component, Debug)]
#[component(core_path = "crate", no_stream, no_ffi)]
struct Ledger {
    title: String,
}

#[tokio::test]
async fn definitions_and_queries_resolve_by_id_before_the_catalog_loads() -> anyhow::Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let storage = Arc::new(TestStorage::default());
        let (ledger, title, accounts) = {
            let seed = Node::new_durable(storage.clone(), PermissiveAgent::new());
            seed.wait_ready().await?;
            let trx = seed.context_async(DEFAULT_CONTEXT).await?.begin();
            let accounts = trx.create(&Ledger { title: "accounts".into() }).await?.id();
            trx.commit().await?;
            let (ledger, _) = seed.catalog.model_by_label("ledger")?.unwrap();
            let (title, _) = seed.catalog.property_by_name(&ledger, "title")?.unwrap();
            (ledger, title, accounts)
        };

        let mut releases = Vec::new();
        let mut entered = Vec::new();
        for table in [SystemComponent::Model, SystemComponent::Property] {
            let (enter, entering) = tokio::sync::oneshot::channel();
            let (release, released) = tokio::sync::oneshot::channel();
            storage.hold_fetch.lock().unwrap().insert(ComponentId::System(table), (enter, released));
            entered.push(entering);
            releases.push(release);
        }
        let node = Node::new_durable(storage.clone(), PermissiveAgent::new());
        futures::future::try_join_all(entered).await?;
        assert!(node.catalog.model_by_id(&ledger)?.is_none() && node.catalog.property_by_id(&title)?.is_none());

        let context = Context::new(node.clone(), DEFAULT_CONTEXT);
        let entity = context.get::<EntityView>(accounts).await?;
        // The membership row alone identifies the component's property.
        while node.catalog.membership(&ledger, &title)?.is_none() {
            tokio::task::yield_now().await;
        }
        let [mut group] = entity.properties_by_component()?.try_into().unwrap();
        assert_eq!(group.id, ComponentId::EntityId(ledger));
        assert!(group.definition.is_none());
        let [field] = group.properties.as_mut_slice() else { panic!("expected the title property") };
        assert_eq!(field.id, PropertyId::EntityId(title));
        assert_eq!(field.value, Some(Value::String("accounts".into())));
        assert!(field.definition.is_none());
        let trx = context.begin();
        assert!(matches!(entity.edit(&trx)?.get(field.id), Err(MutationError::MissingPropertyDefinition(id)) if id == field.id));
        assert_eq!(field.load_definition(&context).await?.unwrap().name()?, "title");
        assert_eq!(group.load_definition(&context).await?.unwrap().name()?, "Ledger");
        assert!(node.catalog.model_by_label("ledger")?.is_none());
        assert!(node.catalog.property_by_name(&ledger, "title")?.is_none());

        // A query can resolve the property by ID while the catalog queries are still blocked.
        let by_title = || selection!("{} = 'accounts'", PropertyId::EntityId(title)).and_member_of(group.id.into());
        assert_eq!(context.fetch::<EntityView>(by_title()).await?, [entity.clone()]);
        let query = context.query::<EntityView>(by_title())?;
        query.wait_initialized().await?;
        assert_eq!(query.ids(), [accounts]);
        assert!(node.catalog.property_by_id(&title)?.is_none());

        for release in releases {
            release.send(()).unwrap();
        }
        node.wait_ready().await?;
        let [loaded] = entity.properties_by_component()?.try_into().unwrap();
        assert_eq!(loaded, group);
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn names_follow_catalog_edits_while_values_keep_their_snapshot() -> anyhow::Result<()> {
    let node = Node::new_durable(Arc::new(TestStorage::default()), PermissiveAgent::new());
    node.wait_ready().await?;
    let context = node.context_async(DEFAULT_CONTEXT).await?;
    let trx = context.begin();
    let id = trx.create(&Ledger { title: "accounts".into() }).await?.id();
    trx.commit().await?;

    let entity = context.get::<EntityView>(id).await?;
    let [group] = entity.properties_by_component()?.try_into().unwrap();
    let [field] = entity.properties()?.try_into().unwrap();
    let component = group.definition.as_ref().unwrap().id();
    let property = field.definition.as_ref().unwrap().id();
    assert_eq!(group.name()?, "Ledger");
    assert_eq!(field.name()?, "title");

    let trx = node.privileged_context().begin();
    trx.get::<SysModelRow>(&component).await?.name()?.set(&"Book".into())?;
    trx.get::<SysPropertyRow>(&property).await?.name()?.set(&"heading".into())?;
    trx.get::<Ledger>(&id).await?.title()?.replace("updated")?;
    trx.commit().await?;

    assert_eq!(group.name()?, "Book");
    assert_eq!(field.name()?, "heading");
    assert_eq!(group.properties[0].name()?, "heading");
    assert_eq!(field.value, Some(Value::String("accounts".into())));
    assert_eq!(entity.property_value(&field.id)?, Some(Value::String("updated".into())));
    Ok(())
}

/// Preserve the distinction between a missing row and a row of the wrong kind.
#[tokio::test]
async fn lookup_by_id_preserves_retrieval_errors() -> anyhow::Result<()> {
    let node = Node::new_durable(Arc::new(TestStorage::default()), PermissiveAgent::new());
    node.wait_ready().await?;
    let context = node.context_async(DEFAULT_CONTEXT).await?;
    let ComponentId::EntityId(ledger) = context.resolve_model_id::<Ledger>().await? else { unreachable!("a registered component") };
    let nowhere = EntityId::from_bytes([7; 32]);

    // A query needs no definition. Explicit loads still distinguish missing rows from non-property rows.
    for property in [nowhere, ledger] {
        let by_property = selection!("{} = 'accounts'", PropertyId::EntityId(property));
        assert!(context.fetch::<EntityView>(by_property.clone()).await?.is_empty());
        assert!(context.query_wait::<EntityView>(by_property).await?.ids().is_empty());
    }

    let mut field = EntityProperty { id: PropertyId::EntityId(nowhere), definition: None, value: Some(Value::I64(42)) };
    let missing = field.load_definition(&context).await.unwrap_err();
    assert!(field.definition.is_none());
    assert_eq!(field.value, Some(Value::I64(42)));
    assert!(matches!(missing, RetrievalError::EntityNotFound(id) if id == nowhere), "{missing:?}");

    field.id = PropertyId::EntityId(ledger);
    let not_a_property = field.load_definition(&context).await.unwrap_err();
    assert!(
        matches!(
            not_a_property,
            RetrievalError::MissingComponent { entity_id, model_id: ComponentId::System(SystemComponent::Property) } if entity_id == ledger
        ),
        "{not_a_property:?}"
    );
    Ok(())
}
