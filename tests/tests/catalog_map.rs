//! Catalog projection and resolution behavior.

mod common;
use ankurah::core::storage::StorageEngine;
use ankurah::{BaseComponent, PropertyId};
use common::*;
use std::{sync::Arc, time::Duration};

type TestNode = Node<SledStorageEngine, PermissiveAgent>;

async fn connected_pair(
) -> anyhow::Result<(TestNode, TestNode, LocalProcessConnection<SledStorageEngine, PermissiveAgent, SledStorageEngine, PermissiveAgent>)> {
    let server = durable_sled_setup().await?;
    let client = ephemeral_sled_setup().await?;
    let conn = LocalProcessConnection::new(&server, &client).await?;
    client.wait_ready().await?;
    Ok((server, client, conn))
}

async fn wait_resolve<SE>(node: &Node<SE, PermissiveAgent>, collection: &str, name: &str) -> Option<EntityId>
where SE: StorageEngine + Send + Sync + 'static {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(model) = node.catalog.model_id_for(collection).unwrap() {
            if let Some(PropertyId::EntityId(id)) = node.catalog.property_id(&model, name).unwrap() {
                return Some(id);
            }
        }
        if std::time::Instant::now() >= deadline {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn durable_map_resolves_after_installation() -> anyhow::Result<()> {
    let server = durable_sled_setup().await?;
    let ctx = server.context_async(DEFAULT_CONTEXT).await?;
    let model = ctx.resolve_model_id::<Album>().await?;
    let model_id = *model.as_entity_id().unwrap();
    let PropertyId::EntityId(property_id) = common::resolved_prop(Album::descriptor(), "name") else { unreachable!() };

    let resolved = wait_resolve(&server, "album", "name").await.expect("catalog should resolve album.name on the durable node");
    assert_eq!(resolved, property_id, "resolution lands on the minted property ID");

    let prop = server.catalog.property_by_id(&property_id).unwrap().expect("property def present");
    assert_eq!(prop.name, "name");
    assert_eq!(prop.backend, "yrs");
    assert_eq!(prop.value_type, "string");
    assert_eq!(prop.minted_for, Some(model_id));

    let (found_model_id, model) = server.catalog.model_by_label("album").unwrap().expect("model def present");
    assert_eq!(found_model_id, model_id);
    assert_eq!(model.name, "Album");

    let (_, membership) = server.catalog.membership(&model_id, &property_id).unwrap().expect("membership present");
    assert!(!membership.optional, "a required field's membership is not optional");

    Ok(())
}

#[tokio::test]
async fn durable_map_resolves_after_reconstruction() -> anyhow::Result<()> {
    let engine = Arc::new(SledStorageEngine::new_test()?);
    let model_id = {
        let node = Node::new_durable(engine.clone(), PermissiveAgent::new());
        node.wait_ready().await?;
        let model_id = node.context_async(DEFAULT_CONTEXT).await.unwrap().resolve_model_id::<Album>().await?;
        wait_resolve(&node, "album", "name").await.expect("catalog should resolve the installed model");
        model_id
    };

    let node = Node::new_durable(engine, PermissiveAgent::new());
    node.wait_ready().await?;

    assert_eq!(node.catalog.model_id_for("album").unwrap(), Some(model_id));
    assert!(node.catalog.property_id(&model_id, "name").unwrap().is_some());
    Ok(())
}

#[tokio::test]
async fn an_answered_ephemeral_carries_the_catalog_it_never_installed() -> anyhow::Result<()> {
    let server = durable_sled_setup().await?;
    server.wait_ready().await?;
    server.context_async(DEFAULT_CONTEXT).await.unwrap().resolve_model_id::<Album>().await?;
    let model = server.catalog.model_id_for("album").unwrap().expect("the durable installed album");

    let client = ephemeral_sled_setup().await?;
    let _conn = LocalProcessConnection::new(&server, &client).await?;
    client.wait_ready().await?;

    let property = wait_resolve(&client, "album", "name").await.expect("the catalog subscription delivers album.name");
    assert_eq!(client.catalog.model_id_for("album").unwrap(), Some(model));
    assert_eq!(PropertyId::EntityId(property), common::resolved_prop(Album::descriptor(), "name"));

    Ok(())
}

#[tokio::test]
async fn standing_query_membership_can_change_but_version_cannot_regress() -> anyhow::Result<()> {
    let (server, client, _connection) = connected_pair().await?;
    let query_id = proto::QueryId::new();
    let selection = ankql::ast::Selection { predicate: ankql::ast::Predicate::True, order_by: None, limit: None };
    let subscribe = |model: proto::SystemComponent, version| proto::NodeRequestBody::SubscribeQuery {
        query_id,
        selection: selection.clone().and_member_of(proto::ComponentId::System(model)),
        version,
        known_matches: Vec::new(),
    };

    assert!(matches!(
        client.request(server.id, &DEFAULT_CONTEXT, subscribe(proto::SystemComponent::Model, 2)).await?,
        proto::NodeResponseBody::QuerySubscribed { .. }
    ));
    let stale = client.request(server.id, &DEFAULT_CONTEXT, subscribe(proto::SystemComponent::Model, 1)).await?;
    assert!(matches!(stale, proto::NodeResponseBody::Error(message) if message.contains("stale subscription version")));
    let rebound = client.request(server.id, &DEFAULT_CONTEXT, subscribe(proto::SystemComponent::Property, 3)).await?;
    assert!(matches!(rebound, proto::NodeResponseBody::QuerySubscribed { .. }), "membership is part of the updatable predicate");
    let stale = client.request(server.id, &DEFAULT_CONTEXT, subscribe(proto::SystemComponent::Model, 2)).await?;
    assert!(matches!(stale, proto::NodeResponseBody::Error(message) if message.contains("stale subscription version")));
    Ok(())
}

#[tokio::test]
async fn catalog_projection_does_not_retain_node() -> anyhow::Result<()> {
    async fn assert_releases(weak: ankurah::core::node::WeakNode<SledStorageEngine, PermissiveAgent>, kind: &str) {
        tokio::time::timeout(Duration::from_secs(1), async {
            while weak.upgrade().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("dropping the last {kind} handle must free the node"));
    }

    let durable = durable_sled_setup().await?;
    durable.wait_ready().await?;
    let durable_weak = durable.weak();
    drop(durable);
    assert_releases(durable_weak, "durable").await;

    let ephemeral = ephemeral_sled_setup().await?;
    let ephemeral_weak = ephemeral.weak();
    drop(ephemeral);
    assert_releases(ephemeral_weak, "ephemeral").await;

    Ok(())
}

#[tokio::test]
async fn starting_durable_does_not_retain_catalog_manager() -> anyhow::Result<()> {
    let engine = Arc::new(SledStorageEngine::new_test()?);
    let node = Node::new_durable(engine.clone(), PermissiveAgent::new());

    let weak = node.weak();
    drop(node);
    tokio::time::timeout(Duration::from_secs(1), async {
        while weak.upgrade().is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("an uninitialized durable node must not be retained by catalog startup");
    tokio::time::timeout(Duration::from_secs(1), async {
        while Arc::strong_count(&engine) != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("pending catalog queries must release storage after the node drops");

    Ok(())
}
