//! Models whose definitions are minted. Each struct names the `.evpack` file beside this one
//! that states its model's definitions, takes its label and its ids from that file, and
//! installs them locally when first used, on durable and ephemeral nodes alike.

use ankurah::core::schema::{ComponentDescriptorExt, StructPropertyExt};
use ankurah::BaseComponent;
use std::{sync::Arc, time::Duration};

use ankurah::{
    core::{
        error::RetrievalError,
        schema::registration::RegistrationError,
        storage::{StorageEngine, StorageTransaction},
    },
    policy::DEFAULT_CONTEXT,
    Component, ComponentId, EntityId, Node, PermissiveAgent, PropertyId,
};
use ankurah_connector_local_process::LocalProcessConnection;
use ankurah_storage_sled::SledStorageEngine;

/// An album, by the definitions `evpack mint` made of it.
#[derive(Component, Debug)]
#[component(mint = "album.evpack")]
pub struct Album {
    #[active_type(LWW)]
    pub title: String,
    #[active_type(LWW)]
    pub year: Option<i64>,
}

/// The same IDs as album.evpack, with no events to install.
#[derive(Component, Debug)]
#[component(id = "e3YTvbpquBXOU666kNgI7Pi7046IrwUAD6J_Vg0iv6E")]
struct ExplicitAlbum {
    #[active_type(LWW)]
    #[property(id = "byCukwZmieht00N8okyxyYHi3EgOANci_YhIHHS1E70")]
    title: String,
}

/// The album as a struct declared it before it had a year: its mint is the first three
/// blocks of `album.evpack`.
#[derive(Component, Debug)]
#[component(mint = "album_before_year.evpack")]
pub struct AlbumBeforeYear {
    #[active_type(LWW)]
    pub title: String,
}

/// The album with a year of another type than `album.evpack` states, which is an `i64`.
#[derive(Component, Debug)]
#[component(mint = "album.evpack")]
pub struct AlbumWithATextYear {
    #[active_type(LWW)]
    pub title: String,
    #[active_type(LWW)]
    pub year: Option<String>,
}

type TestNode = Node<SledStorageEngine, PermissiveAgent>;

/// A durable node with its system root, whose catalog holds no definition.
async fn durable() -> anyhow::Result<TestNode> {
    let node = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), PermissiveAgent::new());
    node.system.create().await?;
    node.wait_ready().await?;
    Ok(node)
}

/// The model `album.evpack` defines: the entity its first header names.
fn minted_album() -> ComponentId {
    let header = include_str!("album.evpack").lines().next().unwrap();
    ComponentId::EntityId(EntityId::from_base64(header.trim_matches(['[', ']'])).unwrap())
}

#[tokio::test]
async fn explicit_ids_work_without_catalog_rows_or_epoch_bindings() -> anyhow::Result<()> {
    let node = durable().await?;
    let context = node.context_async(DEFAULT_CONTEXT).await?;
    let epoch = node.system.system_epoch().unwrap();
    let descriptor = ExplicitAlbum::descriptor();
    let title = &descriptor.properties[0];
    assert_eq!(descriptor.bind_local(&node.catalog, epoch)?, minted_album());
    assert_eq!(title.resolved_id(epoch)?, PropertyId::EntityId(Album::descriptor().properties[0].explicit_id.unwrap()));

    let transaction = context.begin();
    transaction.create(&ExplicitAlbum { title: "Blue".into() }).await?;
    transaction.commit().await?;
    let albums = context.fetch::<ExplicitAlbumView>("title = 'Blue'").await?;
    assert_eq!(albums.iter().map(|a| a.title().unwrap()).collect::<Vec<_>>(), ["Blue"]);
    assert_eq!(node.catalog.counts(), (0, 0, 0));
    assert!(descriptor.resolved.get(epoch).is_err());
    assert!(title.resolved.get(epoch).is_err());
    Ok(())
}

#[tokio::test]
async fn a_minted_model_binds_on_a_durable_node_that_never_held_its_definitions() -> anyhow::Result<()> {
    let node = durable().await?;
    let context = node.context_async(DEFAULT_CONTEXT).await?;
    assert_eq!(Album::descriptor().label, "example.album", "the struct takes its label from its mint");

    let transaction = context.begin();
    transaction.create(&Album { title: "Blue".to_owned(), year: Some(1971) }).await?;
    transaction.commit().await?;

    assert_eq!(context.resolve_model_id::<Album>().await?, minted_album());
    assert_eq!(node.catalog.counts(), (1, 2, 2), "the node holds the minted definitions and made none of its own");
    let albums = context.fetch::<AlbumView>("title = 'Blue'").await?;
    assert_eq!(albums.iter().map(|album| album.year().unwrap()).collect::<Vec<_>>(), [Some(1971)]);
    Ok(())
}

/// A struct's mint gains a property when the struct does. A node that imported the mint
/// before then holds the model without that property, and imports the rest when the struct
/// first binds there.
#[tokio::test]
async fn a_node_that_holds_an_earlier_mint_imports_what_the_mint_has_gained() -> anyhow::Result<()> {
    let node = durable().await?;
    let context = node.context_async(DEFAULT_CONTEXT).await?;
    assert_eq!(context.resolve_model_id::<AlbumBeforeYear>().await?, minted_album());
    assert_eq!(node.catalog.counts(), (1, 1, 1));

    assert_eq!(context.resolve_model_id::<Album>().await?, minted_album());
    assert_eq!(node.catalog.counts(), (1, 2, 2));
    Ok(())
}

/// A field's value type is known only once its type resolves, so the catalog, not the derive,
/// compares it with the property the mint defines, and refuses the struct at its first use.
#[tokio::test]
async fn a_struct_whose_field_is_another_type_than_its_mint_states_is_refused_at_its_first_use() -> anyhow::Result<()> {
    let node = durable().await?;
    let context = node.context_async(DEFAULT_CONTEXT).await?;
    let refused = context.resolve_model_id::<AlbumWithATextYear>().await.unwrap_err();
    assert!(
        matches!(&refused, RegistrationError::IncompatibleProperty { name, found_value_type, value_type, .. }
            if name == "year" && found_value_type == "i64" && value_type == "string"),
        "{refused}"
    );
    assert_eq!(node.catalog.counts(), (0, 0, 0), "a refused declaration must not install any catalog rows");
    let descriptor = AlbumWithATextYear::descriptor();
    let epoch = node.system.system_epoch().unwrap();
    assert_eq!(descriptor.component_id(epoch)?, minted_album());
    assert!(descriptor.properties.iter().all(|property| property.resolved_id(epoch).is_ok()));
    assert!(matches!(descriptor.bind_local(&node.catalog, epoch), Err(RetrievalError::UnboundDeclaration { .. })));
    let events: Vec<ankurah::proto::Event> = bincode::deserialize(descriptor.minted.unwrap())?;
    for event in events {
        assert!(matches!(node.storage.get_state(event.entity_id).await, Err(RetrievalError::EntityNotFound(_))));
        assert!(node.storage.dump_entity_events(event.entity_id).await?.is_empty(), "a refused declaration must not store its events");
    }

    assert_eq!(context.resolve_model_id::<Album>().await?, minted_album(), "the valid declaration can still install afterward");
    assert_eq!(node.catalog.counts(), (1, 2, 2));
    Ok(())
}

#[tokio::test]
async fn concurrent_first_uses_install_the_same_mint_once() -> anyhow::Result<()> {
    let node = durable().await?;
    let context = node.context_async(DEFAULT_CONTEXT).await?;
    let (first, second) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::try_join!(context.resolve_model_id::<Album>(), context.resolve_model_id::<Album>())
    })
    .await??;

    assert_eq!((first, second), (minted_album(), minted_album()));
    assert_eq!(node.catalog.counts(), (1, 2, 2));
    let events: Vec<ankurah::proto::Event> = bincode::deserialize(Album::descriptor().minted.unwrap())?;
    for event in events {
        assert_eq!(node.storage.dump_entity_events(event.entity_id).await?.len(), 1, "each definition retains only its minted genesis");
    }
    Ok(())
}

/// Event retrieval can cache a genesis without materializing the entity it creates.
#[tokio::test]
async fn cached_event_bytes_do_not_skip_installing_the_definitions() -> anyhow::Result<()> {
    let node = durable().await?;
    let events: Vec<ankurah::proto::Event> = bincode::deserialize(Album::descriptor().minted.unwrap())?;
    let events: Vec<_> = events.into_iter().map(ankurah::proto::Attested::from).collect();
    let mut transaction = node.storage.transaction();
    transaction.add_events(&events).await?;
    transaction.commit().await?.committed()?;
    assert_eq!(node.catalog.counts(), (0, 0, 0));
    for event in &events {
        assert_eq!(node.storage.dump_entity_events(event.payload.entity_id).await?.len(), 1);
        assert!(matches!(node.storage.get_state(event.payload.entity_id).await, Err(RetrievalError::EntityNotFound(_))));
    }

    let context = node.context_async(DEFAULT_CONTEXT).await?;
    assert_eq!(context.resolve_model_id::<Album>().await?, minted_album());
    assert_eq!(node.catalog.counts(), (1, 2, 2));
    for event in &events {
        node.storage.get_state(event.payload.entity_id).await?;
        assert_eq!(node.storage.dump_entity_events(event.payload.entity_id).await?.len(), 1);
    }
    Ok(())
}

#[tokio::test]
async fn local_catalog_resolution_cannot_bypass_installing_a_minted_descriptor() -> anyhow::Result<()> {
    let node = durable().await?;
    let descriptor = Album::descriptor();
    let events: Vec<ankurah::proto::Event> = bincode::deserialize(descriptor.minted.unwrap())?;
    let events: Vec<_> = events.into_iter().map(ankurah::proto::Attested::from).collect();
    node.import_events(&events).await?;
    assert_eq!(node.catalog.counts(), (1, 2, 2));
    let epoch = node.system.system_epoch().unwrap();

    assert!(matches!(descriptor.bind_local(&node.catalog, epoch), Err(RetrievalError::UnboundDeclaration { .. })));
    assert_eq!(descriptor.component_id(epoch)?, minted_album());
    assert!(descriptor.properties.iter().all(|property| property.resolved_id(epoch).is_ok()));

    let context = node.context_async(DEFAULT_CONTEXT).await?;
    assert_eq!(context.resolve_model_id::<Album>().await?, minted_album());
    assert_eq!(descriptor.bind_local(&node.catalog, epoch)?, minted_album());
    assert_eq!(node.catalog.counts(), (1, 2, 2));
    Ok(())
}

/// The connection establishes the system context. Neither the first mint nor its later
/// expansion needs the peer's catalog, and the expansion also works after disconnecting.
#[tokio::test]
async fn an_ephemeral_node_installs_and_extends_its_mint_locally_without_replicating_it() -> anyhow::Result<()> {
    let peer = durable().await?;
    let node = Node::new(Arc::new(SledStorageEngine::new_test()?), PermissiveAgent::new());
    let connection = LocalProcessConnection::new(&node, &peer).await?;
    node.system.wait_system_ready().await?;
    let context = node.context_async(DEFAULT_CONTEXT).await?;

    assert_eq!(tokio::time::timeout(Duration::from_secs(5), context.resolve_model_id::<AlbumBeforeYear>()).await??, minted_album());
    assert_eq!(node.catalog.counts(), (1, 1, 1));
    assert_eq!(peer.catalog.counts(), (0, 0, 0), "installing compiled definitions does not register them on a peer");

    drop(connection);
    assert!(node.get_durable_peers().is_empty());
    assert_eq!(tokio::time::timeout(Duration::from_secs(5), context.resolve_model_id::<Album>()).await??, minted_album());
    assert_eq!(node.catalog.counts(), (1, 2, 2));
    assert_eq!(peer.catalog.counts(), (0, 0, 0));
    Ok(())
}
