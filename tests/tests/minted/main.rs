//! Models whose definitions are minted. Each struct names the `.evpack` file beside this one
//! that states its model's definitions, takes its label and its ids from that file, and
//! installs them locally when first used, on durable and ephemeral nodes alike.

use ankurah::core::schema::{ComponentDefinition, ComponentStructDescriptor};
use ankurah::BaseComponent;
use std::{sync::Arc, time::Duration};

use ankurah::{
    core::{
        error::RetrievalError,
        storage::{StorageEngine, StorageTransaction},
    },
    policy::DEFAULT_CONTEXT,
    Component, ComponentId, Context, EntityId, Node, PermissiveAgent,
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

/// The album as a struct declared it before it had a year: its mint is the first three
/// blocks of `album.evpack`.
#[derive(Component, Debug)]
#[component(mint = "album_before_year.evpack")]
pub struct AlbumBeforeYear {
    #[active_type(LWW)]
    pub title: String,
}

type TestNode = Node<SledStorageEngine, PermissiveAgent>;

/// A durable node whose catalog holds no definition.
async fn durable() -> anyhow::Result<TestNode> {
    let node = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), PermissiveAgent::new());
    node.wait_ready().await?;
    Ok(node)
}

/// The model `album.evpack` defines: the entity its first header names.
fn minted_album() -> ComponentId {
    let header = include_str!("album.evpack").lines().next().unwrap();
    ComponentId::EntityId(EntityId::from_base64(header.trim_matches(['[', ']'])).unwrap())
}

#[test]
fn a_minted_membership_exposes_its_id_before_installation() {
    use ankql::ast::{MembershipArgument, ParsedComponentRef};

    let album = Album.component_ref();
    assert!(matches!(album, ParsedComponentRef::Declaration(_)));
    assert_eq!(album.as_id(), Some(minted_album()));
}

#[tokio::test]
async fn a_membership_can_install_a_mint_without_projecting_its_component() -> anyhow::Result<()> {
    let node = durable().await?;
    let ctx = node.context_async(DEFAULT_CONTEXT).await?;
    let live = ctx.query_wait::<ankurah::Entity>(ankurah::selection!(memberof({Album}) ORDER BY title)).await?;
    assert_eq!(node.catalog.counts(), (1, 2, 2));
    let trx = ctx.begin();
    let album = trx.create(&Album { title: "Blue".to_owned(), year: None }).await?.id();
    trx.commit().await?;
    assert_eq!(live.ids(), [album]);
    Ok(())
}

#[tokio::test]
async fn local_only_can_discover_a_minted_component_before_connecting() -> anyhow::Result<()> {
    use ankurah::{selection, FetchArgs};

    let storage = Arc::new(SledStorageEngine::new_test()?);
    let id = {
        let seed = Node::new_durable(storage.clone(), PermissiveAgent::new());
        let trx = seed.context_async(DEFAULT_CONTEXT).await?.begin();
        let id = trx.create(&Album { title: "Blue".into(), year: None }).await?.id();
        trx.commit().await?;
        id
    };
    let node = Node::new(storage, PermissiveAgent::new());
    let context = Context::new(node.clone(), DEFAULT_CONTEXT);
    let fetch = context.fetch::<Album>(FetchArgs::local_only(selection!("true LIMIT 2")));
    let rows = tokio::time::timeout(Duration::from_secs(5), fetch).await??;
    assert_eq!(rows.iter().map(|row| row.id()).collect::<Vec<_>>(), [id]);
    assert_eq!(rows[0].title()?, "Blue");
    Ok(())
}

#[tokio::test]
async fn queries_with_known_ids_resolve_before_catalog_sync() -> anyhow::Result<()> {
    let node = Node::new(Arc::new(SledStorageEngine::new_test()?), PermissiveAgent::new());
    let context = Context::new(node.clone(), DEFAULT_CONTEXT);

    tokio::time::timeout(Duration::from_secs(5), context.query_wait::<Album>("title = 'Blue'")).await??;
    assert_eq!(node.catalog.counts(), (1, 2, 2));
    Ok(())
}

#[tokio::test]
async fn mixed_memberships_resolve_the_same_qualified_sort_key_in_either_order() -> anyhow::Result<()> {
    let node = durable().await?;
    let context = node.context_async(DEFAULT_CONTEXT).await?;
    let transaction = context.begin();
    transaction.create(&AlbumBeforeYear { title: "Blue".into() }).await?;
    transaction.commit().await?;
    let selection = "MEMBEROF(?) AND title = 'Blue' ORDER BY AlbumBeforeYear::title";
    assert_eq!(context.fetch::<ankurah::Entity>((selection, AlbumBeforeYear)).await?.len(), 1);

    let mixed = "MEMBEROF(?) AND MEMBEROF(?) ORDER BY AlbumBeforeYear::title";
    assert_eq!(context.fetch::<ankurah::Entity>((mixed, minted_album(), AlbumBeforeYear)).await?.len(), 1);
    assert_eq!(context.fetch::<ankurah::Entity>((mixed, AlbumBeforeYear, minted_album())).await?.len(), 1);

    Ok(())
}

fn mint_events(descriptor: &ComponentStructDescriptor) -> &'static [u8] {
    let ComponentDefinition::Minted { events, .. } = descriptor.definition else { unreachable!() };
    events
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
    let albums = context.fetch::<Album>("title = 'Blue'").await?;
    assert_eq!(albums.iter().map(|album| album.year().unwrap()).collect::<Vec<_>>(), [Some(1971)]);
    assert_eq!(albums[0].cast::<AlbumBeforeYearView>()?.title()?, "Blue");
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
    let events: Vec<ankurah::proto::Event> = bincode::deserialize(mint_events(Album::descriptor()))?;
    for event in events {
        assert_eq!(node.storage.dump_entity_events(event.entity_id).await?.len(), 1, "each definition retains only its minted genesis");
    }
    Ok(())
}

/// Event retrieval can cache a genesis without materializing the entity it creates.
#[tokio::test]
async fn cached_event_bytes_do_not_skip_installing_the_definitions() -> anyhow::Result<()> {
    let node = durable().await?;
    let events: Vec<ankurah::proto::Event> = bincode::deserialize(mint_events(Album::descriptor()))?;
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
    let events: Vec<ankurah::proto::Event> = bincode::deserialize(mint_events(descriptor))?;
    let events: Vec<_> = events.into_iter().map(ankurah::proto::Attested::from).collect();
    node.import_events(&events).await?;
    assert_eq!(node.catalog.counts(), (1, 2, 2));

    let context = node.context_async(DEFAULT_CONTEXT).await?;
    assert_eq!(context.resolve_model_id::<Album>().await?, minted_album());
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
