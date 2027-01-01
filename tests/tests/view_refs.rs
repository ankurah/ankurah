//! A reference getter returns a `ViewRef` that retrieves its target through the context its View was read through.
mod access_policy;

use access_policy::{Access, AccessAgent};
use ankurah::{error::RetrievalError, policy::AccessDenied, signals::Peek, Component, Context, EntityId, Mutable, Node, Ref, View};
use ankurah_storage_sled::SledStorageEngine;
use std::sync::Arc;

#[derive(Component, Debug, PartialEq)]
pub struct Artist {
    name: String,
}

#[derive(Component, Debug, PartialEq)]
#[component(mint = "view_refs_album.evpack")]
pub struct Album {
    name: String,
    artist: Ref<Artist>,
    previous: Option<Ref<Album>>,
}

/// The derive recognizes references by their written type, so behind an alias a reference reads as a plain value.
pub type ArtistRef = Ref<Artist>;

#[derive(Component, Debug)]
pub struct Credit {
    #[active_type(LWW)]
    artist: ArtistRef,
    #[component(ephemeral)]
    pub note: String,
}

async fn node() -> anyhow::Result<(Node<SledStorageEngine, AccessAgent>, AccessAgent)> {
    let agent = AccessAgent::default();
    let node = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), agent.clone());
    node.wait_ready().await?;
    Ok((node, agent))
}

/// Commit an artist and an album referring to it.
async fn album(context: &Context) -> anyhow::Result<(EntityId, EntityId)> {
    let trx = context.begin();
    let artist = trx.create(&Artist { name: "Muse".into() }).await?.id();
    let album = trx.create(&Album { name: "Absolution".into(), artist: artist.into(), previous: None }).await?.id();
    trx.commit().await?;
    Ok((artist, album))
}

#[tokio::test]
async fn every_context_originated_view_retrieves_references_through_that_context() -> anyhow::Result<()> {
    let (node, _) = node().await?;
    let ctx = node.context_async(Access::Full).await?;
    let (artist, album) = album(&ctx).await?;

    let read = ctx.get::<Album>(album).await?;
    let reference: ankurah::types::ViewRef<Artist, Context> = read.artist()?;
    assert_eq!(reference.id()?, artist);
    assert_eq!(reference.reference(), Ref::new(artist));
    assert_eq!(reference.await?.name()?, "Muse");
    assert!(read.previous()?.is_none(), "an absent optional reference starts no lookup");

    let trx = ctx.begin();
    let sequel = trx.create(&Album { name: "Black Holes".into(), artist: artist.into(), previous: Some(album.into()) }).await?;
    assert_eq!(sequel.read()?.previous()?.expect("names its predecessor").await?.name()?, "Absolution");
    let edited = trx.get::<Album>(&album).await?.read()?;
    let fetched = ctx.fetch::<Album>(format!("id = '{album}'")).await?.remove(0);
    let query = ctx.query_wait::<Album>(format!("id = '{album}'")).await?;
    let queried = query.peek().remove(0);
    let cast = read.cast::<AlbumView>()?;
    for view in [edited, fetched, queried, cast] {
        assert_eq!(view.artist()?.await?.name()?, "Muse");
    }
    Ok(())
}

#[tokio::test]
async fn awaiting_a_reference_uses_the_target_captured_before_an_edit() -> anyhow::Result<()> {
    let (node, _) = node().await?;
    let ctx = node.context_async(Access::Full).await?;
    let (original, album) = album(&ctx).await?;
    let trx = ctx.begin();
    let replacement = trx.create(&Artist { name: "Another artist".into() }).await?.id();
    let edit = trx.get::<Album>(&album).await?;
    let view = edit.read()?;
    let captured = view.artist()?;
    edit.artist()?.set(&replacement.into())?;
    trx.commit().await?;

    assert_eq!(captured.await?.id(), original);
    assert_eq!(view.artist()?.await?.id(), replacement);
    Ok(())
}

#[tokio::test]
async fn a_bare_entity_can_materialize_or_be_viewed_with_an_explicit_context() -> anyhow::Result<()> {
    let (node, _) = node().await?;
    let ctx = node.context_async(Access::Full).await?;
    let (artist, album) = album(&ctx).await?;
    let query = ctx.query_wait::<Album>("true").await?;
    let entity = (*query).resultset().by_id(&album).expect("the query matched the album");
    let snapshot = Album::from_entity(&entity)?;
    assert_eq!(snapshot, Album { name: "Absolution".into(), artist: artist.into(), previous: None });
    let view = entity.cast::<AlbumView>(&ctx)?;
    assert_eq!(view.to_model()?, snapshot);
    assert_eq!(view.artist()?.await?.id(), artist);
    Ok(())
}

#[tokio::test]
async fn materialization_preserves_view_only_fields_and_plain_aliased_references() -> anyhow::Result<()> {
    let (node, _) = node().await?;
    let ctx = node.context_async(Access::Full).await?;
    let (artist, _) = album(&ctx).await?;
    let trx = ctx.begin();
    let credit = trx.create(&Credit { artist: artist.into(), note: String::new() }).await?.id();
    trx.commit().await?;

    let mut view = ctx.get::<Credit>(credit).await?;
    view.note = "view only".into();
    assert_eq!(view.to_model()?.note, "view only");
    assert!(Credit::from_entity(view.entity())?.note.is_empty());
    let reference: Ref<Artist> = view.artist()?;
    assert_eq!(reference.get(&ctx).await?.name()?, "Muse");
    Ok(())
}

#[tokio::test]
async fn contexts_reading_one_cached_entity_keep_their_own_authority() -> anyhow::Result<()> {
    let (node, agent) = node().await?;
    let full = node.context_async(Access::Full).await?;
    let restricted = node.context_async(Access::Restricted).await?;
    let (artist, album) = album(&full).await?;
    agent.hide(artist);

    let restricted_album = restricted.get::<Album>(album).await?;
    let full_album = full.get::<Album>(album).await?;
    assert_eq!(restricted_album, full_album, "both read the same entity");
    let denied =
        |result: Result<ArtistView, RetrievalError>| matches!(result, Err(RetrievalError::AccessDenied(AccessDenied::ByPolicy(_))));
    assert!(denied(restricted_album.artist()?.await));
    assert_eq!(full_album.artist()?.await?.name()?, "Muse");
    assert!(denied(restricted_album.artist()?.await), "the full context's read must not lend its authority");
    assert!(denied(full_album.entity().cast::<AlbumView>(&restricted)?.artist()?.await));
    assert!(denied(restricted_album.cast::<AlbumView>()?.artist()?.await));
    assert_eq!(full_album.cast::<AlbumView>()?.artist()?.await?.name()?, "Muse");
    Ok(())
}

#[tokio::test]
async fn entity_references_keep_their_context_across_hops_and_casts() -> anyhow::Result<()> {
    use ankurah::{
        property::{PropertyAccessError, PropertyError},
        Entity, EntityView,
    };

    let (node, agent) = node().await?;
    let full = node.context_async(Access::Full).await?;
    let (artist, first) = album(&full).await?;
    let trx = full.begin();
    let second = trx.create(&Album { name: "Black Holes".into(), artist: artist.into(), previous: Some(first.into()) }).await?.id();
    trx.commit().await?;

    let view = full.get::<Entity>(second).await?;
    let fields = view.properties()?;
    let field = |name: &str| fields.iter().find(|p| p.name().unwrap() == name).unwrap().id;
    assert!(matches!(view.reference(&field("name")), Err(PropertyAccessError::Property(PropertyError::InvalidVariant { .. }))));
    let first_ref = view.reference(&field("previous"))?.unwrap();
    assert_eq!(first_ref.id()?, first);
    drop(full);
    let previous = first_ref.await?;
    assert!(previous.reference(&field("previous"))?.is_none());
    let target = previous.reference(&field("artist"))?.unwrap().await?;
    assert_eq!(target.id(), artist);
    assert_eq!(target.cast::<ArtistView>()?.name()?, "Muse");

    agent.hide(artist);
    let restricted = node.context_async(Access::Restricted).await?;
    let limited = restricted.get::<Album>(second).await?.cast::<EntityView>()?;
    let previous = limited.reference(&field("previous"))?.unwrap().await?;
    let reference = previous.reference(&field("artist"))?.unwrap();
    assert_eq!(reference.id()?, artist);
    assert!(matches!(reference.await, Err(RetrievalError::AccessDenied(_))));
    assert!(matches!(view.edit(&restricted.begin()), Err(RetrievalError::AccessDenied(_))));
    Ok(())
}
