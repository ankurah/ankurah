//! Exporting one Core entity's components into a stream, and saving one stream entity through a transaction.
mod access_policy;

use access_policy::{Access, AccessAgent};
use ankurah::core::schema::{ComponentDescriptorExt, StructPropertyExt};
use ankurah::core::stream::{bindings, ConversionError, StreamEntityExt};
use ankurah::stream::{Bindings, Error as StreamError, Graph, ReadEntity, Reader, SigningKey, Writer};
use ankurah::{error::MutationError, error::RetrievalError, BaseComponent, Component, EntityId, Mutable, Node, PropertyId, Ref};
use ankurah_storage_sled::SledStorageEngine;
use std::sync::Arc;

// Minted, so every catalog holds the identities a stream carries.
#[derive(Component, Debug, PartialEq)]
#[component(mint = "minted/stream_artist.evpack")]
pub struct Artist {
    pub name: String,
}

#[derive(Component, Debug, PartialEq)]
#[component(mint = "minted/stream_album.evpack")]
pub struct Album {
    pub name: String,
    pub artist: Ref<Artist>,
}

#[derive(Component, Debug, PartialEq)]
#[component(mint = "minted/stream_label.evpack")]
struct Label {
    pub text: String,
}

// These declarations get their IDs from the node that registers them.
#[derive(Component, Debug, PartialEq)]
struct LocalArtist {
    pub name: String,
}

#[derive(Component, Debug)]
struct LocalLabel {
    pub text: String,
}

#[derive(Component, Debug)]
struct LocalAlbum {
    pub artist: Ref<LocalArtist>,
}

async fn node() -> anyhow::Result<Node<SledStorageEngine, AccessAgent>> {
    let node = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), AccessAgent::default());
    node.system.create().await?;
    Ok(node)
}

fn signer() -> SigningKey { SigningKey::from_bytes(&[42; 32]) }
fn writer() -> Writer<Vec<u8>> { Writer::in_memory(&signer()) }

async fn read_all(stream: Writer<Vec<u8>>) -> anyhow::Result<Graph> {
    let bytes = stream.finish().await?;
    Ok(Reader::new(bytes.as_slice()).read_all().await?.0)
}

fn never<V>(_: &V) -> Result<(), ConversionError> { panic!("only an existing entity reaches the callback") }

async fn artist_with_label() -> anyhow::Result<ArtistView> {
    let ctx = node().await?.context_async(Access::Full).await?;
    let trx = ctx.begin();
    let artist = trx.create(&Artist { name: "Muse".into() }).await?;
    artist.add_components(Label { text: "Indie".into() }).await?;
    let id = artist.id();
    trx.commit().await?;
    Ok(ctx.get::<ArtistView>(id).await?)
}

#[tokio::test]
async fn stream_preserves_entity_id() -> anyhow::Result<()> {
    let artist = artist_with_label().await?;
    let stream = writer();
    let handle = stream.insert_entry_point(&artist).await?;
    assert_eq!(handle.entity_id(), Some(artist.id()));
    assert_eq!(read_all(stream).await?.entry_point()?.entity_id(), Some(artist.id()));
    Ok(())
}

#[tokio::test]
async fn inserting_a_view_omits_other_components() -> anyhow::Result<()> {
    let artist = artist_with_label().await?;
    let stream = writer();
    stream.insert_entry_point(&artist).await?;

    let exported = read_all(stream).await?.entry_point()?;
    assert!(exported.has::<Artist>()?);
    assert!(!exported.has::<Label>()?);
    Ok(())
}

#[tokio::test]
async fn inserting_a_tuple_keeps_one_entity() -> anyhow::Result<()> {
    let artist = artist_with_label().await?;
    let views = artist.cast::<(ArtistView, LabelView)>()?;
    let stream = writer();
    stream.insert_entry_point(&views).await?;

    let (artist, label) = read_all(stream).await?.entry_point()?.get::<(Artist, Label)>()?;
    assert_eq!(artist.name, "Muse");
    assert_eq!(label.text, "Indie");
    Ok(())
}

async fn album_and_artist() -> anyhow::Result<(ankurah::Context, AlbumView, ArtistView)> {
    let ctx = node().await?.context_async(Access::Full).await?;
    let trx = ctx.begin();
    let artist_id = trx.create(&Artist { name: "Muse".into() }).await?.id();
    let album_id = trx.create(&Album { name: "Absolution".into(), artist: artist_id.into() }).await?.id();
    trx.commit().await?;
    let album = ctx.get::<AlbumView>(album_id).await?;
    let artist = ctx.get::<ArtistView>(artist_id).await?;
    Ok((ctx, album, artist))
}

#[tokio::test]
async fn stream_preserves_refs_without_following_them() -> anyhow::Result<()> {
    let (_, album, artist) = album_and_artist().await?;
    let stream = writer();
    stream.insert_entry_point(&album).await?;

    let graph = read_all(stream).await?;
    assert_eq!(graph.entities().count(), 1);
    let exported = graph.entry_point()?.cast::<Album>()?;
    assert_eq!(exported.materialize()?, Album { name: "Absolution".into(), artist: artist.id().into() });
    Ok(())
}

#[tokio::test]
async fn ref_resolves_in_core_and_stream() -> anyhow::Result<()> {
    let (ctx, album, artist) = album_and_artist().await?;
    let stream = writer();
    stream.insert_entry_point(&album).await?;
    stream.insert(&artist).await?;

    let bytes = stream.finish().await?;
    let reader = Reader::new(bytes.as_slice());
    let album = reader.entry_point::<Album>().await?;
    assert_eq!(album.artist()?.await?.name()?, "Muse");
    let reference = album.materialize()?.artist;
    let core_artist: ArtistView = reference.get(&ctx).await?;
    let stream_artist: ArtistStreamView = reference.get(&reader).await?;
    assert_eq!(core_artist.id(), artist.id());
    assert_eq!(stream_artist.entity_id(), Some(artist.id()));
    Ok(())
}

#[tokio::test]
async fn a_view_tuple_must_share_one_entity_and_transaction_before_writing() -> anyhow::Result<()> {
    let node = node().await?;
    let ctx = node.context_async(Access::Full).await?;
    let setup = ctx.begin();
    let artist = setup.create(&Artist { name: "Muse".into() }).await?;
    artist.add_components(Label { text: "Indie".into() }).await?;
    let id = artist.id();
    let other = setup.create(&Label { text: "Other".into() }).await?.id();
    setup.commit().await?;

    let writer = writer();
    let artist = ctx.get::<ArtistView>(id).await?;
    let mixed = (artist.clone(), ctx.get::<LabelView>(other).await?);
    assert!(matches!(writer.insert_entry_point(&mixed).await, Err(ConversionError::MixedEntities)));

    let trx = ctx.begin();
    let pending = trx.get::<Label>(&id).await?.read()?;
    let other_trx = ctx.begin();
    let other_copy = other_trx.get::<Artist>(&id).await?.read()?;
    assert_eq!(other_copy.id(), pending.id());
    assert!(matches!(writer.insert(&(other_copy, pending)).await, Err(ConversionError::MixedEntities)));
    trx.rollback();
    other_trx.rollback();

    // Neither rejected insertion wrote an entity or consumed the entry point.
    let views = artist.cast::<(ArtistView, LabelView)>()?;
    writer.insert_entry_point(&views).await?;
    let graph = read_all(writer).await?;
    assert_eq!(graph.entities().count(), 1);
    let entry = graph.entry_point()?;
    assert_eq!(entry.entity_id(), Some(id));
    assert_eq!(entry.get::<Label>()?.text, "Indie");
    Ok(())
}

#[tokio::test]
async fn saving_an_anonymous_entity_creates_one_entity_with_every_selected_component() -> anyhow::Result<()> {
    let node = node().await?;
    let ctx = node.context_async(Access::Full).await?;
    let stream = writer();
    stream.insert_entry_point((Artist { name: "Muse".into() }, Label { text: "Indie".into() })).await?;
    let graph = read_all(stream).await?;

    let trx = ctx.begin();
    let (artist, label) = graph.entry_point()?.save_components::<(Artist, Label)>(&trx).await?;
    assert_eq!((artist.name()?, label.text()?), ("Muse".into(), "Indie".into()));
    let id = artist.id();
    assert_eq!(label.id(), id);
    assert!(matches!(ctx.get::<ArtistView>(id).await, Err(RetrievalError::EntityNotFound(_))), "save does not commit");
    trx.commit().await?;
    assert_eq!(ctx.get::<ArtistView>(id).await?.name()?, "Muse");
    assert_eq!(ctx.get::<LabelView>(id).await?.text()?, "Indie");
    Ok(())
}

#[tokio::test]
async fn saving_a_live_view_uses_its_latest_verified_values() -> anyhow::Result<()> {
    let node = node().await?;
    let ctx = node.context_async(Access::Full).await?;
    let stream = writer();
    let entry = stream.insert_entry_point(Artist { name: "Draft".into() }).await?;
    stream.sign_now().await?;
    entry.add_components(Artist { name: "Muse".into() }).await?;
    let bytes = stream.finish().await?;
    let reader = Reader::new(bytes.as_slice()).with_required_signer(&signer().verifying_key())?;
    let incoming = reader.entry_point::<Artist>().await?;
    assert_eq!(incoming.name()?, "Draft");
    while reader.events().next().await?.is_some() {}

    let trx = ctx.begin();
    let saved = incoming.save(&trx).await?;
    let id = saved.id();
    trx.commit().await?;
    assert_eq!(ctx.get::<ArtistView>(id).await?.name()?, "Muse");
    Ok(())
}

#[tokio::test]
async fn saving_an_existing_entity_leaves_incoming_values_to_the_callback() -> anyhow::Result<()> {
    let node = node().await?;
    let full = node.context_async(Access::Full).await?;
    let trx = full.begin();
    let id = trx.create(&Artist { name: "Muse".into() }).await?.id();
    trx.commit().await?;
    let stream = writer();
    stream.insert_entry_point((id, Artist { name: "Incoming".into() })).await?;
    let graph = read_all(stream).await?;
    let incoming = graph.entry_point()?;

    // Inspection needs only read permission, and nothing incoming is applied.
    let restricted = node.context_async(Access::Restricted).await?.begin();
    let artist = incoming.cast::<Artist>()?.save(&restricted).await?;
    assert_eq!(artist.id(), id);
    assert_eq!(artist.name()?, "Muse");

    // Applying a value is the callback's own edit in the caller's transaction.
    let trx = full.begin();
    let name = incoming.cast::<Artist>()?.name()?;
    incoming.save_with::<Artist>(&trx, |artist| Ok(artist.edit(&trx)?.name()?.replace(&name)?)).await?;
    assert_eq!(full.get::<ArtistView>(id).await?.name()?, "Muse", "save does not commit");
    trx.commit().await?;
    assert_eq!(full.get::<ArtistView>(id).await?.name()?, "Incoming");
    Ok(())
}

#[tokio::test]
async fn save_refuses_missing_entities_and_components_and_denied_creation() -> anyhow::Result<()> {
    let node = node().await?;
    let full = node.context_async(Access::Full).await?;
    let trx = full.begin();
    let existing = trx.create(&Artist { name: "Muse".into() }).await?.id();
    trx.commit().await?;

    let missing = EntityId::from_bytes([9; 32]);
    let stream = writer();
    stream.insert((missing, Artist { name: "Absent".into() })).await?;
    stream.insert((existing, (Artist { name: "Muse".into() }, Label { text: "Indie".into() }))).await?;
    let anonymous = stream.insert(Artist { name: "Anonymous".into() }).await?;
    let album = Album { name: "Unsaved".into(), artist: (&anonymous).into() };
    stream.insert_entry_point((Artist { name: "Half".into() }, album)).await?;
    let graph = read_all(stream).await?;
    let album = graph.entry_point()?.cast::<Album>()?;

    let trx = full.begin();
    let absent = graph.resolve(&Ref::<Artist>::new(missing))?.save_components::<Artist>(&trx).await;
    assert!(matches!(absent, Err(ConversionError::Retrieval(RetrievalError::EntityNotFound(id))) if id == missing));
    let unlabeled = graph.resolve(&Ref::<Artist>::new(existing))?.save_components::<(Artist, Label)>(&trx).await;
    assert!(matches!(unlabeled, Err(ConversionError::Retrieval(RetrievalError::MissingComponent { .. }))));
    trx.commit().await?;
    let restricted = node.context_async(Access::Restricted).await?.begin();
    let artist = album.artist()?.await?;
    let denied = artist.save(&restricted).await;
    assert!(matches!(denied, Err(ConversionError::Mutation(MutationError::AccessDenied(_)))));

    assert!(full.fetch::<AlbumView>("true").await?.is_empty(), "a refused creation stages nothing");
    assert_eq!(full.fetch::<ArtistView>("true").await?.len(), 1, "no identity was manufactured");
    assert!(full.get::<LabelView>(existing).await.is_err(), "no membership was added");
    Ok(())
}

#[tokio::test]
async fn save_keeps_the_slot_without_importing_its_target() -> anyhow::Result<()> {
    let node = node().await?;
    let ctx = node.context_async(Access::Full).await?;
    let stream = writer();
    let artist = stream.insert(Artist { name: "Muse".into() }).await?;
    stream.insert_entry_point(Album { name: "Absolution".into(), artist: artist.r() }).await?;
    let graph = read_all(stream).await?;
    let album = graph.entry_point()?.cast::<Album>()?;
    let target = album.artist()?.target();
    let trx = ctx.begin();
    let saved = album.save(&trx).await?;
    let id = saved.id();
    trx.commit().await?;

    let stored = ctx.get::<AlbumView>(id).await?;
    assert_eq!(stored.artist()?.target(), target);
    assert!(matches!(stored.artist()?.await, Err(RetrievalError::UnresolvedReference(t)) if t == target));
    assert_eq!(album.artist()?.await?.name()?, "Muse");
    assert!(ctx.fetch::<ArtistView>("true").await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn save_callbacks_edit_the_callers_pending_state_and_return_updated_views() -> anyhow::Result<()> {
    let node = node().await?;
    let ctx = node.context_async(Access::Full).await?;
    for pending_creation in [false, true] {
        let setup = ctx.begin();
        let id = setup.create(&Artist { name: "Original".into() }).await?.id();
        let trx = if pending_creation {
            setup
        } else {
            setup.commit().await?;
            ctx.begin()
        };
        let stream = writer();
        stream.insert_entry_point((id, Artist { name: "Incoming is ignored".into() })).await?;
        let graph = read_all(stream).await?;
        let incoming = graph.entry_point()?;
        let first = incoming
            .save_with::<Artist>(&trx, |artist| {
                assert_eq!(artist.name()?, "Original");
                Ok(artist.edit(&trx)?.name()?.replace("First edit")?)
            })
            .await?;
        assert_eq!(first.name()?, "First edit");
        let second = incoming
            .save_with::<Artist>(&trx, |artist| {
                assert_eq!(artist.name()?, "First edit");
                Ok(artist.edit(&trx)?.name()?.replace("Second edit")?)
            })
            .await?;
        assert_eq!(second.name()?, "Second edit");
        assert_eq!(first.name()?, "Second edit", "both returned Views follow the transaction");
        trx.commit().await?;
        assert_eq!(ctx.get::<ArtistView>(id).await?.name()?, "Second edit");
    }
    Ok(())
}

#[tokio::test]
async fn pending_views_cannot_be_edited_through_another_transaction() -> anyhow::Result<()> {
    let node = node().await?;
    let ctx = node.context_async(Access::Full).await?;
    let setup = ctx.begin();
    let id = setup.create(&Artist { name: "Original".into() }).await?.id();
    setup.commit().await?;
    let first = ctx.begin();
    let second = ctx.begin();
    let owned = first.get::<Artist>(&id).await?.read()?;
    let foreign = second.get::<Artist>(&id).await?.read()?;
    assert!(owned.edit(&first).is_ok());
    assert!(matches!(foreign.edit(&first), Err(RetrievalError::PropertyAccessError(error))
        if matches!(&*error, ankurah::property::PropertyAccessError::Uncommitted)));
    Ok(())
}

#[derive(Component)]
#[component(mint = "minted/stream_label.evpack", must_understand)]
pub struct RequiredLabel {
    pub text: String,
}

#[tokio::test]
async fn existing_save_checks_required_memberships_before_invoking_the_callback() -> anyhow::Result<()> {
    let node = node().await?;
    let ctx = node.context_async(Access::Full).await?;
    let setup = ctx.begin();
    let id = setup.create(&Artist { name: "Original".into() }).await?.id();
    setup.commit().await?;
    let stream = writer();
    stream.insert_entry_point((id, (Artist { name: "Incoming".into() }, RequiredLabel { text: "condition".into() }))).await?;
    let graph = read_all(stream).await?;
    let trx = ctx.begin();
    assert!(matches!(
        graph.entry_point()?.save_with::<Artist>(&trx, never).await,
        Err(ConversionError::Stream(StreamError::NotUnderstood(_)))
    ));
    trx.commit().await?;
    assert_eq!(ctx.get::<ArtistView>(id).await?.name()?, "Original");
    Ok(())
}

#[tokio::test]
async fn duplicate_component_selection_does_not_initialize_text_twice_or_stage_an_entity() -> anyhow::Result<()> {
    let node = node().await?;
    let ctx = node.context_async(Access::Full).await?;
    let stream = writer();
    stream.insert_entry_point(Artist { name: "Muse".into() }).await?;
    let graph = read_all(stream).await?;
    let trx = ctx.begin();
    let unrelated = trx.create(&Label { text: "Keep this".into() }).await?.id();
    assert!(matches!(
        graph.entry_point()?.save_components::<(Artist, Artist)>(&trx).await,
        Err(ConversionError::Mutation(MutationError::DuplicateComponent(_)))
    ));
    trx.commit().await?;
    assert_eq!(ctx.get::<LabelView>(unrelated).await?.text()?, "Keep this");
    assert!(ctx.fetch::<ArtistView>("true").await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn inserting_a_view_uses_the_source_nodes_ids_even_after_registration_elsewhere() -> anyhow::Result<()> {
    let first = node().await?;
    let second = node().await?;
    let ctx = first.context_async(Access::Full).await?;
    let other = second.context_async(Access::Full).await?;
    let trx = ctx.begin();
    let id = trx.create(&LocalArtist { name: "Muse".into() }).await?.id();
    trx.commit().await?;
    let artist = ctx.get::<LocalArtistView>(id).await?;
    let epoch = artist.system_epoch();
    let descriptor = LocalArtist::descriptor();
    let model = descriptor.component_id(epoch)?;
    let field = descriptor.properties[0].resolved_id(epoch)?;
    let first_ids = bindings::<(LocalArtist,)>(&ctx).await?;
    let second_ids = bindings::<(LocalArtist,)>(&other).await?;
    assert_ne!(model, other.resolve_model_id::<LocalArtist>().await?);

    let stream = writer();
    let handle = stream.insert(&artist).await?;
    stream.set_entry_point(&handle).await?;
    handle.add_components(LocalArtist { name: "Radiohead".into() }).await?;
    let bytes = stream.finish().await?;

    // Inspect the wire identities without supplying any local schema.
    let (raw, _) = Reader::new(bytes.as_slice()).read_all().await?;
    let entry = raw.entry_point()?;
    let component = entry.with_entity(|entity| entity.components().next().unwrap());
    assert_eq!(Some(&component.id), model.as_entity_id());
    assert_eq!(PropertyId::EntityId(*component.properties.keys().next().unwrap()), field);
    assert!(matches!(entry.get::<(LocalArtist,)>(), Err(StreamError::Unbound(_))));

    let (graph, _) = Reader::new(bytes.as_slice()).with_bindings(first_ids)?.read_all().await?;
    let entry = graph.entry_point()?;
    assert!(entry.has::<LocalArtist>()?);
    assert_eq!(entry.get::<(LocalArtist,)>()?.0.name, "Radiohead");
    let wrong = Reader::new(bytes.as_slice()).with_bindings(second_ids.clone())?;
    assert!(matches!(wrong.entry_point::<LocalArtist>().await, Err(StreamError::MissingComponent(_))));

    let conflicting = writer().with_bindings(second_ids)?;
    assert!(matches!(conflicting.insert(&artist).await, Err(ConversionError::Stream(StreamError::Invalid(_)))));
    conflicting.insert_entry_point((id, LocalArtist { name: "Other".into() })).await?;
    Ok(())
}

#[tokio::test]
async fn a_view_tuple_carries_the_bindings_of_every_component() -> anyhow::Result<()> {
    let node = node().await?;
    let ctx = node.context_async(Access::Full).await?;
    let trx = ctx.begin();
    let artist = trx.create(&LocalArtist { name: "Muse".into() }).await?;
    artist.add_components(LocalLabel { text: "Indie".into() }).await?;
    let id = artist.id();
    trx.commit().await?;

    let artist = ctx.get::<LocalArtistView>(id).await?;
    let views = artist.cast::<(LocalArtistView, LocalLabelView)>()?;
    let writer = writer();
    writer.insert_entry_point(&views).await?;
    let bytes = writer.finish().await?;
    let ids = bindings::<(LocalArtist, LocalLabel)>(&ctx).await?;
    let (graph, _) = Reader::new(bytes.as_slice()).with_bindings(ids)?.read_all().await?;
    let entry = graph.entry_point()?;
    assert_eq!(entry.entity_id(), Some(id));
    let (artist, label) = entry.get::<(LocalArtist, LocalLabel)>()?;
    assert_eq!(artist.name, "Muse");
    assert_eq!(label.text, "Indie");
    Ok(())
}

#[tokio::test]
async fn registered_components_support_live_traversal_and_save() -> anyhow::Result<()> {
    let node = node().await?;
    let ctx = node.context_async(Access::Full).await?;
    let ids = bindings::<(LocalArtist, LocalAlbum)>(&ctx).await?;
    let stream = writer().with_bindings(ids.clone())?;
    let artist = stream.insert(LocalArtist { name: "Muse".into() }).await?;
    stream.insert_entry_point(LocalAlbum { artist: artist.r() }).await?;
    artist.add_components(LocalArtist { name: "Radiohead".into() }).await?;
    let bytes = stream.finish().await?;

    let reader = Reader::new(bytes.as_slice()).with_bindings(ids)?;
    let album = reader.entry_point::<LocalAlbum>().await?;
    let artist = album.artist()?.await?;
    assert_eq!(artist.name()?, "Muse");
    while reader.events().next().await?.is_some() {}
    assert_eq!(artist.materialize()?.name, "Radiohead");
    assert_eq!(album.materialize()?.artist.get(&reader).await?.name()?, "Radiohead");

    let trx = ctx.begin();
    let saved = artist.save_with::<LocalArtist>(&trx, never).await?;
    trx.commit().await?;
    assert_eq!(ctx.get::<LocalArtistView>(saved.id()).await?.name()?, "Radiohead");
    Ok(())
}

#[tokio::test]
async fn inserting_core_and_reader_views_preserves_ids_and_registered_references() -> anyhow::Result<()> {
    let node = node().await?;
    let ctx = node.context_async(Access::Full).await?;
    let trx = ctx.begin();
    let artist_id = trx.create(&LocalArtist { name: "Muse".into() }).await?.id();
    let album_id = trx.create(&LocalAlbum { artist: artist_id.into() }).await?.id();
    trx.commit().await?;
    let artist = ctx.get::<LocalArtistView>(artist_id).await?;
    let album = ctx.get::<LocalAlbumView>(album_id).await?;
    let source = writer();
    source.insert(&artist).await?;
    source.insert_entry_point(&album).await?;
    let bytes = source.finish().await?;

    let ids = bindings::<(LocalArtist, LocalAlbum)>(&ctx).await?;
    let reader = Reader::new(bytes.as_slice()).with_bindings(ids.clone())?;
    let album = reader.entry_point::<LocalAlbum>().await?;
    let artist = album.artist()?.await?;
    let relay = writer();
    relay.insert(&artist).await?;
    relay.insert_entry_point(&album).await?;
    let bytes = relay.finish().await?;

    let reader = Reader::new(bytes.as_slice()).with_bindings(ids)?;
    let copy = reader.entry_point::<LocalAlbum>().await?;
    assert_eq!(copy.entity_id(), Some(album_id));
    let target = copy.artist()?.await?;
    assert_eq!(target.entity_id(), Some(artist_id));
    assert_eq!(target.name()?, "Muse");
    Ok(())
}

#[test]
fn registration_cannot_override_a_mint() {
    let mut ids = Bindings::default();
    let artist = Artist::descriptor();
    assert!(ids.bind_component(artist, EntityId::random()).is_err());
    assert!(ids.bind_property(&artist.properties[0], EntityId::random()).is_err());
}

#[derive(Component)]
struct Marker {}

#[tokio::test]
async fn rolled_back_components_cannot_be_exported_even_without_fields() -> anyhow::Result<()> {
    let node = node().await?;
    let ctx = node.context_async(Access::Full).await?;
    let trx = ctx.begin();
    let label = trx.create(&Label { text: "Original".into() }).await?;
    let id = label.id();
    trx.commit().await?;

    let draft = ctx.begin();
    let dead = draft.create(&Marker {}).await?.read()?;
    let existing = draft.get::<Label>(&id).await?;
    let added = existing.add_components(Marker {}).await?.read()?;
    let pair = (existing.read()?, added.clone());
    draft.rollback();

    let stream = writer();
    assert!(matches!(stream.insert(&dead).await, Err(ConversionError::Retrieval(RetrievalError::PropertyAccessError(_)))));
    assert!(matches!(stream.insert(&added).await, Err(ConversionError::Retrieval(RetrievalError::MissingComponent { .. }))));
    assert!(matches!(stream.insert(&pair).await, Err(ConversionError::Retrieval(RetrievalError::MissingComponent { .. }))));
    assert_eq!(read_all(stream).await?.entities().len(), 0);
    Ok(())
}

#[tokio::test]
async fn copying_a_view_uses_the_outgoing_components_requirements() -> anyhow::Result<()> {
    let source = writer();
    source.insert_entry_point(RequiredLabel { text: "A".into() }).await?;
    let original = read_all(source).await?;
    let label = original.entry_point()?.cast::<Label>()?;
    let outgoing = writer();
    outgoing.insert_entry_point(&label).await?;
    let copy = read_all(outgoing).await?;
    assert!(original.entry_point()?.with_entity(|e| e.components().next().unwrap().must_understand));
    assert!(!copy.entry_point()?.with_entity(|e| e.components().next().unwrap().must_understand));
    Ok(())
}
