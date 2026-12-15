//! Generated stream Views over a retained graph, built without Core.
mod common;
mod support;
use ankurah::Component;
use ankurah_stream::{
    types::{PropertyError, RefResolver, RefTarget, SyncRefResolver},
    BaseComponent, Bindings, Error, Event, Graph, ReadEntity, Reader, Ref, SigningKey, SigningSchedule, Writer,
};
use futures::{channel::mpsc, executor::block_on, io::Cursor, FutureExt, TryStreamExt};
#[cfg(feature = "signals")]
use std::sync::Arc;

#[derive(Component, Debug, PartialEq)]
#[component(mint = "../examples/artist.evpack")]
pub struct Artist {
    pub name: String,
}

#[derive(Component, Debug, PartialEq)]
#[component(mint = "minted/album.evpack")]
pub struct Album {
    pub title: String,
    pub artist: Ref<Artist>,
    pub previous: Option<Ref<Album>>,
}

/// Use the IDs from artist.evpack but misread the name and require Album's title.
#[derive(Component)]
#[component(id = "jdeKEFFCFGNMHj_yRpsZDTNAV3o2PLuWK1hTK3PvTbw")]
struct DisagreeingArtist {
    #[property(id = "z8B3SGxSvI_arHVORRIuKDn7d6NR6euUXpaYrzyobNk")]
    pub name: i64,
    #[property(id = "2oOu3HKo6zA10BQsXm25i0GO19PequKZDTwj32JrXa0")]
    pub title: String,
}

/// A component a reader must understand before acting on its entity.
#[derive(Component, Debug, PartialEq)]
#[component(must_understand, mint = "minted/embargo.evpack")]
pub(crate) struct Embargo {
    pub until: i64,
}

fn signer() -> SigningKey { SigningKey::from_bytes(&[42; 32]) }
fn durable(byte: u8) -> ankurah_stream::EntityId { ankurah_stream::EntityId::from_bytes([byte; 32]) }

async fn read(bytes: Vec<u8>) -> Graph { Reader::new(Cursor::new(bytes)).read_all().await.unwrap().0 }

/// An anonymous artist, an identified album referring to it, and an entry album referring to both.
async fn albums() -> Reader<'static, Cursor<Vec<u8>>> {
    let stream = Writer::in_memory(&signer());
    let artist = stream.insert(Artist { name: "Muse".into() }).await.unwrap();
    let first = Album { title: "Showbiz".into(), artist: (&artist).into(), previous: None };
    let first = stream.insert((durable(50), first)).await.unwrap();
    let second = Album { title: "Origin of Symmetry".into(), artist: (&artist).into(), previous: Some((&first).into()) };
    stream.insert_entry_point(second).await.unwrap();
    Reader::new(Cursor::new(stream.finish().await.unwrap()))
}

#[test]
fn entry_point_and_traversal_are_available_before_the_writer_finishes() {
    block_on(async {
        let sink = support::Sink::new();
        let output = sink.0.clone();
        let writer = Writer::new(sink, &signer(), SigningSchedule::OnFinish);
        let artist = writer.insert(Artist { name: "Muse".into() }).await.unwrap();
        let album = Album { title: "Absolution".into(), artist: artist.r(), previous: None };
        let entry = writer.insert(album).await.unwrap();
        writer.set_entry_point(&entry).await.unwrap();

        let bytes = std::mem::take(&mut output.lock().unwrap().bytes);
        {
            let immediate = Reader::new(bytes.as_slice());
            let album = immediate.entry_point::<Album>().await.unwrap();
            assert_eq!(album.artist().unwrap().await.unwrap().name().unwrap(), "Muse");
            assert!(!immediate.is_complete());
        }

        let (send, receive) = mpsc::unbounded::<std::io::Result<Vec<u8>>>();
        let reader = Reader::new(receive.into_async_read()).with_required_signer(&signer().verifying_key()).unwrap();
        let transfer = || send.unbounded_send(Ok(std::mem::take(&mut output.lock().unwrap().bytes))).unwrap();
        send.unbounded_send(Ok(bytes)).unwrap();
        let mut reading = Box::pin(reader.entry_point::<Album>());
        assert!(support::poll(reading.as_mut()).is_pending());
        writer.sign_with(&support::key(2)).await.unwrap();
        transfer();
        assert!(support::poll(reading.as_mut()).is_pending());
        writer.sign_now().await.unwrap();
        transfer();
        let album = reading.now_or_never().expect("the checkpoint releases the album").unwrap();
        assert_eq!(album.artist().unwrap().await.unwrap().name().unwrap(), "Muse");
        assert!(!reader.is_complete());

        writer.finish().await.unwrap();
        transfer();
        drop(send);
        assert!(matches!(reader.events().next().await.unwrap(), Some(Event::Signature(s)) if s.boundary().finality));
        assert!(matches!(reader.events().next().await.unwrap(), Some(Event::Complete(_))));
    });
}

#[test]
fn signed_entry_point_includes_required_components_added_before_its_checkpoint() {
    block_on(async {
        let writer = Writer::in_memory(&signer());
        let entry = writer.insert_entry_point(Artist { name: "Muse".into() }).await.unwrap();
        entry.add_components(Embargo { until: 2027 }).await.unwrap();
        writer.sign_now().await.unwrap();
        let bytes = writer.finish().await.unwrap();
        let reader = Reader::new(bytes.as_slice()).with_required_signer(&signer().verifying_key()).unwrap();
        assert!(matches!(reader.entry_point::<Artist>().await, Err(Error::NotUnderstood(_))));
    });
}

#[test]
fn typed_getters_read_values_and_await_references_within_the_graph() {
    block_on(async {
        let (graph, _) = albums().await.read_all().await.unwrap();
        let album = graph.entry_point().unwrap().cast::<Album>().unwrap();
        assert_eq!(album.title().unwrap(), "Origin of Symmetry");

        // Inspecting a reference performs no lookup; an anonymous target has no durable identity.
        let artist: ankurah_stream::ViewRef<Artist, ankurah_stream::ReaderResolver<'_>> = album.artist().unwrap();
        assert!(matches!(artist.target(), RefTarget::Local { .. }));
        assert!(artist.id().is_err());
        assert_eq!(artist.await.unwrap().name().unwrap(), "Muse");

        let previous = album.previous().unwrap().expect("the second album names the first");
        assert_eq!(previous.id().unwrap(), durable(50));
        let previous = previous.await.unwrap();
        assert_eq!(previous.entity_id(), Some(durable(50)));
        assert_eq!(previous.title().unwrap(), "Showbiz");
        assert!(previous.previous().unwrap().is_none());
    });
}

#[test]
fn materialization_keeps_plain_references_without_following_them() {
    block_on(async {
        let reader = albums().await;
        let album = reader.entry_point::<Album>().await.unwrap().materialize().unwrap();
        assert_eq!(album.title, "Origin of Symmetry");
        assert!(album.artist.id().is_err(), "an anonymous target stays a graph-local reference");
        assert_eq!(album.previous.unwrap().id().unwrap(), durable(50));

        let artist: ArtistStreamView = album.artist.get(&reader).await.unwrap();
        assert_eq!(artist.name().unwrap(), "Muse");
        let previous = album.previous.unwrap().get(&reader).await.unwrap();
        assert_eq!(previous.artist().unwrap().await.unwrap().name().unwrap(), "Muse");
    });
}

#[test]
fn views_report_missing_membership_targets_and_type_mismatches() {
    block_on(async {
        let reader = albums().await;
        let entry = reader.entry_point::<Album>().await.unwrap();
        let artist_id = Artist::descriptor().explicit_id.unwrap();
        assert!(matches!(entry.cast::<Artist>(), Err(Error::MissingComponent(id)) if id == artist_id));

        // Membership is checked when viewing; each property when it is read.
        let artist = entry.artist().unwrap().reference();
        let disagreeing = reader.resolve_ref_sync(Ref::<DisagreeingArtist>::from_target(artist.target())).unwrap();
        assert!(matches!(disagreeing.name(), Err(Error::Property(PropertyError::InvalidValue { .. }))));
        assert!(matches!(disagreeing.title(), Err(Error::Property(PropertyError::Missing))));
        assert!(disagreeing.materialize().is_err());
        assert!(matches!(disagreeing.get_opt::<DisagreeingArtist>(), Err(Error::Property(_))));

        // An identified reference may name an entity outside the graph; inspection still works.
        let stream = Writer::in_memory(&signer());
        let outside = Album { title: "Elsewhere".into(), artist: Ref::new(durable(99)), previous: None };
        stream.insert_entry_point(outside).await.unwrap();
        let bytes = stream.finish().await.unwrap();
        let reader = Reader::new(bytes.as_slice());
        assert!(matches!(reader.entry_point::<Artist>().await, Err(Error::MissingComponent(id)) if id == artist_id));
        let artist = reader.entry_point::<Album>().await.unwrap().artist().unwrap();
        assert_eq!(artist.id().unwrap(), durable(99));
        assert!(matches!(artist.reference().get(&reader).await, Err(Error::MissingEntity)));
        assert!(matches!(artist.await, Err(Error::MissingEntity)));
    });
}

#[test]
fn a_view_is_refused_for_an_entity_with_another_required_component() {
    block_on(async {
        let stream = Writer::in_memory(&signer());
        let artist = stream.insert((Artist { name: "Muse".into() }, Embargo { until: 2027 })).await.unwrap();
        let album = Album { title: "Drones".into(), artist: (&artist).into(), previous: None };
        stream.insert_entry_point(album).await.unwrap();
        let reader = Reader::new(Cursor::new(stream.finish().await.unwrap()));
        let embargo = Embargo::descriptor().explicit_id.unwrap();
        let reference = reader.entry_point::<Album>().await.unwrap().artist().unwrap();
        let target = reference.reference();
        assert!(matches!(reference.await, Err(Error::NotUnderstood(missing)) if missing == [embargo]));
        assert!(matches!(reader.resolve_ref_sync(target), Err(Error::NotUnderstood(_))));
        assert!(matches!(target.get(&reader).await, Err(Error::NotUnderstood(_))));
        assert_eq!(reader.resolve_ref_sync(Ref::<Embargo>::from_target(target.target())).unwrap().until().unwrap(), 2027);
    });
}

#[test]
fn a_local_reference_from_another_decoding_is_foreign() {
    block_on(async {
        let first = albums().await;
        let second = albums().await;
        let artist = first.entry_point::<Album>().await.unwrap().artist().unwrap().reference();
        let _ = second.entry_point::<Album>().await.unwrap();
        assert!(matches!(artist.get(&second).await, Err(Error::ForeignReference)));
        assert!(matches!(second.resolve_ref_sync(artist), Err(Error::ForeignReference)));
        assert!(matches!(second.graph().resolve(&artist), Err(Error::ForeignReference)));
        assert!(first.resolve_ref_sync(artist).is_ok());
        assert!(first.resolve_ref(artist).await.is_ok());
    });
}

#[tokio::test]
async fn repeated_writes_to_an_id_merge_into_one_live_entity() -> Result<(), Box<dyn std::error::Error>> {
    let writer = Writer::in_memory(&signer());
    let id = durable(7);
    writer.insert((id, Artist { name: "Draft".into() })).await?;
    writer.insert_entry_point((id, Credit { credited_as: "Muse".into() })).await?;
    writer.insert((id, Artist { name: "MUSE".into() })).await?;
    let bytes = writer.finish().await?;
    let reader = Reader::new(bytes.as_slice());
    let mut observer = reader.observe();
    let artist = observer.next().await?.unwrap().cast::<Artist>()?;
    assert_eq!(artist.name()?, "Draft");
    let credit = reader.entry_point::<Credit>().await?;
    assert_eq!(artist.name()?, "Muse");
    assert_eq!(artist.identity(), credit.identity());
    assert_eq!(observer.next().await?.unwrap().identity(), artist.identity());
    assert_eq!(observer.next().await?.unwrap().identity(), artist.identity());
    assert!(observer.next().await?.is_none());
    assert_eq!(credit.credited_as()?, "MUSE");
    Ok(())
}

#[tokio::test]
async fn live_views_see_only_covered_additions_and_recheck_required_components() -> Result<(), Error> {
    use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};

    let (sink, source) = tokio::io::duplex(4096);
    let writer = Writer::new(sink.compat_write(), &signer(), SigningSchedule::OnFinish);
    let reader = Reader::new(source.compat()).with_required_signer(&signer().verifying_key())?;
    let other = reader.clone();

    let entry = writer.insert_entry_point(Artist { name: "Muse".into() }).await?;
    writer.sign_now().await?;
    let muse = reader.entry_point::<Artist>().await?;
    let mut waiting = Box::pin(other.wait_for::<Embargo>(&muse));
    assert!(futures::poll!(&mut waiting).is_pending());

    entry.add_components(Embargo { until: 2027 }).await?;
    writer.sign_with(&support::key(3)).await?;
    assert!(futures::poll!(&mut waiting).is_pending());
    assert_eq!(muse.get_opt::<Embargo>()?, None);
    assert_eq!(muse.name()?, "Muse");
    writer.sign_now().await?;
    assert_eq!(waiting.await?.until()?, 2027);
    assert_eq!(muse.get_opt::<Embargo>()?, Some(Embargo { until: 2027 }));
    assert!(matches!(muse.get_opt::<Artist>(), Err(Error::NotUnderstood(_))));
    assert!(matches!(muse.name(), Err(Error::NotUnderstood(_))));
    assert!(matches!(muse.materialize(), Err(Error::NotUnderstood(_))));
    assert_eq!(muse.get::<(Artist, Embargo)>()?.0.name, "Muse");
    Ok(())
}

#[tokio::test]
async fn a_later_write_recreates_only_the_supplied_components_after_release() -> Result<(), Box<dyn std::error::Error>> {
    let writer = Writer::in_memory(&signer());
    let entry = writer.insert_entry_point(Artist { name: "Muse".into() }).await?;
    writer.insert(Album { title: "Absolution".into(), artist: entry.r(), previous: None }).await?;
    writer.insert(Artist { name: "Radiohead".into() }).await?;
    entry.add_components(Embargo { until: 2027 }).await?;
    entry.add_components(Artist { name: "Evicted".into() }).await?;
    let bytes = writer.finish().await?;
    let reader = Reader::new(bytes.as_slice());
    let other = reader.clone();
    let first = reader.entry_point::<Artist>().await?.take();
    let copy = first.clone();
    let again = other.entry_point::<Artist>().await?;
    drop((first, again));

    let Some(Event::Write { entity, .. }) = other.events().next().await? else { panic!("expected album") };
    let album = entity.reference::<Album>().get(&reader).await?;
    assert_eq!(album.artist()?.await?.name()?, "Muse");
    let old = album.artist()?;
    drop(copy);

    assert!(matches!(old.get(), Err(Error::MissingEntity)));
    let Some(Event::Write { entity, .. }) = reader.events().next().await? else { panic!("expected artist") };
    let replacement = entity.reference::<Artist>().get(&other).await?;
    assert!(matches!(old.get(), Err(Error::MissingEntity)));
    // The next write for the original identity supplies only the embargo.
    let embargo = other.entry_point::<Embargo>().await?;
    assert_eq!(embargo.until()?, 2027);
    assert!(!embargo.has::<Artist>()?);
    assert!(matches!(old.await, Err(Error::NotUnderstood(_))));
    assert!(matches!(other.events().next().await?, Some(Event::Write { .. })));
    assert_eq!(embargo.get::<(Artist, Embargo)>()?.0.name, "Evicted");
    assert_eq!(album.title()?, "Absolution");
    assert_eq!(replacement.name()?, "Radiohead");
    while reader.events().next().await?.is_some() {}
    assert!(other.is_complete());
    Ok(())
}

#[tokio::test]
async fn default_retention_allows_reopening_views_and_waits_stop_at_the_boundary() -> Result<(), Error> {
    let graph_bytes = {
        let writer = Writer::in_memory(&signer());
        writer.insert_entry_point(Artist { name: "Muse".into() }).await?;
        writer.finish().await.map_err(|e| e.error)?
    };
    let reader = Reader::new(graph_bytes.as_slice());
    let unrelated = Reader::new(graph_bytes.as_slice());
    drop(reader.entry_point::<Artist>().await?);
    let artist = reader.entry_point::<Artist>().await?;
    assert!(matches!(unrelated.wait_for::<Embargo>(&artist).await, Err(Error::ForeignReference)));
    assert!(matches!(reader.wait_for::<Embargo>(&artist).await, Err(Error::MissingComponent(_))));
    assert!(reader.is_complete());
    let last = reader.clone();
    assert!(reader.into_inner().is_err());
    assert!(last.into_inner()?.is_empty());
    assert_eq!(artist.name()?, "Muse");
    Ok(())
}

/// The model from minted/credit.evpack reuses the name property from examples/artist.evpack.
#[derive(Component)]
#[component(id = "wLH7yJaHUKSVQTuffWoEeN6CbNdWF2vF9-0wF4P6FkQ")]
struct Credit {
    #[property(id = "z8B3SGxSvI_arHVORRIuKDn7d6NR6euUXpaYrzyobNk")]
    credited_as: String,
}

#[tokio::test]
async fn copying_a_view_uses_its_current_component_and_a_fresh_anonymous_slot() -> Result<(), Box<dyn std::error::Error>> {
    let source = Writer::in_memory(&signer());
    let artist = source.insert(Artist { name: "Draft".into() }).await?;
    source.insert_entry_point(Album { title: "Absolution".into(), artist: artist.r(), previous: None }).await?;
    artist.add_components(Credit { credited_as: "Muse".into() }).await?;
    let bytes = source.finish().await?;
    let reader = Reader::new(bytes.as_slice());
    let album = reader.entry_point::<Album>().await?;
    let artist = album.artist()?.await?;
    let _credit = reader.wait_for::<Credit>(&artist).await?;

    let writer = Writer::in_memory(&signer());
    // The source artist's slot is already occupied by a different artist.
    writer.insert(Artist { name: "Radiohead".into() }).await?;
    let copy = writer.insert(&artist).await?;
    assert_eq!(copy.entity_id(), None);
    assert!(matches!(writer.insert_entry_point(&album).await, Err(Error::ForeignReference)));
    let mut remapped = album.materialize()?;
    remapped.artist = copy.r();
    writer.insert_entry_point(remapped).await?;

    let bytes = writer.finish().await?;
    let destination = Reader::new(bytes.as_slice());
    let copied = destination.entry_point::<Album>().await?.artist()?.await?;
    assert_eq!(copied.name()?, "Muse");
    assert!(!copied.has::<Credit>()?);
    assert_ne!(copied.identity(), artist.identity());
    Ok(())
}

#[tokio::test]
async fn both_views_and_raw_components_see_the_last_write_to_a_shared_property() -> Result<(), Box<dyn std::error::Error>> {
    let writer = Writer::in_memory(&signer());
    let entry = writer.insert_entry_point(Artist { name: "A".into() }).await?;
    entry.add_components(Credit { credited_as: "B".into() }).await?;
    entry.add_components(Artist { name: "C".into() }).await?;
    let bytes = writer.finish().await?;

    {
        let reader = Reader::new(bytes.as_slice());
        let artist = reader.entry_point::<Artist>().await?;
        let original = artist.materialize()?;
        let credit = reader.wait_for::<Credit>(&artist).await?;
        assert_eq!(artist.name()?, "B");
        assert_eq!(credit.credited_as()?, "B");

        // A callback can use a view and even advance the reader. Its own
        // entity remains consistent for the duration of the read.
        artist.with_entity(|before| -> Result<(), Error> {
            let copy = artist.clone();
            let event = reader.events().next().now_or_never().expect("bytes are available")?;
            assert!(matches!(event, Some(Event::Write { .. })));
            assert_eq!(copy.name()?, "C");
            assert_eq!(before.get::<Artist>()?.name, "B");
            Ok(())
        })?;
        assert_eq!(original.name, "A");
        assert_eq!(artist.materialize()?.name, "C");
        assert_eq!(credit.credited_as()?, "C");
        while reader.events().next().await?.is_some() {}
    }

    let graph = read(bytes).await;
    let entity = graph.entry_point()?;
    entity.with_entity(|entity| {
        let components: Vec<_> = entity.components().collect();
        assert_eq!(components.len(), 2);
        for component in components {
            assert_eq!(component.properties, *entity.properties());
        }
    });
    assert_eq!(entity.get::<(Artist, Credit)>()?.1.credited_as, "C");
    Ok(())
}

#[tokio::test]
async fn retargeting_preserves_captured_references_and_omitted_optional_values() -> Result<(), Box<dyn std::error::Error>> {
    let writer = Writer::in_memory(&signer());
    let first = writer.insert(Artist { name: "First".into() }).await?;
    let second = writer.insert((durable(58), Artist { name: "Second".into() })).await?;
    let album = |artist, previous| Album { title: "Live".into(), artist, previous };
    let entry = writer.insert_entry_point(album(first.r(), None)).await?;
    let other = writer.insert(album(second.r(), None)).await?;
    entry.add_components(album(second.r(), Some(other.r()))).await?;
    entry.add_components(album(first.r(), None)).await?;
    let bytes = writer.finish().await?;
    let reader = Reader::new(bytes.as_slice());
    let live = reader.entry_point::<Album>().await?;
    let original = live.artist()?;
    assert!(live.previous()?.is_none());
    assert!(matches!(reader.events().next().await?, Some(Event::Write { .. })));
    assert!(matches!(reader.events().next().await?, Some(Event::Write { .. })));
    assert_eq!(original.await?.name()?, "First");
    assert_eq!(live.artist()?.await?.name()?, "Second");
    assert!(live.previous()?.is_some());
    assert!(matches!(reader.events().next().await?, Some(Event::Write { .. })));
    assert_eq!(live.artist()?.await?.name()?, "First");
    assert_eq!(live.previous()?.unwrap().await?.artist()?.await?.name()?, "Second");
    Ok(())
}

#[tokio::test]
async fn a_waiter_wakes_while_another_clone_is_still_reading() -> Result<(), Error> {
    let (writer, reader) = common::test_stream();
    let entry = writer.insert_entry_point(Artist { name: "Muse".into() }).await?;
    let other = reader.clone();
    let artist = reader.entry_point::<Artist>().await?;
    let mut first = Box::pin(reader.wait_for::<Embargo>(&artist));
    let mut second = Box::pin(other.wait_for::<Credit>(&artist));
    assert!(futures::poll!(&mut first).is_pending());
    assert!(futures::poll!(&mut second).is_pending());

    entry.add_components(Credit { credited_as: "Muse".into() }).await?;
    assert!(futures::poll!(&mut first).is_pending());
    assert_eq!(second.now_or_never().expect("credit arrived")?.credited_as()?, "Muse");
    entry.add_components(Embargo { until: 2030 }).await?;
    assert_eq!(first.await?.until()?, 2030);
    Ok(())
}

#[tokio::test]
async fn a_signed_batch_publishes_only_its_final_values_but_keeps_event_order() -> Result<(), Box<dyn std::error::Error>> {
    let writer = Writer::in_memory(&signer());
    let entry = writer.insert_entry_point(Artist { name: "First".into() }).await?;
    writer.sign_now().await?;
    entry.add_components(Artist { name: "Second".into() }).await?;
    entry.add_components(Artist { name: "Third".into() }).await?;
    writer.sign_now().await?;
    let bytes = writer.finish().await?;
    let reader = Reader::new(bytes.as_slice()).with_required_signer(&signer().verifying_key())?;
    let live = reader.entry_point::<Artist>().await?;
    assert_eq!(live.name()?, "First");
    for expected in ["Second", "Third"] {
        let Some(Event::Write { components, .. }) = reader.events().next().await? else { panic!("expected update") };
        let field = Artist::descriptor().properties[0].explicit_id.unwrap();
        let value = ankurah_stream::Value::String(expected.into());
        assert_eq!(components[0].properties[&field], value);
        assert_eq!(live.name()?, "Third");
    }
    assert!(matches!(reader.events().next().await?, Some(Event::Signature(s)) if !s.boundary().finality));
    Ok(())
}

#[tokio::test]
async fn canceling_before_a_corrupt_checkpoint_cannot_publish_any_of_its_updates() -> Result<(), Box<dyn std::error::Error>> {
    let writer = Writer::in_memory(&signer());
    let entry = writer.insert_entry_point(Artist { name: "Trusted".into() }).await?;
    writer.sign_now().await?;
    entry.add_components(Artist { name: "Untrusted".into() }).await?;
    entry.add_components(Credit { credited_as: "Untrusted".into() }).await?;
    let mut bytes = writer.finish().await?;
    let signature = support::frames(&bytes).into_iter().rfind(|r| bytes[r.start] == 128).unwrap();
    bytes[signature.end - 1] ^= 1;
    let mut source = support::Source::new(bytes);
    source.pending_after = Some(signature.end - 1);
    let reader = Reader::new(source).with_required_signer(&signer().verifying_key())?;
    let artist = reader.entry_point::<Artist>().await?;
    assert!(reader.wait_for::<Credit>(&artist).now_or_never().is_none());
    assert_eq!(artist.name()?, "Trusted");
    assert!(matches!(reader.clone().events().next().await, Err(Error::InvalidSignature)));
    assert!(!artist.has::<Credit>()?);
    assert_eq!(artist.name()?, "Trusted");
    assert!(matches!(reader.events().next().await, Err(Error::Failed)));
    Ok(())
}

#[tokio::test]
async fn a_rewrite_cannot_change_property_type_or_remove_a_requirement() -> Result<(), Box<dyn std::error::Error>> {
    let writer = Writer::in_memory(&signer());
    let entry = writer.insert_entry_point(Artist { name: "Muse".into() }).await?;
    let wrong = DisagreeingArtist { name: 123, title: "Showbiz".into() };
    assert!(matches!(entry.add_components(wrong).await, Err(Error::ConflictingProperty(_))));
    entry.add_components(Embargo { until: 2027 }).await?;
    entry.add_components(Embargo { until: 2028 }).await?;
    let mut bytes = writer.finish().await?;
    let update = support::frames(&bytes).into_iter().rfind(|r| bytes[r.start] == 2).unwrap();
    // Frame header, anonymous target, entry flag, component count and component index.
    bytes[update.start + 5 + 5 + 1 + 4 + 4] = 0;
    let reader = Reader::new(bytes.as_slice());
    let artist = reader.entry_point::<Artist>().await?;
    let embargo = reader.wait_for::<Embargo>(&artist).await?;
    assert!(matches!(reader.events().next().await, Err(Error::Invalid("component requirement changed"))));
    assert!(matches!(artist.name(), Err(Error::NotUnderstood(_))));
    assert_eq!(embargo.until()?, 2027);
    Ok(())
}

#[cfg(feature = "signals")]
#[path = "views/signals.rs"]
mod signals;

#[path = "views/delivery.rs"]
mod delivery;

#[derive(Component)]
struct RegisteredArtist {
    pub name: String,
}

#[tokio::test]
async fn fixed_and_registered_declarations_interoperate_by_entity_id() -> Result<(), Box<dyn std::error::Error>> {
    let fixed = Artist::descriptor();
    let local = RegisteredArtist::descriptor();
    let mut ids = Bindings::default();
    ids.bind_component(local, fixed.explicit_id.unwrap())?;
    let partial = ids.clone();
    ids.bind_property(&local.properties[0], fixed.properties[0].explicit_id.unwrap())?;

    let artist = || RegisteredArtist { name: "Muse".into() };
    let writer = Writer::in_memory(&signer()).with_bindings(partial.clone())?;
    assert!(matches!(writer.insert_entry_point(artist()).await, Err(Error::Unbound("name"))));
    let writer = writer.with_bindings(ids.clone())?;
    writer.insert_entry_point(artist()).await?;
    let bytes = writer.finish().await?;

    let writer = Writer::in_memory(&signer());
    writer.insert_entry_point(Artist { name: "Muse".into() }).await?;
    assert_eq!(writer.finish().await?, bytes);
    let reader = Reader::new(bytes.as_slice()).with_bindings(partial)?;
    let view = reader.entry_point::<RegisteredArtist>().await?;
    assert!(matches!(view.name(), Err(Error::Unbound("name"))));
    assert!(matches!(view.materialize(), Err(Error::Unbound("name"))));
    assert!(matches!(view.get_opt::<RegisteredArtist>(), Err(Error::Unbound("name"))));
    let reader = Reader::new(bytes.as_slice()).with_bindings(ids)?;
    let view = reader.entry_point::<Artist>().await?;
    assert_eq!(view.cast::<RegisteredArtist>()?.name()?, "Muse");
    Ok(())
}
