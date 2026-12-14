use super::*;

#[tokio::test]
async fn observers_see_each_write_from_their_own_start_and_can_cast_without_taking() -> Result<(), Box<dyn std::error::Error>> {
    let writer = Writer::in_memory(&signer());
    let artist = writer.insert(Artist { name: "Draft".into() }).await?;
    writer.insert(Album { title: "Absolution".into(), artist: artist.r(), previous: None }).await?;
    artist.add_components(Artist { name: "Muse".into() }).await?;
    let bytes = writer.finish().await?;
    let reader = Reader::new(bytes.as_slice());
    let mut first = reader.observe();
    let mut second = reader.observe();
    let artist = first.next().await?.unwrap().cast::<Artist>()?;
    assert_eq!(artist.name()?, "Draft");
    let mut late = reader.observe();
    assert_eq!(second.next().await?.unwrap().identity(), artist.identity());
    let album = second.next().await?.unwrap().cast::<Album>()?;
    assert_eq!(first.next().await?.unwrap().identity(), album.identity());
    assert_eq!(late.next().await?.unwrap().identity(), album.identity());
    for observer in [&mut second, &mut first, &mut late] {
        assert_eq!(observer.next().await?.unwrap().identity(), artist.identity());
        assert!(observer.next().await?.is_none());
    }
    assert_eq!(artist.name()?, "Muse");
    assert_eq!(album.artist()?.await?.name()?, "Muse");
    let id = artist.identity();
    drop((artist, album));
    let mut drain = reader.drain();
    assert_eq!(drain.next().await?.unwrap().identity(), id);
    assert!(matches!(id.reference::<Artist>().get(&reader).await, Err(Error::MissingEntity)));
    assert!(drain.next().await?.unwrap().has::<Album>()?);
    assert!(drain.next().await?.is_none());
    assert!(matches!(reader.entry_point::<Artist>().await, Err(Error::MissingEntity)));
    Ok(())
}

#[tokio::test]
async fn drainers_share_work_and_observers_hold_unread_entities_until_drop() -> Result<(), Box<dyn std::error::Error>> {
    let writer = Writer::in_memory(&signer());
    for name in ["A", "B", "C"] {
        writer.insert(Artist { name: name.into() }).await?;
    }
    let bytes = writer.finish().await?;
    let reader = Reader::new(bytes.as_slice()).with_required_signer(&signer().verifying_key())?;
    let mut observer = reader.observe();
    let mut first = reader.drain();
    let mut second = reader.drain();
    let a = first.next().await?.unwrap();
    let b = second.next().await?.unwrap();
    assert_eq!(a.get::<Artist>()?.name, "A");
    assert_eq!(b.get::<Artist>()?.name, "B");
    let id = b.identity().reference::<Artist>();
    drop(b);
    assert_eq!(id.get(&reader).await?.name()?, "B");
    assert_eq!(observer.next().await?.unwrap().identity(), a.identity());
    drop(observer);
    assert!(matches!(id.get(&reader).await, Err(Error::MissingEntity)));
    assert_eq!(first.next().await?.unwrap().get::<Artist>()?.name, "C");
    assert!(second.next().await?.is_none());
    assert!(first.next().await?.is_none());
    assert_eq!(a.get::<Artist>()?.name, "A");
    Ok(())
}

#[tokio::test]
async fn empty_list_has_a_verified_end_and_no_entry_point() -> Result<(), Box<dyn std::error::Error>> {
    let bytes = Writer::in_memory(&signer()).finish().await?;
    let reader = Reader::new(bytes.as_slice()).with_required_signer(&signer().verifying_key())?;
    let mut entities = reader.drain();
    assert!(entities.next().await?.is_none());
    assert!(reader.is_complete());
    let (graph, _) = Reader::new(bytes.as_slice()).read_all().await?;
    assert!(matches!(graph.entry_point(), Err(Error::MissingEntity)));
    graph.require_final_signature(&signer().verifying_key().to_bytes())?;
    Ok(())
}

#[tokio::test]
async fn only_views_from_the_reader_can_read_ahead() -> Result<(), Box<dyn std::error::Error>> {
    use std::future::IntoFuture;

    let writer = Writer::in_memory(&signer());
    let slot = writer.reserve().await?;
    writer.insert_entry_point(Album { title: "Live".into(), artist: slot.r(), previous: None }).await?;
    writer.fill(slot, Artist { name: "Muse".into() }).await?;
    let bytes = writer.finish().await?;
    let reader = Reader::new(bytes.as_slice());
    let graph = reader.graph();
    let album = reader.observe().next().await?.unwrap().cast::<Album>()?;
    let resident = graph.entry_point()?.cast::<Album>()?;
    let artist = resident.artist()?;
    assert!(matches!(artist.into_future().now_or_never(), Some(Err(Error::MissingEntity))));
    assert!(matches!(album.artist()?.get(), Err(Error::MissingEntity)));
    assert!(matches!(graph.resolve(&album.artist()?.reference()), Err(Error::MissingEntity)));

    let live = reader.wait_for::<Album>(&resident).await?;
    assert_eq!(live.artist()?.await?.name()?, "Muse");
    assert_eq!(resident.artist()?.get()?.name()?, "Muse");
    assert!(!reader.is_complete());
    Ok(())
}

#[tokio::test]
async fn captured_references_see_the_rest_of_a_borrowed_stream_after_read_all() -> Result<(), Box<dyn std::error::Error>> {
    let graph = {
        let writer = Writer::in_memory(&signer());
        let slot = writer.reserve().await?;
        writer.insert_entry_point(Album { title: "Live".into(), artist: slot.r(), previous: None }).await?;
        writer.fill(slot, Artist { name: "Muse".into() }).await?;
        let bytes = writer.finish().await?;
        let reader = Reader::new(bytes.as_slice());
        let graph = reader.graph();
        let album = reader.entry_point::<Album>().await?;
        let artist = album.artist()?;
        assert!(matches!(artist.get(), Err(Error::MissingEntity)));
        let (finished, remaining) = reader.read_all().await?;
        assert!(remaining.is_empty());
        assert_eq!(artist.await?.name()?, "Muse");
        assert_eq!(album.artist()?.get()?.name()?, "Muse");
        assert_eq!(finished.entities().len(), 2);
        graph
    };
    assert_eq!(graph.entry_point()?.cast::<Album>()?.artist()?.get()?.name()?, "Muse");
    Ok(())
}

#[tokio::test]
async fn traversal_reads_forward_to_an_out_of_order_slot() -> Result<(), Box<dyn std::error::Error>> {
    use std::future::IntoFuture;
    let (writer, reader) = common::test_stream();
    let artist = writer.reserve().await?;
    let other = writer.reserve().await?;
    writer.insert_entry_point(Album { title: "Absolution".into(), artist: artist.r(), previous: None }).await?;

    let album = reader.entry_point::<Album>().await?;
    let mut lookup = Box::pin(album.artist()?.into_future());
    assert!(futures::poll!(&mut lookup).is_pending());
    writer.fill(other, Artist { name: "Radiohead".into() }).await?;
    assert!(futures::poll!(&mut lookup).is_pending());
    writer.fill(artist, Artist { name: "Muse".into() }).await?;
    let muse = lookup.now_or_never().expect("the lookup drives reading without a background task")?;
    assert_eq!(muse.name()?, "Muse");
    drop(muse.take());
    assert!(matches!(album.artist()?.get(), Err(Error::MissingEntity)));
    assert!(!reader.is_complete());
    let mut again = Box::pin(album.artist()?.into_future());
    assert!(futures::poll!(&mut again).is_pending());
    writer.finish().await?;
    assert!(matches!(again.await, Err(Error::MissingEntity)));
    assert!(reader.is_complete());
    Ok(())
}

#[tokio::test]
async fn durable_reference_waits_for_a_signed_write_even_after_release() -> Result<(), Box<dyn std::error::Error>> {
    use std::future::IntoFuture;
    let (writer, reader) = common::test_stream();
    let reader = reader.with_required_signer(&signer().verifying_key())?;
    let id = durable(81);
    writer.insert_entry_point(Album { title: "Origin of Symmetry".into(), artist: Ref::new(id), previous: None }).await?;
    writer.sign_now().await?;
    let album = reader.entry_point::<Album>().await?;
    assert!(matches!(album.artist()?.get(), Err(Error::MissingEntity)));
    writer.insert((id, Artist { name: "Muse".into() })).await?;
    let mut lookup = Box::pin(album.artist()?.into_future());
    assert!(futures::poll!(&mut lookup).is_pending());
    assert!(matches!(album.artist()?.get(), Err(Error::MissingEntity)));
    writer.sign_now().await?;
    let artist = lookup.now_or_never().expect("signed artist should be available")?;
    assert_eq!(album.artist()?.get()?.identity(), artist.identity());
    assert_eq!(artist.name()?, "Muse");
    drop(artist.take());
    assert!(matches!(album.artist()?.get(), Err(Error::MissingEntity)));
    let mut again = Box::pin(album.artist()?.into_future());
    assert!(futures::poll!(&mut again).is_pending());
    writer.insert((id, Artist { name: "Again".into() })).await?;
    assert!(futures::poll!(&mut again).is_pending());
    writer.sign_now().await?;
    assert_eq!(again.now_or_never().expect("a later write restores the target")?.name()?, "Again");
    writer.finish().await?;
    while reader.events().next().await?.is_some() {}
    Ok(())
}

#[tokio::test]
async fn external_reference_waits_for_the_terminator_and_can_be_cancelled() -> Result<(), Box<dyn std::error::Error>> {
    use std::future::IntoFuture;
    let (writer, reader) = common::test_stream();
    let outside = durable(99);
    writer.insert_entry_point(Album { title: "Showbiz".into(), artist: Ref::new(outside), previous: None }).await?;
    let album = reader.entry_point::<Album>().await?;
    assert!(album.artist()?.into_future().now_or_never().is_none());
    writer.finish().await?;
    assert!(matches!(album.artist()?.await, Err(Error::MissingEntity)));
    assert!(reader.is_complete());
    assert!(matches!(album.artist()?.get(), Err(Error::MissingEntity)));
    Ok(())
}

#[tokio::test]
async fn queued_writes_keep_one_live_entity_until_the_last_delivery() -> Result<(), Box<dyn std::error::Error>> {
    let (writer, reader) = common::test_stream();
    let id = durable(57);
    let mut first = reader.observe();
    let mut second = reader.observe();
    let mut drainer = reader.drain();
    writer.insert((id, Artist { name: "Draft".into() })).await?;
    let view = first.next().await?.unwrap().cast::<Artist>()?;
    writer.insert((id, Artist { name: "Muse".into() })).await?;
    let latest = first.next().await?.unwrap();
    assert_eq!(latest.identity(), view.identity());
    assert_eq!(view.name()?, "Muse");
    drop((first, latest, view));
    for _ in 0..2 {
        assert_eq!(drainer.next().await?.unwrap().get::<Artist>()?.name, "Muse");
    }
    // The slower observer still owns both deliveries of the current state.
    let artist = second.next().await?.unwrap();
    assert_eq!(artist.get::<Artist>()?.name, "Muse");
    drop((artist, second));
    let lookup = Ref::<Artist>::new(id);
    assert!(lookup.get(&reader).now_or_never().is_none());
    writer.insert((id, Credit { credited_as: "New".into() })).await?;
    let next = drainer.next().await?.unwrap();
    assert!(!next.has::<Artist>()?);
    assert_eq!(next.get::<Credit>()?.credited_as, "New");
    drop(next);
    writer.finish().await?;
    assert!(drainer.next().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn anonymous_target_returns_after_draining_and_old_references_follow_it() -> Result<(), Box<dyn std::error::Error>> {
    use std::future::IntoFuture;
    let (writer, reader) = common::test_stream();
    let slot = writer.reserve().await?;
    writer.insert_entry_point(Album { title: "Live".into(), artist: slot.r(), previous: None }).await?;
    let album = reader.entry_point::<Album>().await?;
    let reference = album.artist()?;
    assert!(matches!(reference.get(), Err(Error::MissingEntity)));
    let mut drain = reader.drain();
    drop(drain.next().await?.unwrap());
    writer.fill(slot, Artist { name: "First".into() }).await?;
    drop(drain.next().await?.unwrap());
    assert!(matches!(reference.get(), Err(Error::MissingEntity)));
    let mut pending = Box::pin(reference.into_future());
    assert!(futures::poll!(&mut pending).is_pending());
    writer.fill(slot, Artist { name: "Second".into() }).await?;
    let artist = pending.now_or_never().expect("a new write should resume the lookup")?;
    assert_eq!(artist.name()?, "Second");
    assert_eq!(album.artist()?.get()?.name()?, "Second");
    drop(drain.next().await?.unwrap());
    drop(artist);
    assert!(matches!(album.artist()?.get(), Err(Error::MissingEntity)));
    writer.finish().await?;
    assert!(drain.next().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn identified_slot_waits_for_the_first_record_of_a_fresh_reader() -> Result<(), Box<dyn std::error::Error>> {
    let id = ankurah_stream::StreamId::random();
    let writer = Writer::in_memory(&signer());
    writer.set_id(id).await?;
    let reference = writer.insert(Artist { name: "Muse".into() }).await?.r::<Artist>();
    let bytes = writer.finish().await?;
    let reader = Reader::new(bytes.as_slice()).with_required_signer(&signer().verifying_key())?;
    assert_eq!(reference.get(&reader).await?.name()?, "Muse");
    for other in [None, Some(ankurah_stream::StreamId::random())] {
        let writer = Writer::in_memory(&signer());
        if let Some(id) = other {
            writer.set_id(id).await?;
        }
        writer.insert(Artist { name: "unrelated".into() }).await?;
        let reader = Reader::new(Cursor::new(writer.finish().await?));
        assert!(matches!(reference.get(&reader).await, Err(Error::ForeignReference)));
    }
    Ok(())
}
