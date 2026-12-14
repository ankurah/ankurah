use super::*;
use ankurah_signals::{CallbackObserver, Signal, Subscribe};
use std::sync::mpsc::channel;

#[tokio::test]
async fn subscriptions_see_one_complete_change_per_verified_batch() -> Result<(), Box<dyn std::error::Error>> {
    let writer = Writer::in_memory(&signer());
    let entry = writer.insert_entry_point(Artist { name: "First".into() }).await?;
    let other = writer.insert(Artist { name: "Other".into() }).await?;
    writer.sign_now().await?;
    other.add_components(Artist { name: "Unrelated".into() }).await?;
    writer.sign_now().await?;
    entry.add_components(Artist { name: "Second".into() }).await?;
    writer.sign_with(&support::key(4)).await?;
    entry.add_components(Credit { credited_as: "Third".into() }).await?;
    writer.sign_now().await?;
    entry.add_components(Artist { name: "Fourth".into() }).await?;
    let reader = Reader::new(Cursor::new(writer.finish().await?)).with_required_signer(&signer().verifying_key())?;
    let artist = reader.entry_point::<Artist>().await?;
    let (tx, rx) = channel();
    let cursor = reader.clone();
    let guard = artist.subscribe(move |view: ArtistStreamView| {
        // Both the graph and the stream cursor must be usable inside a listener.
        assert!(cursor.boundary().now_or_never().is_some());
        let credit = view.cast::<Credit>().unwrap();
        assert_eq!(view.broadcast_id(), credit.broadcast_id());
        tx.send((view.name().unwrap(), credit.credited_as().unwrap())).unwrap();
    });
    assert!(rx.try_recv().is_err());
    assert!(matches!(reader.events().next().await?, Some(Event::Write { .. })));
    assert!(rx.try_recv().is_err());
    let credit = reader.wait_for::<Credit>(&artist).await?;
    assert_eq!(rx.try_recv()?, ("Third".into(), "Third".into()));
    assert!(rx.try_recv().is_err());
    drop(guard);
    while reader.events().next().await?.is_some() {}
    assert_eq!(credit.credited_as()?, "Fourth");
    assert!(rx.try_recv().is_err());
    Ok(())
}

#[tokio::test]
async fn observer_follows_the_current_reference_and_releases_the_old_dependency() -> Result<(), Box<dyn std::error::Error>> {
    let writer = Writer::in_memory(&signer());
    let first = writer.insert(Artist { name: "First".into() }).await?;
    let second = writer.insert(Artist { name: "Second".into() }).await?;
    let album = |artist| Album { title: "Live".into(), artist, previous: None };
    let entry = writer.insert_entry_point(album(first.r())).await?;
    entry.add_components(album(second.r())).await?;
    first.add_components(Artist { name: "Old target".into() }).await?;
    second.add_components(Credit { credited_as: "New credit".into() }).await?;
    let bytes = writer.finish().await?;
    let reader = Reader::new(Cursor::new(bytes));
    let album = reader.entry_point::<Album>().await?;
    let (tx, rx) = channel();
    let observer = CallbackObserver::new(Arc::new(move || {
        let artist = album.artist().unwrap().get().unwrap();
        tx.send((artist.name().unwrap(), artist.has::<Credit>().unwrap())).unwrap();
    }));
    observer.trigger();
    while reader.events().next().await?.is_some() {}
    assert_eq!(rx.try_iter().collect::<Vec<_>>(), [("First".into(), false), ("Second".into(), false), ("New credit".into(), true)]);
    Ok(())
}

#[tokio::test]
async fn a_subscription_keeps_a_taken_view_alive_until_unsubscribe() -> Result<(), Box<dyn std::error::Error>> {
    let writer = Writer::in_memory(&signer());
    let entry = writer.insert_entry_point(Artist { name: "First".into() }).await?;
    entry.add_components(Artist { name: "Second".into() }).await?;
    let bytes = writer.finish().await?;
    let reader = Reader::new(Cursor::new(bytes));
    let artist = reader.entry_point::<Artist>().await?.take();
    let (tx, rx) = channel();
    let guard = artist.subscribe(tx);
    drop(artist);
    reader.events().next().await?;
    assert_eq!(rx.try_recv()?.materialize()?.name, "Second");
    drop(guard);
    assert!(matches!(reader.entry_point::<Artist>().await, Err(Error::MissingEntity)));
    Ok(())
}

#[tokio::test]
async fn a_bad_signature_cannot_notify_an_observer() -> Result<(), Box<dyn std::error::Error>> {
    let writer = Writer::in_memory(&signer());
    let entry = writer.insert_entry_point(Artist { name: "Signed".into() }).await?;
    writer.sign_now().await?;
    entry.add_components(Artist { name: "Rejected".into() }).await?;
    let mut bytes = writer.finish().await?;
    let signature = support::frames(&bytes).into_iter().rfind(|r| bytes[r.start] == 128).unwrap();
    bytes[signature.end - 1] ^= 1;
    let reader = Reader::new(bytes.as_slice()).with_required_signer(&signer().verifying_key())?;
    let artist = reader.entry_point::<Artist>().await?;
    let _guard = artist.listen(Arc::new(|_| panic!("unverified update")));
    assert!(matches!(reader.events().next().await, Err(Error::InvalidSignature)));
    assert_eq!(artist.name()?, "Signed");
    Ok(())
}

#[test]
fn dropping_the_last_pin_can_release_a_listener_that_holds_a_sibling() {
    use std::time::Duration;
    // An unread observer or drainer can own the last pin as well as a view.
    for queue in ["view", "observer", "drainer"] {
        let (tx, rx) = channel();
        let worker = std::thread::spawn(move || {
            block_on(async move {
                let writer = Writer::in_memory(&signer());
                writer.insert_entry_point(Artist { name: "First".into() }).await.unwrap();
                writer.insert(Artist { name: "Other".into() }).await.unwrap();
                let reader = Reader::new(Cursor::new(writer.finish().await.unwrap()));
                let pending = match queue {
                    "observer" => Some(reader.observe()),
                    "drainer" => Some(reader.drain()),
                    _ => None,
                };
                let graph = reader.graph();
                while reader.events().next().await.unwrap().is_some() {}
                let first = graph.entry_point().unwrap().take();
                let sibling = graph.entities().nth(1).unwrap().take();
                let guard = first.listen(Arc::new(move |_| {
                    std::hint::black_box(&sibling);
                }));
                drop(first);
                drop(pending);
                assert_eq!(graph.entities().len(), 0);
                drop(guard);
                tx.send(()).unwrap();
            })
        });
        rx.recv_timeout(Duration::from_secs(5)).expect("listener destruction must be able to re-enter the graph");
        worker.join().unwrap();
    }
}
