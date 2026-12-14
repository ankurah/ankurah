mod common;
use ankurah::stream::{self, SigningKey, SigningSchedule};
use ankurah::{Component, Ref};
use common::test_stream;
use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};

#[derive(Component)]
#[component(mint = "../examples/artist.evpack")]
pub struct Artist {
    name: String,
}

#[derive(Component)]
#[component(mint = "../examples/album.evpack")]
pub struct Album {
    name: String,
    artist: Ref<Artist>,
}

#[tokio::test]
async fn send_an_album_and_read_its_artist() -> Result<(), Box<dyn std::error::Error>> {
    let signer = SigningKey::from_bytes(&[42; 32]);

    let writer = stream::Writer::in_memory(&signer);
    let artist = writer.insert(Artist { name: "Muse".into() }).await?;

    writer.insert_entry_point(Album { name: "Absolution".into(), artist: artist.r() }).await?;
    let bytes = writer.finish().await?;

    // Read the album and follow its reference to the artist.
    let reader = stream::Reader::new(bytes.as_slice());
    let album = reader.entry_point::<Album>().await?;
    let artist = album.artist()?.await?;
    assert_eq!(album.name()?, "Absolution");
    assert_eq!(artist.name()?, "Muse");
    assert_eq!(album.materialize()?.name, "Absolution");
    assert!(album.artist()?.id().is_err());
    Ok(())
}

#[tokio::test]
async fn basic_stream() -> Result<(), Box<dyn std::error::Error>> {
    let (writer, reader) = test_stream();
    let sender = tokio::spawn(async move {
        for i in 1..=100 {
            writer.insert(Artist { name: format!("Artist {i}") }).await?;
        }
        writer.finish().await.map_err(|e| e.error)
    });

    // Each entity drops at the end of its iteration. If the reader falls
    // behind, the pipe fills and the writer waits.
    let mut artists = reader.drain();
    let mut received = 0;
    while let Some(entity) = artists.next().await? {
        received += 1;
        assert_eq!(entity.get::<Artist>()?.name, format!("Artist {received}"));
    }
    sender.await??;
    assert_eq!(received, 100);
    Ok(())
}

#[derive(Component)]
#[component(mint = "../examples/featured_album.evpack")]
pub struct FeaturedAlbum {
    album: Ref<Album>,
}

#[tokio::test]
async fn read_while_the_writer_is_still_open() -> Result<(), Box<dyn std::error::Error>> {
    let signer = SigningKey::from_bytes(&[42; 32]);
    let trusted_key = signer.verifying_key();
    let (sink, source) = tokio::io::duplex(4096);

    let writer = stream::Writer::new(sink.compat_write(), &signer, SigningSchedule::Every(1));
    let reader = stream::Reader::new(source.compat()).with_required_signer(&trusted_key)?;

    // Observe each write without taking the entity from the reader.
    let mut entities = reader.observe();
    let observer = tokio::spawn(async move {
        let mut seen = Vec::new();
        while let Some(entity) = entities.next().await? {
            seen.push(entity.identity());
            if let Some(artist) = entity.get_opt::<Artist>()? {
                println!("Artist: {}", artist.name);
            } else if let Some(album) = entity.get_opt::<Album>()? {
                println!("Album: {}", album.name);
            }
        }
        Ok::<_, stream::Error>(seen)
    });

    let artist = writer.insert_entry_point(Artist { name: "Muse".into() }).await?;
    let muse = reader.entry_point::<Artist>().await?;
    assert!(!muse.has::<FeaturedAlbum>()?);

    let album = writer.insert(Album { name: "Absolution".into(), artist: artist.r() }).await?;
    artist.add_components(FeaturedAlbum { album: album.r() }).await?;

    let featured = reader.wait_for::<FeaturedAlbum>(&muse).await?;
    assert!(muse.has::<FeaturedAlbum>()?);
    let album = featured.album()?.await?;
    assert_eq!(album.name()?, "Absolution");
    assert_eq!(album.artist()?.await?.name()?, "Muse");
    assert!(!reader.is_complete());

    writer.finish().await?;
    assert_eq!(observer.await??, [muse.identity(), album.identity(), muse.identity()]);
    assert!(reader.is_complete());
    Ok(())
}
