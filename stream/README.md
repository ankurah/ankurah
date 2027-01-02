# Ankurah Stream

A stream carries entities and the relationships between them. Send a whole
graph or just the part a recipient needs. The reader can accumulate that
subgraph in memory or process entities as they arrive and release them.

The sender can designate one entity as the **entry point** for following
references. A list of independent entities needs no entry point.

Use `Writer::new(sink)` and `Reader::unsigned(source)` to exchange
records over a trusted connection without a signing key. Signatures are
optional. They are useful when someone needs to check who endorsed the
content independently of the connection. Both modes use the same entity,
component, reference and ending records.

## Explore stream shapes

Arrows show references. The bottom row shows stream order.

```text
   Tree           Diamond           List

     A               A            A  B  C  D
   ↙   ↘           ↙   ↘
  B     C         B     C
  ↓                ↘   ↙
  D                  D

 A B C D          A B C D         A B C D
```

- **Tree.** Start at A. Save each parent's child references, then `take()`
  and drop the parent. With visits in stream order, the reader needs only
  one entity in memory at a time.
- **Diamond.** B and C both point to D. Keep D for the second path. If you
  release it after the first visit, `get()` misses and awaiting the reference
  waits for another write to D or the end of the stream.
- **List.** Use `reader.drain()` and drop each item as you go. The writes
  supply the order. The items need no references to one another.

## Send an album and read its artist

Here the album is the entry point. Both entities are anonymous. We insert
the artist first and use its handle to refer to it from the album.
The two [mints](https://github.com/ankurah/ankurah/blob/main/evpack-cli/README.md) define the components and their
properties. They give Core and the stream the same IDs for those definitions.

```rust
# use ankurah::{Component, Ref};
# use ankurah::stream;
# use futures::executor::block_on;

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

# fn main() -> Result<(), Box<dyn std::error::Error>> { block_on(async {
// Send the album.
let writer = stream::Writer::new(Vec::new());
let artist = writer.insert(Artist { name: "Muse".into() }).await?;
writer.insert_entry_point(
    Album { name: "Absolution".into(), artist: artist.r() }, // Or a tuple of components
).await?;
let bytes = writer.finish().await?;

// Read the album and follow its reference to the artist.
let reader = stream::Reader::unsigned(bytes.as_slice());
let album = reader.entry_point::<Album>().await?;
let artist = album.artist()?.await?;
assert_eq!(album.name()?, "Absolution");
assert_eq!(artist.name()?, "Muse");
# assert_eq!(album.materialize()?.name, "Absolution");
# assert!(album.artist()?.id().is_err());
# Ok(())
# }) }
```

The reader stops as soon as the sender designates the entry point. The album
can already refer to the artist because the artist arrived first. Read
through the ending when you need to establish that the stream is complete.

The default features of `ankurah` include everything used here. To build
without Core, set `default-features = false` and enable `["derive", "stream"]`.

## Read while the writer is still open

This time the artist is the entry point. While the reader holds a view of
Muse, the writer sends an album and adds a `FeaturedAlbum` component to Muse.
The reader waits for that component and follows its reference to the album.

```rust
# use ankurah::{Component, Ref, stream};
# use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};
# #[derive(Component)]
# #[component(mint = "../examples/artist.evpack")]
# pub struct Artist { name: String }
# #[derive(Component)]
# #[component(mint = "../examples/album.evpack")]
# pub struct Album { name: String, artist: Ref<Artist> }
#[derive(Component)]
#[component(mint = "../examples/featured_album.evpack")]
pub struct FeaturedAlbum {
    album: Ref<Album>,
}

# fn main() -> Result<(), Box<dyn std::error::Error>> { futures::executor::block_on(async {
# let (output, input) = tokio::io::duplex(4096);
# let (sink, source) = (output.compat_write(), input.compat());
// Connect the writer and reader to opposite ends of a pipe.
let writer = stream::Writer::new(sink);
let reader = stream::Reader::unsigned(source);

let artist = writer.insert_entry_point(Artist { name: "Muse".into() }).await?;
let muse = reader.entry_point::<Artist>().await?;
assert!(!muse.has::<FeaturedAlbum>()?);

let album = writer.insert(Album {
    name: "Absolution".into(), artist: artist.r(),
}).await?;
artist.add_components(FeaturedAlbum { album: album.r() }).await?;

let featured = reader.wait_for::<FeaturedAlbum>(&muse).await?;
assert!(muse.has::<FeaturedAlbum>()?);
let album = featured.album()?.await?;
assert_eq!(album.name()?, "Absolution");
# assert_eq!(album.artist()?.await?.name()?, "Muse");
# assert!(!reader.is_complete());
writer.finish().await?;
# while reader.events().next().await?.is_some() {}
# assert!(reader.is_complete());
# Ok(())
# }) }
```

The same `muse` view sees the addition as the reader advances. Each update
becomes visible as soon as the complete write arrives. The writer can stay open.

## Choose what to include

Both `insert` and `insert_entry_point` return an untyped `StreamEntity`, as do the
reader's entity iterators. On either side, use `entity.identity()`, `entity.entity_id()`
or `entity.r()` to refer to it. Writer handles can send updates. Reader handles
can read properties and cast to typed views.

Both insertion methods accept one argument.

- Pass `artist` or `(artist, label)` to create one anonymous entity.
- Pass `(id, artist)` or `(id, (artist, label))` to give that entity an ID.
- Pass `&view` to copy the current values of one component from Core or
  another reader. An identified entity keeps its ID. An anonymous entity
  gets a fresh slot in this stream.

References to identified entities keep their IDs. If a copied component
references an anonymous entity in another stream, insertion returns
`Error::ForeignReference`. Materialize the component and replace those
references with handles from the destination writer before inserting it.

- Use `insert_entry_point` when you know which entity to start from. You can
  also call `set_entry_point(&handle)` on an entity you already inserted.
  A stream can have at most one entry point.
- Keep the handle to write more components with `add_components`. For an
  identified entity you can also call `insert((id, component))` again.
  Both supply fields for that same entity.

To send the album first, reserve the artist’s slot with
`let artist = writer.reserve().await?;`. Use `artist.r()` in the album,
then call `writer.fill(artist, component).await?` when the artist is ready.
Reservations allocate local names without sending a record. You can write
them in any order. For an artist with an entity ID, use `Ref::new(id)`
directly. Both kinds of reference can point to an entity yet to arrive.

By default, each read gives anonymous references a fresh scope. To compare
references to the same slot across reads, call
`writer.set_id(StreamId::random()).await?` before reserving a slot, inserting
an entity or signing. The reader reports the ID first, and `graph.stream_id()` returns
it later. Use a fresh ID for each distinct stream. Reusing one can make
unrelated slots compare equal. The entities themselves remain anonymous.

## Update an entity

Call `add_components` again with the same component to change its fields.
For example, if the sender corrects an artist's name, the next call to
`muse.name()?` returns the correction once the reader processes that write.
An `Artist` you already materialized keeps its earlier values.

Components on the same entity share a value for each property ID. A later
write through any of those components updates all of them. Within one call,
each component can appear once. When several components supply the same
property, the last value in tuple order wins. For example, if `Artist.name`
and `Credit.name` share a property ID, writing `(Artist { name: "A".into() },
Credit { name: "B".into() })` sets both to `"B"`. An optional field set to
`None` leaves the previous value in place. There is no clear operation.

[Version 2](WIRE.md) sends a shared field once per write. It can also
reuse the layout of a preceding single-component write. The reader needs
only the layout to interpret the next record, so it can release the
previous values immediately. Both endpoints must use the same version.

A reference getter like `album.artist()?` captures the current target.
If the sender changes the artist, call the getter again for the new target.

## Choose when to read

A reader and its clones share one stream and one graph. Reading through
any handle updates all live views. Configure the reader before you clone
it or start reading.

- `reader.entry_point::<Artist>().await?` waits for the entry point.
  It must already have the requested component. Asking again returns the
  resident entity or waits for a new write if it was released. If the stream ends without an entry point,
  the call returns `Error::MissingEntity`.
- `reader.wait_for::<FeaturedAlbum>(&muse).await?` advances the stream until
  that component is available on Muse. If you only want to check what has
  arrived, use `muse.has::<FeaturedAlbum>()?` or `muse.cast::<FeaturedAlbum>()?`.
  If the component is present, `wait_for` returns immediately.
- `reader.observe()` yields the affected entity once for each subsequent write.
  Each observer has its own position. Observing leaves the entities available.
- `reader.drain()` first takes untaken entities already in memory in arrival
  order, then yields one entity per write. Concurrent drainers split the work.
- `reader.events()` reads individual events in stream order. Call
  `events.next().await?` on the returned cursor. All reader handles share
  this position. Advancing the stream through other methods skips those events.
  `Event::Write` carries the fields supplied by one write.
  `Event::Complete` marks the end of the stream.
- `reader.graph()` shares the graph as it grows. Its lookups only inspect
  resident entities and never advance the stream.
- `reader.read_all().await?` reads the rest of the stream and returns that
  same graph and the source positioned just after the stream. Drop other
  reader handles first. Views you already hold see the remaining writes.

Both `observe` and `drain` yield live, untyped entities. Use
`entity.has::<Artist>()?` to check for a component, or
`entity.cast::<Artist>()?` to get a typed view. Subsequent writes update
the view. If several writes to the same entity have arrived, each delivery
shows the latest state. Use `events` for the exact contents of each write.
Unread deliveries keep entities alive. Drop idle iterators to release them.

By default, data is available as soon as it arrives. With
`with_required_signer`, the reader buffers each batch until the trusted key
signs it. Views see the whole batch together, even if you have only taken its
first event. A checkpoint or the signature at the end can release a batch.
A signature covers only the data that precedes it. Your application decides
which keys to trust and how to prevent replay.

## Observe a view

With the default `ankurah` features, stream views implement `Signal` and
`Subscribe`. To use them without Core, enable `["derive", "stream", "signals"]`.
Reading a field in an observer tracks the entity automatically. A subscription
can outlive the caller, so use an owned input such as `Cursor::new(bytes)`
or another source valid for `'static`.

Import `ankurah::signals::Subscribe` and call `muse.subscribe(listener)` to
receive the live artist view when its entity changes. Keep the returned
guard for as long as you want updates. The subscription keeps a view alive.

All component views of one entity share a signal. Advancing the reader
through any handle triggers the callbacks. With a required signer, each
affected entity notifies once after the entire verified batch is visible.
Subscribing alone does not advance the stream.

## Choose what to keep

Ordinary traversal keeps the entity available for other paths through the
graph. For example, two albums may refer to the same artist.

- `album.artist()?.get()?` reads the artist immediately. If the artist is
  absent, it returns `Error::MissingEntity` without reading any bytes.
- `album.artist()?.await?` reads until the artist is available or the stream
  ends. The reader treats a dropped artist the same as one that has yet to
  arrive. On an open stream the wait can last indefinitely.
- `album.artist()?.await?.take()` returns the same view and marks the artist
  for release when its last view and queued delivery are gone. You can also
  call `take()` after a synchronous lookup or on the entry point.

A later write to a released entity starts with only the supplied fields.
Keep a view alive if you need its previous values. Keep a reader handle alive
to read more bytes. Finishing the stream leaves the same graph in place.
An entity you took and released stays absent until another write arrives.

Waiting for a target does not reserve it. If a concurrent drainer releases
it before the lookup gets a view, the lookup waits for another write or the
end of the stream. Keep polling a pending read or drop its future so other
tasks can use the cursor.

For a long list, consume `drain()` and drop each item as you go. For a
tree, send parents before their children in the order you plan to traverse.
Take each parent, save its child references, and drop the parent before
awaiting a child. Waiting for a distant target can bring unrelated entities
into memory. A reference alone keeps no target alive.

Use `album.materialize()?` to get an `Album` with a plain `Ref<Artist>`.
Use `artist_ref.get(&reader).await?` to wait for the artist and get a typed
view. On a live or completed graph, `graph.resolve(&artist_ref)?` returns
an untyped view immediately if the target is resident. Views obtained from
the graph see subsequent updates. Their reference getters can only follow
resident targets, even when awaited. After you release the reader, existing
views and captured references still see resident entities.

On an untyped entity, `entity.get::<Album>()?` returns the album.
Use `entity.get_opt::<Album>()?` when the component may be absent.
If an entity has other components marked `must_understand`, a single view
cannot read it. Request all required components together, for example with
`entity.get::<(Album, Label)>()?`.

## Exchange entities with Core

To write a Core view, use `writer.insert(&album).await?` or
`writer.insert_entry_point(&album).await?`. Both preserve the entity ID.
To write several components together, cast a Core view to a tuple of views
of the same entity. The writer rejects tuples that mix entities or transaction copies.

Use `let views = artist.cast::<(ArtistView, LabelView)>()?;` followed by
`writer.insert(&views).await?` or `writer.insert_entry_point(&views).await?`.

Copying a view creates a new write. The outgoing component declaration
sets `must_understand`. To preserve the sender’s requirements and signatures
exactly, forward the original bytes.

To save a stream entity in Core, import `ankurah::core::stream::StreamEntityExt`.

- `album.save(&trx).await?` saves a typed stream view and returns a Core view.
- `entity.save_components::<(Artist, Label)>(&trx).await?` selects components
  on one entity and returns both Core views.

Saving an anonymous entity creates a new Core entity. For an entity with an ID, Core
returns the existing views and leaves their values unchanged. Saving fails if
Core cannot find the entity or any selected component. Use
`entity.save_with::<Artist>(&trx, |artist| ...).await?` to edit an existing
artist. The callback runs only for existing entities. Commit the transaction
yourself. Neither saving nor inserting a view follows references.

Core stores the reference even when the target is a slot. You can read the
reference back, but following it through Core returns `UnresolvedReference`.
Use the original graph to follow a local reference. For an identified stream,
you can also reopen that stream and resolve the slot there.

When creating a record, Core rejects duplicate components and shared
property IDs, even if the values agree.

### Component identity

Share each component’s mint file between the sender and receiver. Readers
and writers take component and property IDs directly from the compiled
descriptors. They need no node or catalog. You can also inspect raw IDs and
values without having the component declarations.

## Stream to a file or connection

`Writer::new(sink)` writes to any `futures::io::AsyncWrite`, including
a `Vec<u8>`. Ordinary inserts flush immediately. For a run of ready items,
`insert_deferred` writes each one and lets the sink coalesce bytes until the
window fills. Call `flush_checkpoint()` before waiting for a response.
The unsigned reader never waits for a signature. It checks record structure,
ending counters and the terminator. Those checks detect truncation but cannot
authenticate the sender or detect all changes to payloads. The graph reader
still reports a content digest via `boundary()`.

For an ordered list of independent records, set a stream ID and use
`ListReader::unsigned(source, limits)`. It decodes one insertion at a time,
without a graph, transcript hash or checkpoint queue. It accepts consecutive
anonymous slots and an optional entry flag on the first insertion. A caller
can discard each view after use. Read through `None` to check completion.

When you only need one typed result from a list item, call
`view.into_components::<Artist>()?` or
`view.into_components::<(Artist, Credit)>()?`. This consumes the view and
lets derived components take ownership of strings and byte vectors. For a
shared field, earlier components get copies and the last one takes the
original. Use `view.get::<Artist>()?` to keep reading the same view.

## Signing a stream

Choose the mode before reading any bytes. A different header byte lets either
reader reject the other mode before publishing writes. It does not establish
trust. Never fall back to unsigned decoding after a signature error.

`Writer::in_memory(&signer)` collects the bytes in a `Vec<u8>` and signs
at the end. For a file or connection, pass a `futures::io::AsyncWrite` sink,
the signing key, and a schedule to `Writer::signed`. Each insertion waits for
the sink to accept its bytes. The writer flushes at checkpoints and finish.

`SigningSchedule::OnFinish` is the default. Use `SigningSchedule::EACH`
to sign each update, or `SigningSchedule::Every(n)` with a `NonZeroUsize`
for a longer interval. Each insert, `add_components` or separate entry point
designation counts once. A checkpoint flushes the output so a waiting reader
can proceed. The default limit of 1,024 signatures includes the final
signature. For longer streams, increase the interval or raise the limit on
both ends.

For independently consumable signed records, use `ListReader::signed` with an expected
stream ID and verifying key. It accepts consecutive anonymous insertions,
an optional entry point on the first insertion, and a checkpoint after
each write. It releases verified views in order without building a graph.
Only a valid signed ending and terminator produce `None`.

To share the cost of signing, choose a `CheckpointWindow::new(writes, bytes)`
and set `ListReader::with_window` on the reader. Use
`writer.insert_deferred(item, window).await?` on ready items. The writer
writes immediately and signs when a write reaches either threshold.
Call `writer.flush_checkpoint().await?` before waiting on the peer and
before `finish`. A final signature alone cannot release pending list items.
A receiver with a smaller window can reject the stream.

`with_required_signer` gates publication of the preceding records. A key
can sign a checkpoint without signing the end. To require that key to endorse
the complete message, call `graph.require_final_signature(&key)?` after
`read_all` and before acting on the contents.

Calling `finish` immediately prevents further writes, even through cloned
handles. Await it to write the ending and any required signatures, flush
the output, and get the open sink back. Use `finish_with_signers` to add other signers alongside
the writer's own key.

If finishing fails, `FinishError` returns the sink with potentially partial
output. Canceling an accepted write makes the writer unusable. Canceling
`finish` drops the sink once pending writes release it. You can cancel a
reader wait and resume on any handle. The reader keeps partial records and
batches awaiting verification. Events already consumed stay consumed.

Set `with_limits` on the writer or reader before starting to bound frame
sizes, total bytes, dictionary entries, entity writes, components, properties,
and signatures. The writer reserves space for the ending, a final signature
and the terminator. Repeated writes count toward the same limits.

The reader keeps the schema dictionary, signatures, records awaiting
verification, live entities and unread deliveries. It keeps no history of
discarded entities. A slow observer, a long wait for a signature or an
application that holds views can still cause a backlog.

See [the wire format](WIRE.md) for record framing and signature coverage.
