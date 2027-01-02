mod decoder;
mod list;
use crate::{
    graph::Cursor, signal::Changes, signature::Boundary, target::SlotScope, wire::Limits, Error, Event, Graph, ReadAccess, StreamComponent,
    StreamEntity, VerifyingKey,
};
use ankurah_core_types::{Ref, RefResolver, RefTarget, SyncRefResolver};
use decoder::Decoder;
use futures::{
    future::{select, BoxFuture, Either},
    io::AsyncRead,
    lock::Mutex,
};
pub use list::ListReader;
use std::{
    future::{ready, Ready},
    marker::PhantomData,
    sync::{Arc, Weak},
};

/// Read a stream as it arrives. Clones share one stream and one graph.
/// Views see updates as any handle advances the stream. Canceling a wait
/// preserves partial records and any records awaiting a signature. Keep polling
/// a pending read or drop its future so another task can use the shared cursor.
pub struct Reader<'source, R> {
    stream: Arc<Stream<R>>,
    // Views may live as long as the input source, independently of a reader borrow.
    source: PhantomData<&'source ()>,
}

struct Input<R> {
    decoder: Decoder<R>,
    // Events already applied to the graph but not yet returned by events().
    unread: std::collections::VecDeque<Event>,
}
struct Stream<R> {
    input: Mutex<Input<R>>,
    changed: event_listener::Event,
    // Views can read the graph while a different task waits for more bytes.
    graph: Graph,
}

impl<R> Clone for Reader<'_, R> {
    fn clone(&self) -> Self { Self { stream: self.stream.clone(), source: PhantomData } }
}

/// A view keeps the graph alive even after the reader returns its source.
/// Only a pending lookup needs to keep the shared cursor alive.
#[doc(hidden)]
#[derive(Clone)]
pub struct ReaderResolver<'source> {
    pub(crate) graph: Graph,
    reader: Option<Weak<dyn Drive + 'source>>,
}

impl ReaderResolver<'static> {
    pub(crate) fn resident(graph: Graph) -> Self { Self { graph, reader: None } }
}

// Erase the source type so that all readers produce the same generated view types.
trait Drive: Send + Sync {
    fn wait_for_target(&self, target: RefTarget) -> BoxFuture<'_, Result<(), Error>>;
}

impl<R: AsyncRead + Unpin + Send> Drive for Stream<R> {
    fn wait_for_target(&self, target: RefTarget) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            self.advance_until(|| {
                let state = self.graph.read();
                match state.entity(target) {
                    Ok(_) => Ok(Some(())),
                    Err(Error::MissingEntity) if !state.is_complete() => Ok(None),
                    Err(error) => Err(error),
                }
            })
            .await?
            .ok_or(Error::MissingEntity)
        })
    }
}

impl<'source, C: StreamComponent<'source>> SyncRefResolver<C> for ReaderResolver<'source> {
    fn resolve_ref_sync(&self, reference: Ref<C>) -> Self::Output { C::view_in(self, reference) }
}

impl<'source, C: StreamComponent<'source>> RefResolver<C> for ReaderResolver<'source> {
    type Output = Result<C::View, Error>;
    type Future = Either<Ready<Self::Output>, BoxFuture<'source, Self::Output>>;
    fn resolve_ref(&self, reference: Ref<C>) -> Self::Future {
        let result = self.resolve_ref_sync(reference);
        if !matches!(result, Err(Error::MissingEntity)) {
            return Either::Left(ready(result));
        }
        let Some(reader) = self.reader.as_ref().and_then(Weak::upgrade) else {
            return Either::Left(ready(result));
        };
        let resolver = self.clone();
        Either::Right(Box::pin(async move {
            loop {
                reader.wait_for_target(reference.target()).await?;
                // A concurrent drainer can release the target before we pin it.
                // Wait for its next write in that case.
                match resolver.resolve_ref_sync(reference) {
                    Err(Error::MissingEntity) => continue,
                    result => return result,
                }
            }
        }))
    }
}

impl<'source, R: AsyncRead + Unpin + Send + 'source, C: StreamComponent<'source>> RefResolver<C> for Reader<'source, R> {
    type Output = Result<C::View, Error>;
    type Future = <ReaderResolver<'source> as RefResolver<C>>::Future;
    fn resolve_ref(&self, reference: Ref<C>) -> Self::Future { self.resolver().resolve_ref(reference) }
}

impl<'source, R: AsyncRead + Unpin + Send + 'source, C: StreamComponent<'source>> SyncRefResolver<C> for Reader<'source, R> {
    fn resolve_ref_sync(&self, reference: Ref<C>) -> Self::Output { self.resolver().resolve_ref_sync(reference) }
}

/// The shared event cursor returned by [`Reader::events`].
pub struct Events<'a, R>(&'a Stream<R>);

impl<R: AsyncRead + Unpin> Events<'_, R> {
    /// Read the next event in stream order, or `None` after completion.
    pub async fn next(&mut self) -> Result<Option<Event>, Error> { self.0.next_event().await }
}

/// Live, untyped entities returned by [`Reader::observe`] or [`Reader::drain`].
pub struct Entities<'source, R> {
    reader: Reader<'source, R>,
    cursor: Cursor,
}

impl<'source, R: AsyncRead + Unpin + Send + 'source> Entities<'source, R> {
    /// Yield one live entity per write, in stream order. If several writes
    /// have arrived for the same entity, each view sees its latest values.
    pub async fn next(&mut self) -> Result<Option<StreamEntity<ReadAccess<'source>>>, Error> {
        let reader = &self.reader.stream;
        let target = reader.advance_until(|| Ok(reader.graph.write().next_delivery(&mut self.cursor))).await?;
        Ok(target.map(|target| StreamEntity::untyped(self.reader.resolver(), target)))
    }
}

impl<R> Drop for Entities<'_, R> {
    fn drop(&mut self) {
        // Drop any listener closures after unlocking, including on early exit.
        let retired = self.reader.stream.graph.write().unsubscribe(&mut self.cursor);
        drop(retired);
    }
}

impl<'source, R: AsyncRead + Unpin + 'source> Reader<'source, R> {
    /// Keep every entity and make it available as soon as it arrives.
    pub fn new(source: R) -> Self { Self::build(source, true) }

    /// Read only the unsigned format. The graph still has a content digest,
    /// but no signatures. The transport must provide any required integrity.
    pub fn unsigned(source: R) -> Self { Self::build(source, false) }

    fn build(source: R, signed: bool) -> Self {
        let scope = SlotScope::default();
        Self {
            stream: Arc::new(Stream {
                input: Mutex::new(Input { decoder: Decoder::new(source, scope, signed), unread: Default::default() }),
                changed: event_listener::Event::new(),
                graph: Graph::new(scope),
            }),
            source: PhantomData,
        }
    }

    fn configure(&mut self) -> Result<&mut Decoder<R>, Error> {
        let decoder =
            &mut Arc::get_mut(&mut self.stream).ok_or(Error::Invalid("configure the reader before cloning it"))?.input.get_mut().decoder;
        if !decoder.can_configure() {
            return Err(Error::Invalid("configure the reader before reading"));
        }
        Ok(decoder)
    }

    pub fn with_limits(mut self, limits: Limits) -> Result<Self, Error> {
        self.configure()?.set_limits(limits);
        Ok(self)
    }

    /// Wait for a signature from this key before making the preceding records visible.
    /// A checkpoint or a final signature suffices.
    pub fn with_required_signer(mut self, key: &VerifyingKey) -> Result<Self, Error> {
        self.configure()?.require_signer(key.to_bytes())?;
        Ok(self)
    }

    fn into_stream(self) -> Result<Stream<R>, Error> {
        Arc::try_unwrap(self.stream).map_err(|_| Error::Invalid("other reader handles still hold the stream"))
    }

    /// Take the source at its current position, discarding buffered events and partial records.
    /// Drop any other reader handles first. Views can outlive the reader.
    pub fn into_inner(self) -> Result<R, Error> { Ok(self.into_stream()?.input.into_inner().decoder.into_source()) }

    /// Share the graph as it grows. Views obtained from it can only follow resident references.
    pub fn graph(&self) -> Graph { self.stream.graph.clone() }

    pub fn is_complete(&self) -> bool { self.stream.graph.read().is_complete() }

    pub async fn boundary(&self) -> Boundary { self.stream.input.lock().await.decoder.boundary() }

    /// Read events from the current stream position. Reader clones share
    /// this cursor. Advancing through other methods also consumes events.
    pub fn events(&self) -> Events<'_, R> { Events(&self.stream) }

    /// Finish reading and return the same graph and the source just after the terminator.
    /// Drop other reader handles first. Existing views stay live and see the remaining writes.
    /// Entities already released by taking or draining are not reconstructed.
    pub async fn read_all(self) -> Result<(Graph, R), Error> {
        let stream = self.into_stream()?;
        stream.advance_until(|| Ok(None::<()>)).await?;
        Ok((stream.graph, stream.input.into_inner().decoder.into_source()))
    }
}

impl<'source, R: AsyncRead + Unpin + Send + 'source> Reader<'source, R> {
    fn resolver(&self) -> ReaderResolver<'source> {
        ReaderResolver { graph: self.graph(), reader: Some(Arc::downgrade(&self.stream) as Weak<dyn Drive + 'source>) }
    }

    /// Observe each subsequent write without taking the entity. Each
    /// observer keeps unread entities alive until it advances or is dropped.
    pub fn observe(&self) -> Entities<'source, R> {
        let cursor = self.stream.graph.write().observe();
        Entities { reader: self.clone(), cursor }
    }

    /// Take each resident, untaken entity once, then each incoming write.
    /// Drainers split the work. Taken entities are released after the last
    /// view or queued delivery drops.
    pub fn drain(&self) -> Entities<'source, R> {
        let cursor = self.stream.graph.write().drain();
        Entities { reader: self.clone(), cursor }
    }

    /// Wait for the entry point and view it through component `C`.
    /// If it was released, wait for a new write to the same target.
    /// Returns [`Error::MissingEntity`] if the stream ends without an entry point.
    pub async fn entry_point<C: StreamComponent<'source>>(&self) -> Result<C::View, Error> {
        let target = self.stream.advance_until(|| Ok(self.stream.graph.read().entry_point)).await?.ok_or(Error::MissingEntity)?;
        self.resolve_ref(Ref::<C>::from_target(target)).await
    }

    /// Advance this stream until `entity` has component `C`. Return the new view,
    /// or [`Error::MissingComponent`] if the stream ends before it arrives.
    pub async fn wait_for<C: StreamComponent<'source>>(&self, entity: &StreamEntity<ReadAccess<'source>>) -> Result<C::View, Error> {
        if !self.stream.graph.shares_state(entity.graph()) {
            return Err(Error::ForeignReference);
        }
        self.stream.advance_until(|| Ok(entity.has::<C>()?.then_some(()))).await?;
        self.resolve_ref_sync(entity.r::<C>())
    }
}

impl<R: AsyncRead + Unpin> Stream<R> {
    // Publish all records covered by a signature together before yielding the first event.
    async fn next_event(&self) -> Result<Option<Event>, Error> {
        let mut input = self.input.lock().await;
        if let Some(event) = input.unread.pop_front() {
            return Ok(Some(event));
        }
        let Some(changes) = self.advance(&mut input, true).await? else { return Ok(None) };
        let event = input.unread.pop_front();
        drop(input);
        self.notify(changes);
        Ok(event)
    }

    // Apply a signed group atomically. Only the event cursor needs the individual
    // records afterwards. Other lookups can move their values straight into the graph.
    async fn advance(&self, input: &mut Input<R>, keep_events: bool) -> Result<Option<Changes>, Error> {
        input.unread.clear();
        let Some(batch) = input.decoder.read_batch().await? else { return Ok(None) };
        let mut changes = Changes::default();
        let mut graph = self.graph.write();
        if keep_events {
            input.unread = batch;
            for event in &input.unread {
                graph.apply(event.clone(), &mut changes);
            }
        } else {
            for event in batch {
                graph.apply(event, &mut changes);
            }
        }
        Ok(Some(changes))
    }

    // A synchronous listener may read a view or advance the same reader.
    // Both the graph and the stream cursor must be unlocked before dispatch.
    fn notify(&self, changes: Changes) {
        self.changed.notify(usize::MAX);
        changes.notify();
    }

    // A handle waiting for a different component can reacquire the cursor
    // and block on I/O. Wake graph waiters independently of the cursor.
    async fn advance_until<T>(&self, mut find: impl FnMut() -> Result<Option<T>, Error>) -> Result<Option<T>, Error> {
        loop {
            let changed = self.changed.listen();
            if let Some(value) = find()? {
                return Ok(Some(value));
            }
            let mut input = match select(self.input.lock(), changed).await {
                Either::Left((guard, _)) => guard,
                Either::Right(_) => continue,
            };
            if let Some(value) = find()? {
                return Ok(Some(value));
            }
            let Some(changes) = self.advance(&mut input, false).await? else { return Ok(None) };
            drop(input);
            self.notify(changes);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{EntityId, SigningKey, SigningSchedule, Writer};
    use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};

    #[derive(ankurah::Component)]
    #[component(no_core, stream_path = "crate", mint = "../tests/minted/entry.evpack")]
    struct Entry {
        number: i64,
    }

    #[tokio::test]
    async fn a_lookup_retries_if_the_target_is_drained_before_it_can_be_pinned() -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::atomic::{AtomicBool, Ordering};

        // Force the interleaving between the driver's wakeup and the view acquiring its pin.
        struct DrainFirst(Reader<'static, futures::io::Cursor<Vec<u8>>>, AtomicBool);
        impl Drive for DrainFirst {
            fn wait_for_target(&self, target: RefTarget) -> BoxFuture<'_, Result<(), Error>> {
                Box::pin(async move {
                    self.0.stream.wait_for_target(target).await?;
                    if self.1.swap(false, Ordering::Relaxed) {
                        let first = self.0.drain().next().await?.unwrap();
                        assert_eq!(first.get::<Entry>()?.number, 1);
                    }
                    Ok(())
                })
            }
        }

        let writer = Writer::in_memory(&SigningKey::from_bytes(&[42; 32]));
        let id = EntityId::from_bytes([12; 32]);
        writer.insert((id, Entry { number: 1 })).await?;
        writer.insert((id, Entry { number: 2 })).await?;
        let reader = Reader::new(futures::io::Cursor::new(writer.finish().await?));
        let graph = reader.graph();
        let driver: Arc<dyn Drive> = Arc::new(DrainFirst(reader, AtomicBool::new(true)));
        let resolver = ReaderResolver { graph, reader: Some(Arc::downgrade(&driver)) };
        let reference = Ref::<Entry>::new(id);
        let second = reference.get(&resolver).await?.take();
        assert_eq!(second.number()?, 2);
        drop(second);
        assert!(matches!(reference.get(&resolver).await, Err(Error::MissingEntity)));
        Ok(())
    }

    #[tokio::test]
    async fn finishing_the_reader_preserves_the_graph_and_its_live_views() -> Result<(), Box<dyn std::error::Error>> {
        let writer = Writer::in_memory(&SigningKey::from_bytes(&[42; 32]));
        let entry = writer.insert_entry_point(Entry { number: 1 }).await?;
        entry.add_components(Entry { number: 2 }).await?;
        let bytes = writer.finish().await?;
        let reader = Reader::new(bytes.as_slice());
        let graph = reader.graph();
        let early = reader.entry_point::<Entry>().await?;
        assert_eq!(early.number()?, 1);
        assert!(graph.completion().is_none());

        let (finished, remaining) = reader.read_all().await?;
        assert!(remaining.is_empty());
        assert!(graph.completion().is_some());
        assert_eq!(early.number()?, 2);
        let late = finished.entry_point()?.take();
        assert_eq!(late.get::<Entry>()?.number, 2);
        drop(late);
        assert_eq!(finished.entities().len(), 1);
        drop(early);
        assert_eq!(finished.entities().len(), 0);
        assert_eq!(graph.entities().len(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn draining_a_backlog_keeps_only_the_current_entity() -> Result<(), Box<dyn std::error::Error>> {
        // Make every record available up front so writer timing cannot limit the backlog.
        let writer = Writer::in_memory(&SigningKey::from_bytes(&[42; 32]));
        for number in 1..=2048 {
            writer.insert(Entry { number }).await?;
        }
        let bytes = writer.finish().await?;
        let reader = Reader::new(bytes.as_slice());
        let mut entries = reader.drain();
        let usage = || reader.stream.graph.read().usage();
        for number in 1..=2048 {
            let entity = entries.next().await?.expect("missing entry");
            assert_eq!(entity.get::<Entry>()?.number, number);
            assert_eq!(usage(), (1, 0));
            drop(entity);
            assert_eq!(usage().0, 0);
        }
        assert!(entries.next().await?.is_none());
        assert_eq!(usage().0, 0);
        Ok(())
    }

    #[tokio::test]
    async fn only_the_pinned_view_survives_a_long_stream_of_identified_entities() -> Result<(), Box<dyn std::error::Error>> {
        let (sink, source) = tokio::io::duplex(512);
        let key = SigningKey::from_bytes(&[42; 32]);
        let writer = Writer::signed(sink.compat_write(), &key, SigningSchedule::OnFinish);
        let reader = Reader::new(source.compat());
        let root = writer.insert_entry_point(Entry { number: 0 }).await?;
        let pinned = reader.entry_point::<Entry>().await?.take();
        let usage = || reader.stream.graph.read().usage();
        let mut events = reader.events();
        for number in 1_i64..=2048 {
            let mut bytes = [0; 32];
            bytes[..8].copy_from_slice(&number.to_be_bytes());
            writer.insert((EntityId::from_bytes(bytes), Entry { number })).await?;
            let Some(Event::Write { entity, .. }) = events.next().await? else { panic!("missing entry {number}") };
            let view = entity.reference::<Entry>().get(&reader).await?.take();
            assert_eq!(view.number()?, number);
            assert_eq!(usage(), (2, 0));
            drop(view);
            assert_eq!(usage().0, 1);
            assert!(matches!(reader.resolve_ref_sync(entity.reference::<Entry>()), Err(Error::MissingEntity)));
        }
        root.add_components(Entry { number: -1 }).await?;
        writer.finish().await?;
        while events.next().await?.is_some() {}
        assert_eq!(pinned.number()?, -1);
        drop(pinned);
        assert_eq!(usage().0, 0);
        Ok(())
    }

    #[derive(ankurah::Component)]
    #[component(no_core, stream_path = "crate", mint = "../tests/minted/branch.evpack")]
    struct Branch {
        number: i64,
        left: Option<Ref<Branch>>,
        right: Option<Ref<Branch>>,
    }

    #[tokio::test]
    async fn taking_a_root_first_tree_releases_each_parent_before_reading_its_children() -> Result<(), Box<dyn std::error::Error>> {
        const NODES: i64 = 2047;
        let (sink, source) = tokio::io::duplex(512);
        let writer = Writer::signed(sink.compat_write(), &SigningKey::from_bytes(&[42; 32]), SigningSchedule::OnFinish);
        let sender = tokio::spawn(async move {
            // Preorder lets the consumer descend immediately, with right siblings still pending.
            let mut stack = vec![(None, 1_i64)];
            while let Some((slot, number)) = stack.pop() {
                let mut branch = Branch { number, left: None, right: None };
                if number * 2 <= NODES {
                    let left = writer.reserve().await?;
                    let right = writer.reserve().await?;
                    branch.left = Some(left.r());
                    branch.right = Some(right.r());
                    stack.push((Some(right), number * 2 + 1));
                    stack.push((Some(left), number * 2));
                }
                match slot {
                    None => writer.insert_entry_point(branch).await?,
                    Some(slot) => writer.fill(slot, branch).await?,
                };
            }
            writer.finish().await.map_err(|e| e.error)
        });
        let reader = Reader::new(source.compat());
        let usage = || reader.stream.graph.read().usage();
        let mut branch = reader.entry_point::<Branch>().await?.take();
        let mut siblings = Vec::new();
        let mut expected = 1;
        let mut visited = 0;
        loop {
            assert_eq!(branch.number()?, expected);
            assert_eq!(usage(), (1, 0));
            visited += 1;
            if let Some(right) = branch.right()? {
                siblings.push((right, expected * 2 + 1));
            }
            let next = branch.left()?.map(|left| (left, expected * 2)).or_else(|| siblings.pop());
            drop(branch);
            assert_eq!(usage(), (0, 0));
            let Some((child, number)) = next else { break };
            expected = number;
            branch = child.await?.take();
        }
        assert_eq!(visited, NODES);
        while reader.events().next().await?.is_some() {}
        sender.await??;
        assert_eq!(usage(), (0, 0));
        Ok(())
    }
}
