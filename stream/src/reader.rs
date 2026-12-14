use crate::{
    component::ComponentData,
    facts::{Dictionary, EncodedComponent, Facts, SlotScope},
    graph::GraphInner,
    observe::Changes,
    signature::{self, Boundary, Transcript, VerifiedSignature},
    wire::{self, Input, Limits},
    Bindings, EntityIdentity, Error, Graph, ReadAccess, StreamComponent, StreamEntity, StreamId, VerifyingKey,
};
use ankurah_core_types::{EntityId, Ref, RefResolver, RefTarget};
use futures::{
    future::{select, BoxFuture, Either},
    io::{AsyncRead, AsyncReadExt},
    lock::Mutex,
};
use std::{
    collections::{BTreeSet, VecDeque},
    marker::PhantomData,
    sync::{Arc, RwLock},
};

/// An event in stream order. By default, data can arrive before a signature
/// covers it. Only `Complete` indicates that the stream has ended.
#[derive(Clone, Debug)]
pub enum Event {
    StreamId(StreamId),
    /// The fields supplied for one entity. Other resident fields are unchanged.
    Write {
        entity: EntityIdentity,
        entry_point: bool,
        components: Vec<ComponentData>,
    },
    EntryPoint(EntityIdentity),
    Signature(VerifiedSignature),
    Complete(Boundary),
}

/// Read a stream as it arrives. Clones share one stream and one graph.
/// Views see updates as any handle advances the stream. Canceling a wait
/// preserves partial records and any records awaiting a signature. Keep polling
/// a pending read or drop its future so another task can use the shared cursor.
pub struct Reader<'source, R> {
    stream: Arc<Stream<R>>,
    // Views may live as long as the input source, independently of a reader borrow.
    source: PhantomData<&'source ()>,
}

struct Stream<R> {
    decoder: Mutex<Decoder<R>>,
    changed: event_listener::Event,
    // Views can read the graph while a different task waits for more bytes.
    graph: Arc<RwLock<GraphInner>>,
}

impl<R> Clone for Reader<'_, R> {
    fn clone(&self) -> Self { Self { stream: self.stream.clone(), source: PhantomData } }
}

// The source type stays out of generated views. A view can drive the same
// cursor as a reader without borrowing the reader or starting another task.
pub(crate) trait Drive: Send + Sync {
    fn wait_for_target(&self, target: RefTarget) -> BoxFuture<'_, Result<(), Error>>;
}

impl<R: AsyncRead + Unpin + Send> Drive for Stream<R> {
    fn wait_for_target(&self, target: RefTarget) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(self.advance_until(move || self.graph.read().unwrap().available(target)))
    }
}

impl<'source, R: AsyncRead + Unpin + Send + 'source, C: StreamComponent<'source>> RefResolver<C> for Reader<'source, R> {
    type Output = <Graph<'source> as RefResolver<C>>::Output;
    type Future = <Graph<'source> as RefResolver<C>>::Future;
    fn resolve_ref(&self, reference: Ref<C>) -> Self::Future { self.graph().resolve_ref(reference) }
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
    // Observers have independent positions. Draining readers share one.
    position: Option<usize>,
}

impl<'source, R: AsyncRead + Unpin + Send + 'source> Entities<'source, R> {
    /// Yield one live entity per write, in stream order. If several writes
    /// have arrived for the same entity, each view sees its latest values.
    pub async fn next(&mut self) -> Result<Option<StreamEntity<ReadAccess<'source>>>, Error> {
        let mut target = None;
        let reader = &self.reader.stream;
        reader
            .advance_until(|| {
                target = match &mut self.position {
                    Some(next) => reader.graph.write().unwrap().observed(next),
                    None => reader.graph.write().unwrap().drain_one(),
                };
                Ok(target.is_some())
            })
            .await?;
        Ok(target.map(|target| StreamEntity::untyped(self.reader.graph(), target)))
    }
}

impl<R> Drop for Entities<'_, R> {
    fn drop(&mut self) {
        if let Some(next) = self.position {
            self.reader.stream.graph.write().unwrap().stop_observing(next);
        } else {
            self.reader.stream.graph.write().unwrap().stop_draining();
        }
    }
}

impl<'source, R: AsyncRead + Unpin + 'source> Reader<'source, R> {
    /// Keep every entity and make it available as soon as it arrives.
    pub fn new(source: R) -> Self {
        let scope = SlotScope::default();
        Self {
            stream: Arc::new(Stream {
                decoder: Mutex::new(Decoder::new(source, scope)),
                changed: event_listener::Event::new(),
                graph: Arc::new(RwLock::new(GraphInner::new(scope))),
            }),
            source: PhantomData,
        }
    }

    fn configure(&mut self) -> Result<&mut Decoder<R>, Error> {
        let decoder = Arc::get_mut(&mut self.stream).ok_or(Error::Invalid("configure the reader before cloning it"))?.decoder.get_mut();
        if decoder.started || decoder.received != 0 || decoder.poisoned {
            return Err(Error::Invalid("configure the reader before reading"));
        }
        Ok(decoder)
    }

    pub fn with_limits(mut self, limits: Limits) -> Result<Self, Error> {
        self.configure()?.limits = limits;
        Ok(self)
    }

    /// Use these component and property IDs for all typed reads, including reference lookups.
    pub fn with_bindings(mut self, bindings: Bindings) -> Result<Self, Error> {
        self.configure()?;
        self.stream.graph.write().unwrap().bindings = bindings;
        Ok(self)
    }

    /// Wait for a signature from this key before making the preceding records visible.
    /// A checkpoint or a final signature suffices.
    pub fn with_required_signer(mut self, key: &VerifyingKey) -> Result<Self, Error> {
        self.configure()?.required_signer = Some(key.to_bytes());
        Ok(self)
    }

    fn into_stream(self) -> Result<Stream<R>, Error> {
        Arc::try_unwrap(self.stream).map_err(|_| Error::Invalid("other reader handles still hold the stream"))
    }

    /// Take the source at its current position, discarding buffered events and partial records.
    /// Drop any other reader handles first. Views can outlive the reader.
    pub fn into_inner(self) -> Result<R, Error> { Ok(self.into_stream()?.decoder.into_inner().source) }

    pub fn is_complete(&self) -> bool { self.stream.graph.read().unwrap().is_complete() }

    pub async fn boundary(&self) -> Boundary {
        let decoder = self.stream.decoder.lock().await;
        decoder.transcript.boundary(decoder.ended)
    }

    /// Read events from the current stream position. Reader clones share
    /// this cursor. Advancing through other methods also consumes events.
    pub fn events(&self) -> Events<'_, R> { Events(&self.stream) }

    /// Finish reading and return the same graph and the source just after the terminator.
    /// Drop other reader handles first. Existing views stay live and see the remaining writes.
    /// Entities already released by taking or draining are not reconstructed.
    pub async fn read_all(self) -> Result<(Graph<'static>, R), Error> {
        let stream = self.into_stream()?;
        stream.advance_until(|| Ok(false)).await?;
        Ok((Graph { inner: stream.graph, driver: None }, stream.decoder.into_inner().source))
    }
}

impl<'source, R: AsyncRead + Unpin + Send + 'source> Reader<'source, R> {
    /// Share this reader's graph. Keep a reader alive to follow references that need more input.
    pub fn graph(&self) -> Graph<'source> {
        Graph { inner: self.stream.graph.clone(), driver: Some(Arc::downgrade(&self.stream) as std::sync::Weak<dyn Drive + 'source>) }
    }

    /// Observe each subsequent write without taking the entity. Each
    /// observer keeps unread entities alive until it advances or is dropped.
    pub fn observe(&self) -> Entities<'source, R> {
        let position = self.stream.graph.write().unwrap().observe();
        Entities { reader: self.clone(), position: Some(position) }
    }

    /// Take each resident, untaken entity once, then each incoming write.
    /// Drainers split the work. Taken entities are released after the last
    /// view or queued delivery drops.
    pub fn drain(&self) -> Entities<'source, R> {
        self.stream.graph.write().unwrap().start_draining();
        Entities { reader: self.clone(), position: None }
    }

    /// Wait for the entry point and view it through component `C`.
    /// If it was released, wait for a new write to the same target.
    /// Returns [`Error::MissingEntity`] if the stream ends without an entry point.
    pub async fn entry_point<C: StreamComponent<'source>>(&self) -> Result<C::View, Error> {
        self.stream.advance_until(|| Ok(self.stream.graph.read().unwrap().entry_point.is_some())).await?;
        let target = self.stream.graph.read().unwrap().entry_point.ok_or(Error::MissingEntity)?;
        self.resolve_ref(Ref::<C>::from_target(target)).await
    }

    /// Advance this stream until `entity` has component `C`. Return the new view,
    /// or [`Error::MissingComponent`] if the stream ends before it arrives.
    pub async fn wait_for<C: StreamComponent<'source>>(&self, entity: &StreamEntity<ReadAccess<'source>>) -> Result<C::View, Error> {
        if !entity.belongs_to(&self.stream.graph) {
            return Err(Error::ForeignReference);
        }
        self.stream.advance_until(|| entity.has::<C>()).await?;
        entity.cast::<C>()
    }
}

impl<R: AsyncRead + Unpin> Stream<R> {
    // Publish all records covered by a signature together before yielding the first event.
    async fn next_event(&self) -> Result<Option<Event>, Error> {
        let mut decoder = self.decoder.lock().await;
        if let Some(event) = decoder.ready.pop_front() {
            return Ok(Some(event));
        }
        let Some(changes) = self.advance(&mut decoder, true).await? else { return Ok(None) };
        let event = decoder.ready.pop_front();
        drop(decoder);
        self.notify(changes);
        Ok(event)
    }

    // Apply a signed group atomically. Only the event cursor needs the individual
    // records afterwards. Other lookups can move their values straight into the graph.
    async fn advance(&self, decoder: &mut Decoder<R>, keep_events: bool) -> Result<Option<Changes>, Error> {
        decoder.ready.clear();
        if !decoder.read_batch().await? {
            return Ok(None);
        }
        let mut changes = Changes::default();
        let mut graph = self.graph.write().unwrap();
        if keep_events {
            for event in &decoder.ready {
                graph.apply(event.clone(), &mut changes);
            }
        } else {
            for event in decoder.ready.drain(..) {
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
    async fn advance_until(&self, mut available: impl FnMut() -> Result<bool, Error>) -> Result<(), Error> {
        loop {
            let changed = self.changed.listen();
            if available()? {
                return Ok(());
            }
            let mut decoder = match select(self.decoder.lock(), changed).await {
                Either::Left((guard, _)) => guard,
                Either::Right(_) => continue,
            };
            if available()? || decoder.complete {
                return Ok(());
            }
            let Some(changes) = self.advance(&mut decoder, false).await? else { return Ok(()) };
            drop(decoder);
            self.notify(changes);
        }
    }
}

struct Decoder<R> {
    source: R,
    limits: Limits,
    scope: SlotScope,
    started: bool,
    poisoned: bool,
    ended: bool,
    complete: bool,
    bytes: u64,
    signatures: usize,
    transcript: Transcript,
    dictionary: Dictionary,
    facts: Facts,
    endorsements: BTreeSet<(u64, [u8; 32])>,
    has_final_signature: bool,
    required_signer: Option<[u8; 32]>,
    // A read future can be dropped at any await. The cursor owns all
    // progress, including bytes of an unfinished frame and unsigned events.
    frame: Vec<u8>,
    received: usize,
    pending: VecDeque<Event>,
    ready: VecDeque<Event>,
}
impl<R: AsyncRead + Unpin> Decoder<R> {
    fn new(source: R, scope: SlotScope) -> Self {
        Self {
            source,
            limits: Limits::default(),
            scope,
            started: false,
            poisoned: false,
            ended: false,
            complete: false,
            bytes: 0,
            signatures: 0,
            transcript: Transcript::new(),
            dictionary: Dictionary::default(),
            facts: Facts::default(),
            endorsements: BTreeSet::new(),
            has_final_signature: false,
            required_signer: None,
            frame: Vec::new(),
            received: 0,
            pending: VecDeque::new(),
            ready: VecDeque::new(),
        }
    }
    async fn read_batch(&mut self) -> Result<bool, Error> {
        if self.poisoned {
            return Err(Error::Failed);
        }
        if self.complete {
            return Ok(false);
        }
        debug_assert!(self.ready.is_empty());
        loop {
            let event = match self.next_record().await {
                Ok(event) => event,
                Err(error) => {
                    self.poisoned = true;
                    self.pending.clear();
                    return Err(error);
                }
            };
            let release = match &event {
                Event::Complete(_) if !self.pending.is_empty() => {
                    self.poisoned = true;
                    self.pending.clear();
                    return Err(Error::MissingSignature);
                }
                Event::Complete(_) => {
                    self.complete = true;
                    true
                }
                // Signatures are public when there is no unreleased data.
                Event::Signature(s) => self.pending.is_empty() || Some(s.signer) == self.required_signer,
                _ => self.required_signer.is_none(),
            };
            self.pending.push_back(event);
            if release {
                std::mem::swap(&mut self.pending, &mut self.ready);
                return Ok(true);
            }
        }
    }

    async fn fill(&mut self, end: usize) -> Result<(), Error> {
        if self.frame.len() < end {
            self.frame.try_reserve(end - self.frame.len()).map_err(|_| Error::Limit("frame bytes"))?;
            self.frame.resize(end, 0);
        }
        while self.received < end {
            match self.source.read(&mut self.frame[self.received..end]).await {
                Ok(0) => return Err(Error::Incomplete),
                Ok(n) => self.received += n,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Err(Error::Incomplete),
                Err(error) => return Err(Error::Io(error)),
            }
        }
        Ok(())
    }

    async fn next_record(&mut self) -> Result<Event, Error> {
        if !self.started {
            if wire::HEADER.len() as u64 > self.limits.total_bytes {
                return Err(Error::Limit("total bytes"));
            }
            self.fill(wire::HEADER.len()).await?;
            if &self.frame[..wire::HEADER.len()] != wire::HEADER {
                return Err(Error::Invalid("protocol header or version"));
            }
            self.received = 0;
            self.bytes = wire::HEADER.len() as u64;
            self.started = true;
        }
        loop {
            let first = self.bytes == wire::HEADER.len() as u64;
            self.fill(5).await?;
            let header: [u8; 5] = self.frame[..5].try_into().unwrap();
            let tag = header[0];
            let length = u32::from_be_bytes(header[1..].try_into().expect("four byte length")) as usize;
            if length > self.limits.frame_bytes {
                return Err(Error::Limit("frame bytes"));
            }
            let total = self.bytes.checked_add(5 + length as u64).ok_or(Error::Limit("total bytes"))?;
            if total > self.limits.total_bytes {
                return Err(Error::Limit("total bytes"));
            }
            if self.ended && tag != wire::SIGNATURE && tag != wire::TERMINATOR {
                return Err(Error::Invalid("content after ending"));
            }
            // Refuse control records and fixed-width lengths before allocating.
            match tag {
                wire::STREAM_ID if !first => return Err(Error::Invalid("stream ID must be first")),
                wire::STREAM_ID if length != StreamId::BYTE_LEN => return Err(Error::Invalid("stream ID width")),
                wire::DICTIONARY if length != 32 => return Err(Error::Invalid("dictionary width")),
                wire::ENTRY_POINT if !matches!(length, 5 | 33) => return Err(Error::Invalid("entry point width")),
                wire::END if length != wire::END_LEN => return Err(Error::Invalid("ending width")),
                wire::SIGNATURE if length != wire::SIGNATURE_LEN => return Err(Error::Invalid("signature width")),
                wire::TERMINATOR if length != 0 => return Err(Error::Invalid("terminator width")),
                wire::STREAM_ID => {}
                wire::DICTIONARY | wire::WRITE | wire::ENTRY_POINT | wire::END | wire::SIGNATURE | wire::TERMINATOR => {}
                _ => return Err(Error::Invalid("record tag")),
            }
            if tag == wire::SIGNATURE && self.signatures >= self.limits.signatures {
                return Err(Error::Limit("signatures"));
            }
            let end = length.checked_add(5).ok_or(Error::Limit("frame bytes"))?;
            self.fill(end).await?;
            self.received = 0;
            self.bytes = total;
            let payload = &self.frame[5..end];
            let mut input = Input::new(payload);
            let event = match tag {
                wire::STREAM_ID => {
                    let id = StreamId::from_bytes(input.array()?);
                    self.scope = SlotScope::Stream(id);
                    Some(Event::StreamId(id))
                }
                wire::DICTIONARY => {
                    let id = EntityId::from_bytes(input.array()?);
                    self.dictionary.insert(id, &self.limits)?;
                    None
                }
                wire::WRITE => {
                    let target = self.scope.read_target(&mut input, &self.limits)?;
                    let entry_point = input.flag()?;
                    let (encoded, components) = EncodedComponent::read_all(&mut input, &self.dictionary, self.scope, &self.limits)?;
                    input.end()?;
                    self.facts.validate(entry_point, &encoded, &self.limits)?;
                    self.facts.record(entry_point, &encoded);
                    Some(Event::Write { entity: EntityIdentity { target }, entry_point, components })
                }
                wire::ENTRY_POINT => {
                    self.facts.check_entry()?;
                    let target = self.scope.read_target(&mut input, &self.limits)?;
                    input.end()?;
                    self.facts.entry_point = true;
                    Some(Event::EntryPoint(EntityIdentity { target }))
                }
                wire::END => {
                    if payload != self.facts.ending() {
                        return Err(Error::Invalid("ending counters"));
                    }
                    self.ended = true;
                    None
                }
                wire::SIGNATURE => {
                    self.signatures += 1;
                    let signature = signature::verify(payload, &self.transcript.boundary(self.ended))?;
                    if !self.endorsements.insert((signature.boundary.records, signature.signer)) {
                        return Err(Error::Invalid("duplicate signer at boundary"));
                    }
                    if self.ended {
                        self.has_final_signature = true;
                    }
                    Some(Event::Signature(signature))
                }
                wire::TERMINATOR => {
                    if !self.ended || !self.has_final_signature {
                        return Err(Error::MissingFinalSignature);
                    }
                    Some(Event::Complete(self.transcript.boundary(true)))
                }
                _ => unreachable!("tag checked before allocation"),
            };
            if tag < wire::SIGNATURE {
                self.transcript.include_record(&header, payload);
            }
            if let Some(event) = event {
                return Ok(event);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{SigningKey, SigningSchedule, Writer};
    use ankurah_core_types::SyncRefResolver;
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
        let mut graph = reader.graph();
        let driver: Arc<dyn Drive> = Arc::new(DrainFirst(reader, AtomicBool::new(true)));
        graph.driver = Some(Arc::downgrade(&driver));
        let reference = Ref::<Entry>::new(id);
        let second = reference.get(&graph).await?.take();
        assert_eq!(second.number()?, 2);
        drop(second);
        assert!(matches!(reference.get(&graph).await, Err(Error::MissingEntity)));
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
        let usage = || reader.stream.graph.read().unwrap().usage();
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
        let writer = Writer::new(sink.compat_write(), &key, SigningSchedule::OnFinish);
        let reader = Reader::new(source.compat());
        let root = writer.insert_entry_point(Entry { number: 0 }).await?;
        let pinned = reader.entry_point::<Entry>().await?.take();
        let usage = || reader.stream.graph.read().unwrap().usage();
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
            assert!(matches!(reader.graph().resolve_ref_sync(entity.reference::<Entry>()), Err(Error::MissingEntity)));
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
        let writer = Writer::new(sink.compat_write(), &SigningKey::from_bytes(&[42; 32]), SigningSchedule::OnFinish);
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
        let usage = || reader.stream.graph.read().unwrap().usage();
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
