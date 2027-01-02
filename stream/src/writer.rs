mod lifecycle;
use crate::{
    component::{self, ComponentTuple, IntoComponentTuple},
    facts::Facts,
    record::{Dictionary, EncodedComponent},
    signature::{self, Transcript},
    target::{encode_target, SlotScope},
    wire::{self, Limits},
    EntityAccess, Error, FinishError, Insert, IntoEntity, StreamEntity, StreamId,
};
use ankurah_core_types::{Ref, RefTarget};
use ed25519_dalek::SigningKey;
use futures::{
    io::{AsyncWrite, AsyncWriteExt},
    lock::Mutex,
};
use lifecycle::Accepted;
use std::{
    collections::BTreeSet,
    future::Future,
    sync::{atomic::AtomicU8, Arc, Weak},
};

/// When to sign a checkpoint in addition to the signature at the end.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SigningSchedule {
    /// Sign at the end unless you explicitly call [`Writer::sign_now`].
    #[default]
    OnFinish,
    /// Sign after this many inserts, component writes, or entry point designations.
    Every(std::num::NonZeroUsize),
}

impl SigningSchedule {
    /// Sign each update individually.
    pub const EACH: Self = Self::Every(std::num::NonZeroUsize::MIN);
}

/// Bound how much work can share one checkpoint. Close the group after the
/// write crossing either threshold. One large record is still limited by the
/// frame budget. The receiver needs the same or a larger window.
#[derive(Clone, Copy, Debug)]
pub struct CheckpointWindow {
    writes: usize,
    bytes: u64,
}
impl CheckpointWindow {
    pub const fn new(writes: usize, bytes: u64) -> Self {
        assert!(writes > 0 && bytes > 0);
        Self { writes, bytes }
    }
    pub(crate) fn full(self, writes: usize, bytes: u64) -> bool { writes >= self.writes || bytes >= self.bytes }
}

/// Write entities and their relationships to a stream.
pub struct Writer<S> {
    shared: Arc<Shared<S>>,
    signer: Option<Arc<SigningKey>>,
}
struct Shared<S> {
    lifecycle: AtomicU8,
    state: Mutex<State<S>>,
}
struct State<S> {
    scope: SlotScope,
    sink: Option<S>,
    // Entity handles may trigger a checkpoint but must not keep the signing key alive.
    signer: Weak<SigningKey>,
    schedule: SigningSchedule,
    pending_writes: usize,
    checkpoint_bytes: u64,
    limits: Limits,
    bytes: u64,
    transcript: Option<Transcript>,
    dictionary: Dictionary,
    facts: Facts,
    next_slot: u32,
    signatures: usize,
    endorsements: BTreeSet<[u8; 32]>,
}

/// Shared access to the output. Holding it does not keep the signing key
/// alive or prevent the writer from finishing.
pub struct WriteAccess<S> {
    shared: Arc<Shared<S>>,
}

impl<S> Clone for WriteAccess<S> {
    fn clone(&self) -> Self { Self { shared: self.shared.clone() } }
}

impl<S> EntityAccess for WriteAccess<S> {}

/// A slot allocated by [`Writer::reserve`]. Use [`Self::r`] to reference it
/// before [`Writer::fill`] supplies the entity's components.
#[derive(Clone, Copy, Debug)]
pub struct Reservation {
    target: RefTarget,
}
impl Reservation {
    /// Reference the anonymous entity that will occupy this slot.
    pub fn r<C>(&self) -> Ref<C> { Ref::from_target(self.target) }
}

impl Writer<Vec<u8>> {
    /// Write to a byte buffer and sign it when you call [`finish`](Self::finish).
    pub fn in_memory(signer: &SigningKey) -> Self { Self::signed(Vec::new(), signer, SigningSchedule::default()) }
}
impl<S: AsyncWrite + Unpin> Writer<S> {
    /// Write an unsigned stream to `sink`. Ordinary insertions flush immediately.
    /// The caller must provide any required channel integrity.
    pub fn new(sink: S) -> Self { Self::build(sink, None, SigningSchedule::EACH) }

    /// Write to `sink` with the given signing key and checkpoint schedule.
    pub fn signed(sink: S, signer: &SigningKey, schedule: SigningSchedule) -> Self {
        Self::build(sink, Some(Arc::new(signer.clone())), schedule)
    }

    fn build(sink: S, signer: Option<Arc<SigningKey>>, schedule: SigningSchedule) -> Self {
        Self {
            shared: Arc::new(Shared {
                lifecycle: AtomicU8::default(),
                state: Mutex::new(State {
                    scope: SlotScope::default(),
                    sink: Some(sink),
                    signer: signer.as_ref().map(Arc::downgrade).unwrap_or_default(),
                    schedule,
                    pending_writes: 0,
                    checkpoint_bytes: 0,
                    limits: Limits::default(),
                    bytes: 0,
                    transcript: signer.as_ref().map(|_| Transcript::new(wire::HEADER)),
                    dictionary: Dictionary::default(),
                    facts: Facts::default(),
                    next_slot: 0,
                    signatures: 0,
                    endorsements: BTreeSet::new(),
                }),
            }),
            signer,
        }
    }
    /// Set resource budgets before the first operation.
    pub fn with_limits(self, limits: Limits) -> Result<Self, Error> {
        {
            let mut state = self.shared.try_lock().ok_or(Error::Invalid("writer is busy"))?;
            if state.bytes != 0 || state.next_slot != 0 {
                return Err(Error::Invalid("limits must precede reservations and output"));
            }
            state.limits = limits;
        }
        Ok(self)
    }
    /// Write the optional stream ID as the first record, before any inserts or signatures.
    /// Use a fresh [`StreamId::random()`] for each distinct stream.
    pub async fn set_id(&self, id: StreamId) -> Result<(), Error> {
        let mut state = self.shared.lock().await;
        self.shared.require_open()?;
        if state.bytes != 0 || state.next_slot != 0 {
            return Err(Error::Invalid("stream ID must be first"));
        }
        let frame = wire::frame(wire::STREAM_ID, &id.to_bytes(), &state.limits)?;
        state.check_update(std::slice::from_ref(&frame))?;
        let mut operation = Accepted::new(&self.shared.lifecycle);
        state.write_content(&[frame]).await?;
        state.scope = SlotScope::Stream(id);
        operation.complete();
        Ok(())
    }
    /// Allocate an anonymous identity without emitting a record. A reservation
    /// may be referenced before its first write and filled in any order.
    pub async fn reserve(&self) -> Result<Reservation, Error> {
        let mut state = self.shared.lock().await;
        self.shared.require_open()?;
        let target = state.fresh_target()?;
        state.next_slot += 1;
        Ok(Reservation { target })
    }

    /// Supply components for a reserved identity. Repeated writes merge.
    pub async fn fill<C: ComponentTuple>(
        &self,
        reservation: Reservation,
        components: impl IntoComponentTuple<C>,
    ) -> Result<StreamEntity<WriteAccess<S>>, Error> {
        let input = Insert { id: None, components: components.into_tuple() };
        self.shared.write(input, false, Some(reservation.target), None).await
    }

    /// Insert a component or tuple of components as one anonymous entity.
    /// Pass `(id, components)` to give it an entity ID, or borrow a view to
    /// copy its current component and preserve its ID, if any. A borrowed
    /// tuple of Core views copies multiple components of the same entity.
    /// Writing an existing ID supplies fields for the same entity. For a
    /// shared property, the last supplied value in tuple order wins.
    ///
    /// References to anonymous entities in a different stream must be
    /// replaced with references to their new targets before insertion.
    pub async fn insert<K, I: IntoEntity<K>>(&self, input: I) -> Result<StreamEntity<WriteAccess<S>>, I::Error> {
        Ok(self.shared.write(input.into_entity()?, false, None, None).await?)
    }
    /// Write now, deferring this insertion's checkpoint until the window fills.
    /// With `SigningSchedule::EACH`, a normal insert closes the window as well.
    /// Call [Self::flush_checkpoint] before waiting for a peer to respond.
    /// On unsigned streams this defers only the sink flush. Each record is
    /// independently readable as soon as it reaches the receiver.
    pub async fn insert_deferred<K, I: IntoEntity<K>>(
        &self,
        input: I,
        window: CheckpointWindow,
    ) -> Result<StreamEntity<WriteAccess<S>>, I::Error> {
        Ok(self.shared.write(input.into_entity()?, false, None, Some(window)).await?)
    }

    /// Flush deferred writes. On signed streams this also signs any pending
    /// writes, without duplicating an automatic checkpoint.
    pub async fn flush_checkpoint(&self) -> Result<(), Error> {
        let mut state = self.shared.lock().await;
        self.shared.require_open()?;
        if state.pending_writes != 0 {
            let mut operation = state.flush_group(&self.shared.lifecycle, Vec::new()).await?;
            operation.complete();
        }
        Ok(())
    }

    /// Insert an entity and designate it as the entry point.
    /// Accepts the same inputs as [`insert`](Self::insert).
    pub async fn insert_entry_point<K, I: IntoEntity<K>>(&self, input: I) -> Result<StreamEntity<WriteAccess<S>>, I::Error> {
        Ok(self.shared.write(input.into_entity()?, true, None, None).await?)
    }
    /// Designate an already inserted entity exactly once.
    pub async fn set_entry_point(&self, entity: &StreamEntity<WriteAccess<S>>) -> Result<(), Error> {
        if !Arc::ptr_eq(&self.shared, &entity.access.shared) {
            return Err(Error::ForeignReference);
        }
        let mut state = self.shared.lock().await;
        self.shared.require_open()?;
        state.facts.check_entry()?;
        let frame = wire::frame(wire::ENTRY_POINT, &encode_target(entity.target), &state.limits)?;
        let mut operation = state.write_update(&self.shared.lifecycle, vec![frame], None).await?;
        state.facts.entry_point = true;
        operation.complete();
        Ok(())
    }
    /// Sign and flush the current prefix now, restarting the checkpoint interval.
    pub async fn sign_now(&self) -> Result<(), Error> {
        self.sign_with(self.signer.as_deref().ok_or(Error::Invalid("unsigned stream"))?).await
    }

    /// Add a checkpoint from a specific signer without closing the stream.
    pub async fn sign_with(&self, key: &SigningKey) -> Result<(), Error> {
        let signer = self.signer.as_ref().ok_or(Error::Invalid("unsigned stream"))?;
        let mut state = self.shared.lock().await;
        self.shared.require_open()?;
        let mut operation = state.checkpoint(&self.shared.lifecycle, Vec::new(), key).await?;
        if key.verifying_key() == signer.verifying_key() {
            state.flushed();
        }
        operation.complete();
        Ok(())
    }

    /// Seal the stream, sign if configured, flush the output, and return the open sink.
    pub fn finish(self) -> impl Future<Output = Result<S, FinishError<S>>> { self.finish_with_signers(&[]) }

    /// Finish with additional signatures alongside the writer's own signature.
    pub fn finish_with_signers<'a>(self, additional: &'a [&'a SigningKey]) -> impl Future<Output = Result<S, FinishError<S>>> + use<'a, S> {
        // Seal synchronously. The future owns the writer, so dropping even an
        // unpolled future runs the same cleanup as abandoning the writer.
        self.shared.seal();
        async move {
            let writer = self;
            let mut state = writer.shared.lock().await;
            let result = if writer.shared.failed() { Err(Error::Failed) } else { state.finish(writer.signer.as_deref(), additional).await };
            let sink = state.sink.take().expect("only the consumed writer takes its sink");
            writer.shared.finished(result.is_ok());
            match result {
                Ok(()) => Ok(sink),
                Err(error) => Err(FinishError { sink, error }),
            }
        }
    }
}

impl<S: AsyncWrite + Unpin> StreamEntity<WriteAccess<S>> {
    /// Add or update one component or a tuple of components on this entity.
    ///
    /// Each supplied value replaces the previous value for that property across
    /// all components. An omitted optional field leaves its value unchanged.
    /// For a shared property, the last supplied value in tuple order wins.
    pub async fn add_components<C: ComponentTuple>(&self, components: impl IntoComponentTuple<C>) -> Result<(), Error> {
        let input = Insert { id: None, components: components.into_tuple() };
        self.access.shared.write(input, false, Some(self.target), None).await?;
        Ok(())
    }
}
impl<S: AsyncWrite + Unpin> Shared<S> {
    async fn write<C: ComponentTuple>(
        self: &Arc<Self>,
        input: Insert<C>,
        entry: bool,
        existing: Option<RefTarget>,
        window: Option<CheckpointWindow>,
    ) -> Result<StreamEntity<WriteAccess<S>>, Error> {
        let Insert { id, components } = input;
        let mut state = self.lock().await;
        self.require_open()?;
        let named = existing.or_else(|| id.map(RefTarget::Entity));
        let target = match named {
            Some(target) => {
                state.scope.check(target)?;
                if let RefTarget::Local { index, .. } | RefTarget::IdentifiedStream { index, .. } = target {
                    if index >= state.next_slot {
                        return Err(Error::MissingEntity);
                    }
                }
                target
            }
            None => state.fresh_target()?,
        };
        // Consume each representation before building the next. The sink may stall
        // for an arbitrary time while the peer is still reading this record.
        let components = component::written(components)?;
        state.facts.check_write(&state.limits)?;
        let mut encoded = EncodedComponent::encode_all(components, state.scope, state.next_slot, &state.facts.remaining(state.limits))?;
        state.facts.validate(entry, &encoded)?;
        let mut prefix = encode_target(target);
        prefix.push(u8::from(entry));
        let write = state.dictionary.prepare_write(&prefix, &mut encoded, &state.limits)?;
        let mut operation = state.write_update(&self.lifecycle, write.frames, window).await?;
        if !write.repeated {
            state.dictionary.previous = EncodedComponent::layout(&encoded);
            state.dictionary.commit(write.definitions);
        }
        if named.is_none() {
            state.next_slot += 1;
        }
        state.facts.record(entry, &encoded);
        operation.complete();
        Ok(StreamEntity { access: WriteAccess { shared: self.clone() }, target })
    }
}
impl<S: AsyncWrite + Unpin> State<S> {
    fn fresh_target(&self) -> Result<RefTarget, Error> {
        if self.next_slot == u32::MAX || self.next_slot as usize >= self.limits.entities {
            return Err(Error::Limit("entities"));
        }
        Ok(self.scope.target(self.next_slot))
    }
    fn check_update(&self, frames: &[Vec<u8>]) -> Result<(), Error> {
        if self.transcript.is_none() {
            if self.limits.frame_bytes < wire::END_LEN {
                return Err(Error::Limit("frame bytes"));
            }
            return self.check_output(frames, wire::UNSIGNED_TRAILER_LEN);
        }
        if self.limits.frame_bytes < wire::SIGNATURE_LEN {
            return Err(Error::Limit("frame bytes"));
        }
        if self.signatures >= self.limits.signatures {
            return Err(Error::Limit("signatures"));
        }
        self.check_output(frames, wire::TRAILER_LEN)
    }

    fn check_output(&self, frames: &[Vec<u8>], reserve: u64) -> Result<(), Error> {
        let mut bytes = self.bytes + if self.bytes != 0 { 0 } else { wire::HEADER.len() as u64 };
        for frame in frames {
            bytes = bytes.checked_add(frame.len() as u64).ok_or(Error::Limit("total bytes"))?;
        }
        if bytes.checked_add(reserve).ok_or(Error::Limit("total bytes"))? > self.limits.total_bytes {
            return Err(Error::Limit("total bytes"));
        }
        Ok(())
    }
    async fn write_content(&mut self, frames: &[Vec<u8>]) -> Result<(), Error> {
        self.write_frames(frames).await?;
        self.endorsements.clear();
        if let Some(transcript) = &mut self.transcript {
            for frame in frames {
                transcript.include(frame);
            }
        }
        Ok(())
    }

    async fn write_frames(&mut self, frames: &[Vec<u8>]) -> Result<(), Error> {
        let sink = self.sink.as_mut().ok_or(Error::Closed)?;
        if self.bytes == 0 {
            sink.write_all(if self.transcript.is_some() { wire::HEADER } else { wire::UNSIGNED_HEADER }).await?;
            self.bytes += wire::HEADER.len() as u64;
        }
        for frame in frames {
            sink.write_all(frame).await?;
            self.bytes += frame.len() as u64;
        }
        Ok(())
    }
    fn flushed(&mut self) {
        self.pending_writes = 0;
        self.checkpoint_bytes = self.bytes;
    }

    async fn write_update<'a>(
        &mut self,
        lifecycle: &'a AtomicU8,
        frames: Vec<Vec<u8>>,
        window: Option<CheckpointWindow>,
    ) -> Result<Accepted<'a>, Error> {
        let checkpoint = match window {
            Some(limit) => {
                let pending = if self.bytes == 0 { wire::HEADER.len() as u64 } else { self.bytes - self.checkpoint_bytes };
                let bytes = frames.iter().fold(pending, |n, f| n.saturating_add(f.len() as u64));
                limit.full(self.pending_writes + 1, bytes)
            }
            None => matches!(self.schedule, SigningSchedule::Every(interval) if self.pending_writes>=interval.get()-1),
        };
        if checkpoint {
            return self.flush_group(lifecycle, frames).await;
        }
        self.check_update(&frames)?;
        let operation = Accepted::new(lifecycle);
        self.write_content(&frames).await?;
        self.pending_writes += 1;
        Ok(operation)
    }

    async fn flush_group<'a>(&mut self, lifecycle: &'a AtomicU8, frames: Vec<Vec<u8>>) -> Result<Accepted<'a>, Error> {
        let operation = if self.transcript.is_some() {
            let key = self.signer.upgrade().ok_or(Error::Closed)?;
            self.checkpoint(lifecycle, frames, &key).await?
        } else {
            self.check_update(&frames)?;
            let operation = Accepted::new(lifecycle);
            self.write_frames(&frames).await?;
            self.sink.as_mut().ok_or(Error::Closed)?.flush().await?;
            operation
        };
        self.flushed();
        Ok(operation)
    }

    async fn checkpoint<'a>(&mut self, lifecycle: &'a AtomicU8, mut frames: Vec<Vec<u8>>, key: &SigningKey) -> Result<Accepted<'a>, Error> {
        // Validate the update and its signature together before emitting either.
        let mut transcript = self.transcript.clone().ok_or(Error::Invalid("unsigned stream"))?;
        for frame in &frames {
            transcript.include(frame);
        }
        let boundary = transcript.boundary(false);
        let endorsement = key.verifying_key().to_bytes();
        let advances = !frames.is_empty();
        if !advances && self.endorsements.contains(&endorsement) {
            return Err(Error::Invalid("duplicate signer at boundary"));
        }
        if self.signatures.saturating_add(1) >= self.limits.signatures {
            return Err(Error::Limit("signatures"));
        }
        frames.push(wire::frame(wire::SIGNATURE, &signature::encode(key, &boundary), &self.limits)?);
        self.check_update(&frames)?;
        let operation = Accepted::new(lifecycle);
        self.write_frames(&frames).await?;
        self.sink.as_mut().ok_or(Error::Closed)?.flush().await?;
        self.transcript = Some(transcript);
        self.signatures += 1;

        if advances {
            self.endorsements.clear();
        }
        self.endorsements.insert(endorsement);
        Ok(operation)
    }

    async fn finish(&mut self, signer: Option<&SigningKey>, additional: &[&SigningKey]) -> Result<(), Error> {
        if signer.is_none() && !additional.is_empty() {
            return Err(Error::Invalid("unsigned stream"));
        }
        let signers = signer.into_iter().chain(additional.iter().copied());
        if signer.is_some() && self.signatures.saturating_add(additional.len()) >= self.limits.signatures {
            return Err(Error::Limit("signatures"));
        }
        let mut keys = BTreeSet::new();
        for signer in signers.clone() {
            if !keys.insert(signer.verifying_key().to_bytes()) {
                return Err(Error::Invalid("duplicate final signer"));
            }
        }
        let ending = wire::frame(wire::END, &self.facts.ending(), &self.limits)?;
        let mut frames = vec![ending];
        if let Some(mut transcript) = self.transcript.clone() {
            transcript.include(&frames[0]);
            let boundary = transcript.boundary(true);
            for signer in signers {
                frames.push(wire::frame(wire::SIGNATURE, &signature::encode(signer, &boundary), &self.limits)?);
            }
        }
        frames.push(wire::frame(wire::TERMINATOR, &[], &self.limits)?);
        self.check_output(&frames, 0)?;
        self.write_frames(&frames).await?;
        self.sink.as_mut().ok_or(Error::Closed)?.flush().await?;
        Ok(())
    }
}
