use crate::{
    component::{self, ComponentTuple, IntoComponentTuple},
    facts::{encode_target, Dictionary, EncodedComponent, Facts, SlotScope},
    signature::{self, Transcript},
    wire::{self, Limits},
    Bindings, EntityAccess, Error, FinishError, Insert, IntoEntity, StreamEntity, StreamId,
};
use ankurah_core_types::{EntityId, Ref, RefTarget};
use ed25519_dalek::SigningKey;
use futures::{
    io::{AsyncWrite, AsyncWriteExt},
    lock::{Mutex, MutexGuard},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    sync::{
        atomic::{AtomicU8, Ordering},
        Arc, Weak,
    },
};

const OPEN: u8 = 0;
const CLOSING: u8 = 1;
const CLOSED: u8 = 2;
const FAILED: u8 = 3;
const CANCELLED: u8 = 4;

/// When to sign a checkpoint in addition to the signature at the end.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SigningSchedule {
    /// Sign at the end unless you explicitly call [`Writer::sign_now`].
    #[default]
    OnFinish,
    /// Sign after this many inserts, component writes, or entry point designations.
    Every(usize),
}

/// Write entities and their relationships to a stream.
pub struct Writer<S> {
    shared: Arc<Shared<S>>,
    signer: Arc<SigningKey>,
}
struct Shared<S> {
    lifecycle: AtomicU8,
    state: Mutex<State<S>>,
}
struct State<S> {
    bindings: Bindings,
    scope: SlotScope,
    sink: Option<S>,
    // Entity handles may trigger a checkpoint but must not keep the signing key alive.
    signer: Weak<SigningKey>,
    schedule: SigningSchedule,
    unsigned_writes: usize,
    limits: Limits,
    started: bool,
    bytes: u64,
    transcript: Transcript,
    dictionary: Dictionary,
    facts: Facts,
    next_slot: u32,
    signatures: usize,
    endorsements: BTreeSet<(u64, [u8; 32])>,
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
    pub fn in_memory(signer: &SigningKey) -> Self { Self::new(Vec::new(), signer, SigningSchedule::default()) }
}
impl<S: AsyncWrite + Unpin> Writer<S> {
    /// Write to `sink` with the given signing key and checkpoint schedule.
    ///
    /// # Panics
    /// Panics if the signing schedule is `Every(0)`.
    pub fn new(sink: S, signer: &SigningKey, schedule: SigningSchedule) -> Self {
        assert!(schedule != SigningSchedule::Every(0), "signing interval must be positive");
        let signer = Arc::new(signer.clone());
        Self {
            shared: Arc::new(Shared {
                lifecycle: AtomicU8::new(OPEN),
                state: Mutex::new(State {
                    bindings: Bindings::default(),
                    scope: SlotScope::default(),
                    sink: Some(sink),
                    signer: Arc::downgrade(&signer),
                    schedule,
                    unsigned_writes: 0,
                    limits: Limits::default(),
                    started: false,
                    bytes: 0,
                    transcript: Transcript::new(),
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
    /// Use these component and property IDs for inserts and subsequent updates.
    pub fn with_bindings(self, bindings: Bindings) -> Result<Self, Error> {
        {
            let mut state = self.shared.try_lock().ok_or(Error::Invalid("writer is busy"))?;
            if state.started {
                return Err(Error::Invalid("bindings must precede output"));
            }
            state.bindings = bindings;
        }
        Ok(self)
    }
    /// Set resource budgets before the first operation.
    pub fn with_limits(self, limits: Limits) -> Result<Self, Error> {
        {
            let mut state = self.shared.try_lock().ok_or(Error::Invalid("writer is busy"))?;
            if state.started || state.next_slot != 0 {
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
        if state.started || state.next_slot != 0 {
            return Err(Error::Invalid("stream ID must be first"));
        }
        let frame = wire::frame(wire::STREAM_ID, &id.to_bytes(), &state.limits)?;
        state.check_update(std::slice::from_ref(&frame))?;
        let mut operation = Accepted::new(&self.shared.lifecycle);
        state.output(&[frame]).await?;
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
        let input = Insert { id: None, components: components.into_tuple(), bindings: None };
        self.shared.write(input, false, Some(reservation.target)).await
    }

    /// Insert a component or tuple of components as one anonymous entity.
    /// Pass `(id, components)` to give it an entity ID, or borrow a view to
    /// copy its current component and preserve its ID, if any. A borrowed
    /// tuple of Core views copies multiple components of the same entity.
    /// Writing an existing ID supplies fields for the same entity.
    ///
    /// References to anonymous entities in a different stream must be
    /// replaced with references to their new targets before insertion.
    pub async fn insert<K, I: IntoEntity<K>>(&self, input: I) -> Result<StreamEntity<WriteAccess<S>>, I::Error> {
        Ok(self.shared.write(input.into_entity()?, false, None).await?)
    }
    /// Insert an entity and designate it as the entry point.
    /// Accepts the same inputs as [`insert`](Self::insert).
    pub async fn insert_entry_point<K, I: IntoEntity<K>>(&self, input: I) -> Result<StreamEntity<WriteAccess<S>>, I::Error> {
        Ok(self.shared.write(input.into_entity()?, true, None).await?)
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
        let mut operation = state.write_update(&self.shared.lifecycle, vec![frame]).await?;
        state.facts.entry_point = true;
        operation.complete();
        Ok(())
    }
    /// Sign and flush the current prefix now, restarting the checkpoint interval.
    pub async fn sign_now(&self) -> Result<(), Error> { self.sign_with(&self.signer).await }

    /// Add a checkpoint from a specific signer without closing the stream.
    pub async fn sign_with(&self, key: &SigningKey) -> Result<(), Error> {
        let mut state = self.shared.lock().await;
        self.shared.require_open()?;
        let mut operation = state.checkpoint(&self.shared.lifecycle, Vec::new(), key).await?;
        if key.verifying_key() == self.signer.verifying_key() {
            state.unsigned_writes = 0;
        }
        operation.complete();
        Ok(())
    }

    /// Seal the stream, sign it, flush the output, and return the open sink.
    pub fn finish(self) -> impl Future<Output = Result<S, FinishError<S>>> { self.finish_with_signers(&[]) }

    /// Finish with additional signatures alongside the writer's own signature.
    pub fn finish_with_signers<'a>(self, additional: &'a [&'a SigningKey]) -> impl Future<Output = Result<S, FinishError<S>>> + use<'a, S> {
        let signer = self.signer.clone();
        let previous = self.shared.lifecycle.compare_exchange(OPEN, CLOSING, Ordering::SeqCst, Ordering::SeqCst);
        // Own the guard before constructing the future so even unpolled
        // cancellation fails closed.
        let shared = self.shared.clone();
        let cancellation = FinishCancellation { shared: shared.clone(), completed: false };
        async move {
            let mut cancellation = cancellation;
            let mut state = shared.lock().await;
            let result = if previous.is_err() || shared.lifecycle.load(Ordering::SeqCst) == FAILED {
                Err(Error::Failed)
            } else {
                state.finish(&signer, additional).await
            };
            shared.lifecycle.store(if result.is_ok() { CLOSED } else { FAILED }, Ordering::SeqCst);
            cancellation.completed = true;
            let sink = state.sink.take().expect("only the consumed stream takes its sink");
            match result {
                Ok(()) => Ok(sink),
                Err(error) => Err(FinishError { sink, error }),
            }
        }
    }
}
impl<S> Drop for Writer<S> {
    fn drop(&mut self) { let _ = self.shared.lifecycle.compare_exchange(OPEN, CLOSED, Ordering::SeqCst, Ordering::SeqCst); }
}
impl<S: AsyncWrite + Unpin> StreamEntity<WriteAccess<S>> {
    /// Add or update one component or a tuple of components on this entity.
    ///
    /// Each supplied value replaces the previous value for that property across
    /// all components. An omitted optional field leaves its value unchanged.
    /// Components in the same call must agree on shared values.
    pub async fn add_components<C: ComponentTuple>(&self, components: impl IntoComponentTuple<C>) -> Result<(), Error> {
        let input = Insert { id: None, components: components.into_tuple(), bindings: None };
        self.access.shared.write(input, false, Some(self.target)).await?;
        Ok(())
    }
}
impl<S: AsyncWrite + Unpin> Shared<S> {
    async fn write<C: ComponentTuple>(
        self: &Arc<Self>,
        input: Insert<C>,
        entry: bool,
        existing: Option<RefTarget>,
    ) -> Result<StreamEntity<WriteAccess<S>>, Error> {
        let Insert { id, components, bindings } = input;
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
        let merged = bindings.as_ref().map(|extra| state.bindings.merged(extra)).transpose()?;
        let components = component::written(merged.as_ref().unwrap_or(&state.bindings), &components)?;
        let encoded = EncodedComponent::prepare(&components, state.scope, state.next_slot, &state.limits)?;
        state.facts.validate(entry, &encoded, &state.limits)?;
        let mut prefix = encode_target(target);
        prefix.push(u8::from(entry));
        let (definitions, frames) = state.prepare(prefix, &encoded)?;
        let mut operation = state.write_update(&self.lifecycle, frames).await?;
        state.commit_definitions(definitions)?;
        if let Some(bindings) = merged {
            state.bindings = bindings;
        }
        if named.is_none() {
            state.next_slot += 1;
        }
        state.facts.record(entry, &encoded);
        operation.complete();
        Ok(StreamEntity { access: WriteAccess { shared: self.clone() }, target })
    }
}
impl<S> Shared<S> {
    async fn lock(&self) -> StateGuard<'_, S> { StateGuard { shared: self, guard: Some(self.state.lock().await) } }
    fn try_lock(&self) -> Option<StateGuard<'_, S>> { self.state.try_lock().map(|guard| StateGuard { shared: self, guard: Some(guard) }) }
    fn require_open(&self) -> Result<(), Error> {
        match self.lifecycle.load(Ordering::SeqCst) {
            OPEN => Ok(()),
            FAILED | CANCELLED => Err(Error::Failed),
            _ => Err(Error::Closed),
        }
    }
}
// Release first, then check cancellation: a finish canceled during lock handoff must
// either acquire the lock itself or leave cleanup to the next holder of this guard.
struct StateGuard<'a, S> {
    shared: &'a Shared<S>,
    guard: Option<MutexGuard<'a, State<S>>>,
}
impl<S> std::ops::Deref for StateGuard<'_, S> {
    type Target = State<S>;
    fn deref(&self) -> &Self::Target { self.guard.as_deref().expect("guard is held until drop") }
}
impl<S> std::ops::DerefMut for StateGuard<'_, S> {
    fn deref_mut(&mut self) -> &mut Self::Target { self.guard.as_deref_mut().expect("guard is held until drop") }
}
impl<S> Drop for StateGuard<'_, S> {
    fn drop(&mut self) {
        drop(self.guard.take());
        if self.shared.lifecycle.load(Ordering::SeqCst) == CANCELLED {
            if let Some(mut state) = self.shared.state.try_lock() {
                state.sink.take();
            }
        }
    }
}
struct Accepted<'a> {
    lifecycle: &'a AtomicU8,
    complete: bool,
}
impl<'a> Accepted<'a> {
    fn new(lifecycle: &'a AtomicU8) -> Self { Self { lifecycle, complete: false } }
    fn complete(&mut self) { self.complete = true; }
}
impl Drop for Accepted<'_> {
    fn drop(&mut self) {
        if !self.complete {
            self.lifecycle.fetch_max(FAILED, Ordering::SeqCst);
        }
    }
}
struct FinishCancellation<S> {
    shared: Arc<Shared<S>>,
    completed: bool,
}
impl<S> Drop for FinishCancellation<S> {
    fn drop(&mut self) {
        if !self.completed {
            self.shared.lifecycle.store(CANCELLED, Ordering::SeqCst);
            if let Some(mut state) = self.shared.state.try_lock() {
                state.sink.take();
            }
        }
    }
}
impl<S: AsyncWrite + Unpin> State<S> {
    fn fresh_target(&self) -> Result<RefTarget, Error> {
        if self.next_slot == u32::MAX || self.next_slot as usize >= self.limits.entities {
            return Err(Error::Limit("entities"));
        }
        Ok(self.scope.target(self.next_slot))
    }
    fn prepare(&self, mut prefix: Vec<u8>, components: &[EncodedComponent]) -> Result<(Vec<EntityId>, Vec<Vec<u8>>), Error> {
        let mut new = BTreeSet::new();
        for component in components {
            if !self.dictionary.contains(component.id) {
                new.insert(component.id);
            }
            for (id, _) in &component.properties {
                if !self.dictionary.contains(*id) {
                    new.insert(*id);
                }
            }
        }
        let definitions_len = self.dictionary.len().checked_add(new.len()).ok_or(Error::Limit("definitions"))?;
        if definitions_len > self.limits.definitions || definitions_len > u32::MAX as usize {
            return Err(Error::Limit("definitions"));
        }
        let definitions: Vec<_> = new.into_iter().collect();
        let indices: BTreeMap<_, _> = definitions.iter().enumerate().map(|(i, id)| (*id, (self.dictionary.len() + i) as u32)).collect();
        EncodedComponent::write_all(components, |id| self.dictionary.index(id).unwrap_or_else(|| indices[&id]), &mut prefix)?;
        let operation = wire::frame(wire::WRITE, &prefix, &self.limits)?;
        let mut frames = Vec::new();
        for id in &definitions {
            frames.push(wire::frame(wire::DICTIONARY, &id.to_bytes(), &self.limits)?);
        }
        frames.push(operation);
        Ok((definitions, frames))
    }
    fn commit_definitions(&mut self, definitions: Vec<EntityId>) -> Result<(), Error> {
        for id in definitions {
            self.dictionary.insert(id, &self.limits)?;
        }
        Ok(())
    }
    // Even a manual checkpoint must leave room for the mandatory trailer.
    fn check_update(&self, frames: &[Vec<u8>]) -> Result<(), Error> {
        if self.limits.frame_bytes < wire::SIGNATURE_LEN {
            return Err(Error::Limit("frame bytes"));
        }
        if self.signatures >= self.limits.signatures {
            return Err(Error::Limit("signatures"));
        }
        self.check_output(frames, wire::TRAILER_LEN)
    }

    fn check_output(&self, frames: &[Vec<u8>], reserve: u64) -> Result<(), Error> {
        let mut bytes = self.bytes + if self.started { 0 } else { wire::HEADER.len() as u64 };
        for frame in frames {
            bytes = bytes.checked_add(frame.len() as u64).ok_or(Error::Limit("total bytes"))?;
        }
        if bytes.checked_add(reserve).ok_or(Error::Limit("total bytes"))? > self.limits.total_bytes {
            return Err(Error::Limit("total bytes"));
        }
        Ok(())
    }
    async fn output(&mut self, frames: &[Vec<u8>]) -> Result<(), Error> {
        let sink = self.sink.as_mut().ok_or(Error::Closed)?;
        if !self.started {
            sink.write_all(wire::HEADER).await?;
            self.started = true;
            self.bytes += wire::HEADER.len() as u64;
        }
        for frame in frames {
            sink.write_all(frame).await?;
            self.bytes += frame.len() as u64;
            if frame[0] < wire::SIGNATURE {
                self.transcript.include(frame);
            }
        }
        Ok(())
    }
    async fn write_update<'a>(&mut self, lifecycle: &'a AtomicU8, frames: Vec<Vec<u8>>) -> Result<Accepted<'a>, Error> {
        if let SigningSchedule::Every(interval) = self.schedule {
            if self.unsigned_writes == interval - 1 {
                let key = self.signer.upgrade().ok_or(Error::Closed)?;
                let operation = self.checkpoint(lifecycle, frames, &key).await?;
                self.unsigned_writes = 0;
                return Ok(operation);
            }
        }
        self.check_update(&frames)?;
        let operation = Accepted::new(lifecycle);
        self.output(&frames).await?;
        self.unsigned_writes += 1;
        Ok(operation)
    }

    async fn checkpoint<'a>(&mut self, lifecycle: &'a AtomicU8, mut frames: Vec<Vec<u8>>, key: &SigningKey) -> Result<Accepted<'a>, Error> {
        // Validate the update and its signature together before emitting either.
        let mut transcript = self.transcript.clone();
        for frame in &frames {
            transcript.include(frame);
        }
        let boundary = transcript.boundary(false);
        let endorsement = (boundary.records, key.verifying_key().to_bytes());
        if self.endorsements.contains(&endorsement) {
            return Err(Error::Invalid("duplicate signer at boundary"));
        }
        if self.signatures.saturating_add(1) >= self.limits.signatures {
            return Err(Error::Limit("signatures"));
        }
        frames.push(wire::frame(wire::SIGNATURE, &signature::encode(key, &boundary), &self.limits)?);
        self.check_update(&frames)?;
        let operation = Accepted::new(lifecycle);
        self.output(&frames).await?;
        self.sink.as_mut().ok_or(Error::Closed)?.flush().await?;
        self.signatures += 1;
        self.endorsements.insert(endorsement);
        Ok(operation)
    }

    async fn finish(&mut self, signer: &SigningKey, additional: &[&SigningKey]) -> Result<(), Error> {
        let signers = std::iter::once(signer).chain(additional.iter().copied());
        if self.signatures.saturating_add(additional.len()) >= self.limits.signatures {
            return Err(Error::Limit("signatures"));
        }
        let mut keys = BTreeSet::new();
        for signer in signers.clone() {
            if !keys.insert(signer.verifying_key().to_bytes()) {
                return Err(Error::Invalid("duplicate final signer"));
            }
        }
        let ending = wire::frame(wire::END, &self.facts.ending(), &self.limits)?;
        let mut transcript = self.transcript.clone();
        transcript.include(&ending);
        let boundary = transcript.boundary(true);
        let mut frames = vec![ending];
        for signer in signers {
            frames.push(wire::frame(wire::SIGNATURE, &signature::encode(signer, &boundary), &self.limits)?);
        }
        frames.push(wire::frame(wire::TERMINATOR, &[], &self.limits)?);
        self.check_output(&frames, 0)?;
        self.output(&frames).await?;
        self.sink.as_mut().ok_or(Error::Closed)?.flush().await?;
        Ok(())
    }
}
