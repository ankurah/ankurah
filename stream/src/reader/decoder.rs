//! Incremental decoding and signature verification. Only published events reach the graph.
use super::Event;
use crate::{
    facts::Facts,
    record::{Dictionary, EncodedComponent},
    signature::{self, Transcript},
    target::SlotScope,
    wire::{self, Input, Limits},
    EntityIdentity, Error, StreamId,
};
use ankurah_core_types::EntityId;
use futures::io::{AsyncRead, AsyncReadExt};
use std::collections::{BTreeSet, VecDeque};

// Reuse scratch space for repeated small and medium records. A single
// multi-MiB write must not pin its wire image for the life of an idle stream.
// This controls reuse only. Limits::frame_bytes governs admission.
const REUSABLE_FRAME_BYTES: usize = 256 * 1024;

pub(super) struct Decoder<R> {
    source: R,
    limits: Limits,
    scope: SlotScope,
    poisoned: bool,
    ended: bool,
    complete: bool,
    bytes: u64,
    signatures: usize,
    signed: bool,
    transcript: Option<Transcript>,
    dictionary: Dictionary,
    facts: Facts,
    endorsements: BTreeSet<[u8; 32]>,
    has_final_signature: bool,
    required_signer: Option<[u8; 32]>,
    // A read future can be dropped at any await. The cursor owns all
    // progress, including bytes of an unfinished frame and unsigned events.
    frame: Vec<u8>,
    received: usize,
    pending: VecDeque<Event>,
}
impl<R: AsyncRead + Unpin> Decoder<R> {
    pub(super) fn new(source: R, scope: SlotScope, signed: bool) -> Self {
        // Graph readers expose a content digest through boundary(), even
        // for unsigned documents. A transport list never needs one.
        Self::build(source, scope, signed, true)
    }

    pub(super) fn for_list(source: R, signed: bool) -> Self { Self::build(source, SlotScope::default(), signed, signed) }

    fn build(source: R, scope: SlotScope, signed: bool, track_boundary: bool) -> Self {
        Self {
            source,
            limits: Limits::default(),
            scope,
            poisoned: false,
            ended: false,
            complete: false,
            bytes: 0,
            signatures: 0,
            signed,
            transcript: track_boundary.then(|| Transcript::new(if signed { wire::HEADER } else { wire::UNSIGNED_HEADER })),
            dictionary: Dictionary::default(),
            facts: Facts::default(),
            endorsements: BTreeSet::new(),
            has_final_signature: false,
            required_signer: None,
            frame: Vec::new(),
            received: 0,
            pending: VecDeque::new(),
        }
    }
    pub(super) fn can_configure(&self) -> bool { self.bytes == 0 && self.received == 0 && !self.poisoned }
    pub(super) fn boundary(&self) -> super::Boundary {
        self.transcript.as_ref().expect("graph readers and signed lists track boundaries").boundary(self.ended)
    }

    pub(super) fn set_limits(&mut self, limits: Limits) { self.limits = limits; }
    pub(super) fn bytes_read(&self) -> u64 { self.bytes }
    pub(super) fn require_signer(&mut self, key: [u8; 32]) -> Result<(), Error> {
        if !self.signed {
            return Err(Error::Invalid("unsigned stream"));
        }
        self.required_signer = Some(key);
        Ok(())
    }
    pub(super) fn into_source(self) -> R { self.source }

    pub(super) async fn read_batch(&mut self) -> Result<Option<VecDeque<Event>>, Error> {
        if self.poisoned {
            return Err(Error::Failed);
        }
        if self.complete {
            return Ok(None);
        }
        loop {
            let event = match self.next_record(false).await {
                Ok(Some(event)) => event,
                Ok(None) => Event::Complete(self.boundary()),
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
                return Ok(Some(std::mem::take(&mut self.pending)));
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

    // Only a valid ending followed by a terminator returns None.
    pub(super) async fn next_record(&mut self, require_checkpoint: bool) -> Result<Option<Event>, Error> {
        if self.bytes == 0 {
            if wire::HEADER.len() as u64 > self.limits.total_bytes {
                return Err(Error::Limit("total bytes"));
            }
            self.fill(wire::HEADER.len()).await?;
            let expected = if self.signed { wire::HEADER } else { wire::UNSIGNED_HEADER };
            if &self.frame[..wire::HEADER.len()] != expected {
                return Err(Error::Invalid("protocol header or version"));
            }
            self.received = 0;
            self.bytes = wire::HEADER.len() as u64;
        }
        loop {
            let first = self.bytes == wire::HEADER.len() as u64;
            self.fill(5).await?;
            let header: [u8; 5] = self.frame[..5].try_into().unwrap();
            let tag = header[0];
            // A full signed-list group cannot accept another payload. Reject
            // it from the header, before allocating or waiting for its body.
            if require_checkpoint && tag != wire::SIGNATURE {
                return Err(Error::Limit("checkpoint window"));
            }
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
                wire::SIGNATURE if !self.signed => return Err(Error::Invalid("signature in unsigned stream")),
                wire::SIGNATURE if length != wire::SIGNATURE_LEN => return Err(Error::Invalid("signature width")),
                wire::TERMINATOR if length != 0 => return Err(Error::Invalid("terminator width")),
                wire::STREAM_ID => {}
                wire::WRITE | wire::REPEAT => self.facts.check_write(&self.limits)?,
                wire::DICTIONARY | wire::ENTRY_POINT | wire::END | wire::SIGNATURE | wire::TERMINATOR => {}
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
                    let (encoded, components) =
                        EncodedComponent::read_all(&mut input, &self.dictionary, self.scope, &self.facts.remaining(self.limits))?;
                    input.end()?;
                    self.facts.validate(entry_point, &encoded)?;
                    self.facts.record(entry_point, &encoded);
                    self.dictionary.previous = if crate::record::reusable(&encoded).is_some() { encoded.into_iter().next() } else { None };
                    Some(Event::Write { entity: EntityIdentity { target }, entry_point, components })
                }
                wire::REPEAT => {
                    let target = self.scope.read_target(&mut input, &self.limits)?;
                    let entry_point = input.flag()?;
                    if entry_point {
                        self.facts.check_entry()?;
                    }
                    let layout = self.dictionary.previous.as_ref().ok_or(Error::Invalid("missing repeat layout"))?;
                    let component = layout.read_repeat(&mut input, self.scope, &self.facts.remaining(self.limits))?;
                    input.end()?;
                    self.facts.record(entry_point, std::slice::from_ref(layout));
                    let components = vec![component];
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
                    let signature = signature::verify(payload, &self.boundary())?;
                    if !self.endorsements.insert(signature.signer) {
                        return Err(Error::Invalid("duplicate signer at boundary"));
                    }
                    if self.ended {
                        self.has_final_signature = true;
                    }
                    Some(Event::Signature(signature))
                }
                wire::TERMINATOR => {
                    if !self.ended {
                        return Err(Error::Invalid("terminator before ending"));
                    }
                    if self.signed && !self.has_final_signature {
                        return Err(Error::MissingFinalSignature);
                    }
                    return Ok(None);
                }
                _ => unreachable!("tag checked before allocation"),
            };
            if tag < wire::SIGNATURE {
                self.endorsements.clear();
                if let Some(transcript) = &mut self.transcript {
                    transcript.include(&self.frame[..end]);
                }
            }
            // Only release a complete frame after validation and hashing.
            // A cancelled partial read must retain its bytes for the next poll.
            if self.frame.capacity() > REUSABLE_FRAME_BYTES {
                self.frame = Vec::new();
            }
            if let Some(event) = event {
                return Ok(Some(event));
            }
        }
    }
}
