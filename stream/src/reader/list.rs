//! A strict, graph-free reader for independent records.
use super::Decoder;
use crate::CheckpointWindow;
use crate::{target::SlotScope, EntityIdentity, EntityView, Error, Event, Limits, StreamId, VerifyingKey};
use futures::io::AsyncRead;
use std::collections::VecDeque;

/// Read anonymous insertions in order without building a graph. Signed
/// lists release a group only after verification. Unsigned lists release
/// each write immediately. Only a complete ending and terminator produce
/// `None`. Dropping a pending read is resumable.
pub struct ListReader<R> {
    decoder: Decoder<R>,
    required: Option<(StreamId, [u8; 32])>,
    scope: SlotScope,
    slot: u32,
    entry_point: Option<EntityIdentity>,
    state: State,
    window: CheckpointWindow,
    checkpoint: u64,
    delivered: u64,
    pending: VecDeque<(EntityView, u64)>,
    pending_entry: Option<EntityIdentity>,
}

enum State {
    Start,
    Ready,
    Delivering,
    Ending,
    Done,
    Failed,
}

impl<R: AsyncRead + Unpin> ListReader<R> {
    /// Require the expected stream ID, signer and a checkpoint on each
    /// write unless an explicit bounded window is configured.
    pub fn signed(source: R, id: StreamId, signer: &VerifyingKey, limits: Limits) -> Self {
        Self::build(source, Some((id, signer.to_bytes())), limits)
    }

    /// Require an unsigned list with a sender-selected stream ID. Its ID
    /// scopes references and does not authenticate the stream.
    pub fn unsigned(source: R, limits: Limits) -> Self { Self::build(source, None, limits) }

    fn build(source: R, required: Option<(StreamId, [u8; 32])>, limits: Limits) -> Self {
        let mut decoder = Decoder::for_list(source, required.is_some());
        decoder.set_limits(limits);
        Self {
            decoder,
            required,
            scope: SlotScope::default(),
            slot: 0,
            entry_point: None,
            state: State::Start,
            window: CheckpointWindow::new(1, 1),
            checkpoint: 0,
            delivered: 0,
            pending: VecDeque::new(),
            pending_entry: None,
        }
    }

    /// Allow bounded groups signed at a single non-final checkpoint.
    pub fn with_window(mut self, window: CheckpointWindow) -> Self {
        self.window = window;
        self
    }

    /// True if another item is already buffered from a signed checkpoint.
    pub fn has_ready(&self) -> bool { matches!(self.state, State::Delivering) }

    /// Only the first insertion can designate an entry point. The identity
    /// becomes available on delivery, without retaining the entity.
    pub fn entry_point(&self) -> Option<EntityIdentity> { self.entry_point }

    /// Wire offset through the last delivered item. Charge the signature to
    /// its last write. Read-ahead must not hide bytes from per-item budgets.
    pub fn bytes_read(&self) -> u64 { self.delivered }

    /// Release the input at its current position, discarding any unfinished item.
    pub fn into_inner(self) -> R { self.decoder.into_source() }

    pub async fn next(&mut self) -> Result<Option<EntityView>, Error> {
        loop {
            match self.state {
                State::Delivering => {
                    let (view, end) = self.pending.pop_front().expect("verified group is nonempty");
                    self.delivered = end;
                    if self.pending.is_empty() {
                        self.delivered = self.checkpoint;
                        self.state = State::Ready;
                    }
                    return Ok(Some(view));
                }
                State::Done => return Ok(None),
                State::Failed => return Err(Error::Failed),
                _ => {}
            }
            // Keep partial input and the pending item across cancellation. Once
            // a record is consumed, any error must be terminal.
            let full = self.pending.back().is_some_and(|(_, end)| self.window.full(self.pending.len(), *end - self.checkpoint));
            let event = self.decoder.next_record(full).await;
            let prior = std::mem::replace(&mut self.state, State::Failed);
            self.state = match (prior, event?) {
                (State::Start, Some(Event::StreamId(id))) if self.required.is_none_or(|(expected, _)| expected == id) => {
                    self.scope = SlotScope::Stream(id);
                    State::Ready
                }
                (State::Ready, Some(Event::Write { entity, entry_point, components }))
                    if (!entry_point || self.slot == 0) && entity.target == self.scope.target(self.slot) =>
                {
                    let mut view = EntityView::new(entity);
                    view.add(components);
                    self.slot = self.slot.checked_add(1).ok_or(Error::Limit("list slots"))?;
                    if self.required.is_none() {
                        if entry_point {
                            self.entry_point = Some(view.identity());
                        }
                        self.delivered = self.decoder.bytes_read();
                        self.state = State::Ready;
                        return Ok(Some(view));
                    }
                    if entry_point {
                        self.pending_entry = Some(view.identity());
                    }
                    self.pending.push_back((view, self.decoder.bytes_read()));
                    State::Ready
                }
                (_, Some(Event::Signature(s))) if self.required.is_none_or(|(_, key)| key != s.signer) => {
                    return Err(Error::InvalidSignature)
                }
                (State::Ready, Some(Event::Signature(s))) if !s.boundary.finality && !self.pending.is_empty() => {
                    if let Some(entry) = self.pending_entry.take() {
                        self.entry_point = Some(entry);
                    }
                    self.checkpoint = self.decoder.bytes_read();
                    State::Delivering
                }
                (State::Ready, Some(Event::Signature(s))) if s.boundary.finality && self.pending.is_empty() => State::Ending,
                (State::Ready, None) if self.required.is_none() => {
                    self.delivered = self.decoder.bytes_read();
                    State::Done
                }
                (State::Ending, None) => {
                    self.delivered = self.decoder.bytes_read();
                    State::Done
                }
                _ => return Err(Error::Invalid("expected ordered list items")),
            };
        }
    }
}
