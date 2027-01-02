//! A strict, graph-free reader for independent records.
use super::Decoder;
use crate::{target::SlotScope, EntityView, Error, Event, Limits, StreamId, VerifyingKey};
use futures::io::AsyncRead;

/// Read anonymous insertions made in order with [`crate::SigningSchedule::EACH`].
/// Each item is a snapshot of one write. No graph, past signatures or deliveries
/// accumulate. A second write before a checkpoint is a protocol error.
///
/// The expected stream ID and key must come from the caller. Only a signed
/// ending and terminator produce `None`. Dropping a pending read is resumable.
pub struct SignedList<R> {
    decoder: Decoder<R>,
    id: StreamId,
    key: [u8; 32],
    slot: u32,
    state: State,
}

enum State {
    Start,
    Ready,
    Waiting(EntityView),
    Ending,
    Done,
    Failed,
}

impl<R: AsyncRead + Unpin> SignedList<R> {
    pub fn new(source: R, id: StreamId, signer: &VerifyingKey, limits: Limits) -> Self {
        let mut decoder = Decoder::new(source, SlotScope::default());
        decoder.set_limits(limits);
        Self { decoder, id, key: signer.to_bytes(), slot: 0, state: State::Start }
    }

    /// Wire bytes consumed through the last complete frame.
    pub fn bytes_read(&self) -> u64 { self.decoder.bytes_read() }

    /// Release the input at its current position, discarding any unfinished item.
    pub fn into_inner(self) -> R { self.decoder.into_source() }

    pub async fn next(&mut self) -> Result<Option<EntityView>, Error> {
        loop {
            match self.state {
                State::Done => return Ok(None),
                State::Failed => return Err(Error::Failed),
                _ => {}
            }
            // Keep partial input and the pending item across cancellation. Once
            // a record is consumed, any error must be terminal.
            let event = self.decoder.next_record().await;
            let prior = std::mem::replace(&mut self.state, State::Failed);
            self.state = match (prior, event?) {
                (State::Start, Event::StreamId(id)) if id == self.id => State::Ready,
                (State::Ready, Event::Write { entity, entry_point: false, components })
                    if entity.target == SlotScope::Stream(self.id).target(self.slot) =>
                {
                    let mut view = EntityView::new(entity);
                    view.add(components);
                    State::Waiting(view)
                }
                (_, Event::Signature(s)) if s.signer != self.key => return Err(Error::InvalidSignature),
                (State::Waiting(view), Event::Signature(s)) if !s.boundary.finality => {
                    self.slot = self.slot.checked_add(1).ok_or(Error::Limit("list slots"))?;
                    self.state = State::Ready;
                    return Ok(Some(view));
                }
                (State::Ready, Event::Signature(s)) if s.boundary.finality => State::Ending,
                (State::Ending, Event::Complete(_)) => State::Done,
                _ => return Err(Error::Invalid("expected ordered, individually signed list items")),
            };
        }
    }
}
