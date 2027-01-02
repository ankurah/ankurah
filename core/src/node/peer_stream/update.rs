//! A single FIFO per registration serializes pushes across overlapping queries.
//! Initial replies and unrelated requests use independent transport streams.
use super::*;
use crate::error::ApplyError;
use ankurah_proto_stream::COLLECT_BYTES;
use ankurah_proto_stream::{Incoming, Records, SigningKey, UpdateStart};
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::{mpsc, watch};

enum Part {
    Start(proto::UpdateId, Option<oneshot::Sender<Option<String>>>),
    Item(Box<proto::SubscriptionUpdateItem>),
    End,
}

type Pending = (Part, Charge);

struct Charge(Arc<AtomicU64>, u64);
impl Drop for Charge {
    fn drop(&mut self) { self.0.fetch_sub(self.1, Ordering::Relaxed); }
}

pub(in crate::node) struct Updates {
    tx: Mutex<Option<mpsc::UnboundedSender<Pending>>>,
    pending: Arc<AtomicU64>,
}

impl Updates {
    pub(in crate::node) fn new<CD: ContextData>(
        local: proto::EntityId,
        peer: proto::EntityId,
        key: &SigningKey,
        state: &PeerState<CD>,
    ) -> Self {
        let (tx, rx) = mpsc::unbounded_channel();
        let sender = state.sender.cloned();
        let mut closed = state.closed.subscribe();
        let key = key.clone();
        let remote = state.stream_key;
        crate::task::spawn(async move {
            let Some(transport) = sender.streams() else { return };
            tokio::select! {
                biased;
                _ = closed.wait_for(|value| *value) => (),
                result = deliver(local, peer, key, remote, transport, rx) => {
                    if let Err(error) = result {
                        warn!(%error, "lost live delivery to {peer}");
                        transport.abort();
                    }
                }
            }
        });
        Self { tx: Mutex::new(Some(tx)), pending: Arc::new(AtomicU64::new(0)) }
    }

    /// Reactor callbacks are synchronous. Never wait on a socket under
    /// publication locks or defer snapshotting a mutable entity. Reserve
    /// bytes only while queued, returning credit after each item is written.
    pub(in crate::node) fn enqueue(
        &self,
        id: proto::UpdateId,
        items: impl Iterator<Item = proto::SubscriptionUpdateItem>,
        receipt: Option<oneshot::Sender<Option<String>>>,
    ) -> anyhow::Result<()> {
        // Leave the queue closed on *any* partial enqueue. A later callback
        // must not append to a prefix while the connector is shutting down.
        let mut queue = self.tx.lock().unwrap();
        let mut items = items.peekable();
        if receipt.is_none() && items.peek().is_none() {
            return Ok(());
        }
        let tx = queue.take().ok_or_else(|| anyhow!("live delivery closed"))?;
        // Admit one complete reactor publication at a time. A large
        // publication by itself must not count as a backlog.
        anyhow::ensure!(self.pending.load(Ordering::Relaxed) < COLLECT_BYTES, "live delivery backlog full");
        let push = |part, size: u64| {
            let bytes = size.checked_add(std::mem::size_of::<Pending>() as u64).ok_or_else(|| anyhow!("live item size overflow"))?;
            self.pending.fetch_add(bytes, Ordering::Relaxed);
            let permit = Charge(self.pending.clone(), bytes);
            tx.send((part, permit)).map_err(|_| anyhow!("live writer stopped"))
        };
        push(Part::Start(id, receipt), 0)?;
        for item in items {
            let size = bincode::serialized_size(&item)?;
            push(Part::Item(Box::new(item)), size)?;
        }
        push(Part::End, 0)?;
        *queue = Some(tx);
        Ok(())
    }
}

fn rotation_due(slots: u64) -> bool { slots + COLLECT_BYTES + 2 >= u32::MAX as u64 }

// A malformed member is a per-batch refusal. Lost reads and failed
// persistence require resynchronization, even after valid siblings landed.
fn requires_resync(error: &ApplyError) -> bool {
    match error {
        ApplyError::RetrievalError(_) => true,
        ApplyError::Items(items) => items.iter().any(|item| {
            matches!(
                &item.cause,
                MutationError::RetrievalError(
                    RetrievalError::StorageError(_)
                        | RetrievalError::RequestError(_)
                        | RetrievalError::FutureJoin(_)
                        | RetrievalError::NodeHalted(_)
                ) | MutationError::NodeHalted(_)
                    | MutationError::TOCTOUAttemptsExhausted
                    | MutationError::UpdateFailed(_)
                    | MutationError::General(_)
                    | MutationError::FutureJoin(_)
                    | MutationError::TransactionFailed
                    | MutationError::FailedStep(..)
                    | MutationError::Anyhow(_)
            )
        }),
        _ => false,
    }
}

async fn deliver(
    local: proto::EntityId,
    peer: proto::EntityId,
    key: SigningKey,
    remote: [u8; 32],
    transport: &dyn crate::connector::PeerStreams,
    mut rx: mpsc::UnboundedReceiver<Pending>,
) -> anyhow::Result<()> {
    // Open lazily. A quiet registration needs no QUIC stream or WS credit.
    while let Some(first) = rx.recv().await {
        let rx = &mut rx;
        let (mut input, output) = transport.open().await?.bind(&key, &VerifyingKey::from_bytes(&remote)?).await?;
        // Each outstanding ID still owns its Start permit. Sending and receiving
        // progress independently, including when both transport windows are full.
        let (sent, mut receipts) = mpsc::unbounded_channel();
        let send = async move {
            let mut records = output.start().await?;
            // Each batch can retain at most COLLECT_BYTES of change metadata
            // and events, each taking at least one byte. Leave enough u32 slots
            // for one more worst-case batch before rotating the transport stream.
            let mut slots = 0u64;
            let mut next = Some(first);
            while let Some((part, permit)) = next {
                let Part::Start(id, receipt) = part else { anyhow::bail!("missing update start") };
                slots += 2; // Update and UpdateEnd
                let mut writer = records.open_update(local, peer, &id).await?;
                loop {
                    let (part, _permit) = rx.recv().await.ok_or_else(|| anyhow!("incomplete live update"))?;
                    match part {
                        Part::Item(item) => {
                            let events = match &item.content {
                                proto::UpdateContent::EventOnly(events) | proto::UpdateContent::StateAndEvent(_, events) => events,
                            };
                            slots += 1 + events.len() as u64;
                            writer.send(*item).await?;
                        }
                        Part::End => break,
                        Part::Start(..) => anyhow::bail!("overlapping live updates"),
                    }
                }
                sent.send((id, permit, receipt)).map_err(|_| anyhow!("live receipt reader stopped"))?;
                records = writer.finish().await?;
                if rotation_due(slots) {
                    break;
                }
                next = rx.recv().await;
            }
            drop(sent);
            records.finish().await
        };
        let receive = async move {
            while let Some((id, error)) = input.next_receipt(peer, local).await? {
                let (expected, _permit, receipt) = receipts.try_recv().map_err(|_| anyhow!("unsolicited update receipt"))?;
                anyhow::ensure!(expected == id, "out of order update receipt");
                if let Some(receipt) = receipt {
                    let _ = receipt.send(error);
                } else if let Some(error) = error {
                    warn!(%error, "peer {peer} rejected live update {id}");
                }
            }
            anyhow::ensure!(matches!(receipts.try_recv(), Err(mpsc::error::TryRecvError::Disconnected)), "missing live receipt");
            input.finish().await
        };
        futures::try_join!(send, receive)?;
    }
    Ok(())
}

impl<SE: StorageEngine + 'static, PA: PolicyAgent> Node<SE, PA> {
    /// Inject test traffic through the real ordered writer and await a matching
    /// receipt, including the per-batch refusal of malformed test inputs.
    #[cfg(feature = "test-helpers")]
    pub async fn send_test_update(&self, update: proto::NodeUpdate) -> anyhow::Result<Option<String>> {
        anyhow::ensure!(update.from == self.id, "test update sender mismatch");
        let peer = self.peer_connections.get(&update.to).ok_or(RequestError::PeerNotConnected)?;
        let writer = peer.updates.as_ref().ok_or_else(|| anyhow!("expected a stream connector"))?;
        let (tx, rx) = oneshot::channel();
        let proto::NodeUpdateBody::SubscriptionUpdate { items } = update.body;
        writer.enqueue(update.id, items.into_iter(), Some(tx))?;
        Ok(rx.await?)
    }

    pub(super) async fn receive_update(
        &self,
        peer: proto::EntityId,
        start: UpdateStart,
        incoming: Incoming,
        records: Records,
        closed: watch::Receiver<bool>,
        sequence: tokio::sync::OwnedMutexGuard<()>,
    ) -> anyhow::Result<()> {
        let node = self.clone();
        let mut records = records;
        let (mut done, result) = oneshot::channel();
        // Once a durable write starts, cancellation may interrupt only the
        // next read. Publish a verified prefix even if its sender vanishes.
        crate::task::spawn(async move {
            let mut sequence = Some(sequence);
            let mut closed = closed;
            let mut incoming = incoming;
            let mut start = start;
            let result: anyhow::Result<()> = async {
                loop {
                    let guard = node.lifecycle.guard()?;
                    let mut ended = false;
                    let inputs = futures::stream::try_unfold(
                        (&mut incoming, &mut closed, &mut done, &mut ended, &mut start, &node.lifecycle),
                        |(input, closed, done, ended, start, lifecycle)| async move {
                            let item = tokio::select! {
                                biased;
                                _ = done.closed() => return Err(RetrievalError::from(RequestError::ConnectionLost)),
                                _ = closed.wait_for(|value| *value) => return Err(RequestError::ConnectionLost.into()),
                                error = lifecycle.wait_halted() => return Err(error.into()),
                                next = start.member(input) => next.map_err(RetrievalError::from)?,
                            };
                            let Some(item) = item else {
                                *ended = true;
                                return Ok(None);
                            };
                            Ok(Some((item, (input, closed, done, ended, start, lifecycle))))
                        },
                    );
                    let applied = applier::NodeApplier::apply_updates(&node, &peer, inputs).await;
                    drop(guard);
                    // A reset wakes the writer and closes this registration.
                    let refusal = match applied {
                        Err(error) if requires_resync(&error) => return Err(error.into()),
                        Err(error) => Some(error.to_string()),
                        Ok(()) => None,
                    };
                    anyhow::ensure!(ended, "live update interrupted");
                    tokio::select! {
                        biased;
                        _ = done.closed() => return Err(RequestError::ConnectionLost.into()),
                        next = async {
                            records.update_receipt(node.id,peer,&start.id,refusal).await?;
                            incoming.next_update(peer,node.id).await
                        } => match next? {
                            Some(next) => start = next,
                            None => {
                                incoming.finish().await?;
                                // The peer can open its successor as soon as
                                // the final receipt stream is half-closed.
                                drop(sequence.take());
                                return records.finish().await;
                            }
                        }
                    }
                }
            }
            .await;
            let _ = done.send(result);
        });
        result.await?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item() -> proto::SubscriptionUpdateItem {
        proto::SubscriptionUpdateItem {
            entity_id: proto::EntityId::random(),
            content: proto::UpdateContent::EventOnly(Vec::new()),
            predicate_relevance: Vec::new(),
        }
    }

    #[test]
    fn pressure_is_checked_between_publications_and_released_as_items_drain() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let pending = Arc::new(AtomicU64::new(COLLECT_BYTES - 1));
        let updates = Updates { tx: Mutex::new(Some(tx)), pending: pending.clone() };
        updates.enqueue(proto::UpdateId::new(), std::iter::empty(), None).unwrap();
        assert!(rx.try_recv().is_err());
        // Even with just one byte left, one publication must finish.
        updates.enqueue(proto::UpdateId::new(), [item(), item()].into_iter(), None).unwrap();
        assert!(pending.load(Ordering::Relaxed) > COLLECT_BYTES);
        for _ in 0..4 {
            drop(rx.try_recv().unwrap());
        }
        assert_eq!(pending.load(Ordering::Relaxed), COLLECT_BYTES - 1);
        updates.enqueue(proto::UpdateId::new(), std::iter::once(item()), None).unwrap();
        assert!(updates.enqueue(proto::UpdateId::new(), std::iter::once(item()), None).is_err());
        assert!(updates.tx.lock().unwrap().is_none());
    }

    #[test]
    fn rotate_between_batches_before_exhausting_list_slots() {
        assert!(!rotation_due(0));
        assert!(rotation_due(u32::MAX as u64 - COLLECT_BYTES));
    }

    #[test]
    fn a_storage_failure_cannot_be_acknowledged_as_an_item_refusal() {
        let failure = |cause| ApplyError::Items(vec![crate::error::ApplyErrorItem { entity_id: proto::EntityId::random(), cause }]);
        assert!(requires_resync(&failure(MutationError::RetrievalError(RetrievalError::storage("read failed")))));
        assert!(!requires_resync(&failure(MutationError::InvalidEvent)));
        // An absent parent can be declared by a forged member. Refuse it
        // without discarding valid siblings or tearing down the peer.
        let missing = RetrievalError::EventNotFound(proto::EventId::from_bytes([11; 32]));
        assert!(!requires_resync(&failure(MutationError::RetrievalError(missing))));
    }
}
