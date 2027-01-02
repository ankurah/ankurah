use ankurah_core::connector::{ConnectionId, PeerSender, PeerStream, PeerStreams, SendError};
use ankurah_proto as proto;
use bincode::Options;
use std::sync::Arc;
use thiserror::Error;
use tokio::sync::{mpsc, OwnedSemaphorePermit, Semaphore};
use tracing::{debug, warn};

use super::{
    control::{ConnectionControl, StopReason},
    frames::MAX_FRAME_LENGTH,
};

/// The outgoing byte budget for one connection.
pub(crate) const OUTGOING_BYTE_CAPACITY: usize = MAX_FRAME_LENGTH;

/// Queues a node's outgoing messages for one peer connection.
///
/// A byte budget bounds the queue, rather than a message count. Each frame holds its budget until written or
/// dropped. If a message exceeds the remaining budget, the sender stops the connection.
#[derive(Clone)]
pub(crate) struct IrohPeerSender {
    pub(super) connection: Option<iroh::endpoint::Connection>,
    queue: mpsc::UnboundedSender<OutgoingFrame>,
    recipient_node_id: proto::EntityId,
    control: Arc<ConnectionControl>,
    byte_budget: Arc<Semaphore>,
}

/// One encoded message waiting to be written.
pub(crate) struct OutgoingFrame {
    pub(crate) data: Vec<u8>,
    /// The frame's share of the outgoing byte budget, released when the connection has written or dropped the frame.
    _budget: OwnedSemaphorePermit,
}

impl IrohPeerSender {
    /// Creates a peer sender, a receiver for the connection's outgoing frames, and their shared control.
    pub(crate) fn new(
        recipient_node_id: proto::EntityId,
    ) -> (Self, mpsc::UnboundedReceiver<OutgoingFrame>, Arc<ConnectionControl>) {
        let (queue, outgoing) = mpsc::unbounded_channel();
        let control = ConnectionControl::new();
        (
            Self {
                connection: None,
                queue,
                recipient_node_id,
                control: control.clone(),
                byte_budget: Arc::new(Semaphore::new(OUTGOING_BYTE_CAPACITY)),
            },
            outgoing,
            control,
        )
    }
}

pub(super) fn stream((send, recv): (iroh::endpoint::SendStream, iroh::endpoint::RecvStream)) -> PeerStream {
    use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};
    PeerStream::new(recv.compat(), send.compat_write()).trust_transport()
}

#[async_trait::async_trait]
impl PeerStreams for IrohPeerSender {
    fn connection_id(&self) -> ConnectionId {
        self.control.id
    }

    fn abort(&self) {
        if let Some(connection) = &self.connection {
            connection.close(1u32.into(), b"live update interrupted");
        }
    }

    async fn open(&self) -> Result<PeerStream, SendError> {
        let connection = self.connection.as_ref().ok_or(SendError::ConnectionClosed)?;
        connection
            .open_bi()
            .await
            .map(stream)
            .map_err(|_| SendError::ConnectionClosed)
    }
}

impl PeerSender for IrohPeerSender {
    fn streams(&self) -> Option<&dyn PeerStreams> {
        Some(self)
    }

    fn send_message(&self, message: proto::NodeMessage) -> Result<(), SendError> {
        debug!("queuing message for peer {}", self.recipient_node_id);

        let message = proto::Message::PeerMessage(message);
        // Check the frame limit before allocating the buffer or reserving queue capacity. Serialization may still
        // allocate temporary values while measuring the message.
        let length = encoding().serialized_size(&message).map_err(|error| {
            if matches!(*error, bincode::ErrorKind::SizeLimit) {
                EncodeError::ExceedsFrameLimit
            } else {
                EncodeError::Serialize(error)
            }
        })?;
        // The encoding's limit is the frame limit, so the length fits in a `u32`.
        let budget = self
            .byte_budget
            .clone()
            .try_acquire_many_owned(length as u32)
            .map_err(|_| {
                warn!(
                    "outgoing queue full for peer {}; stopping its connection",
                    self.recipient_node_id
                );
                self.control.stop_connection(StopReason::OutgoingQueueFull);
                SendError::ConnectionClosed
            })?;

        let mut data = Vec::with_capacity(length as usize);
        // The message is already sized within the limit, so the encoding need not size it again.
        encoding()
            .with_no_limit()
            .serialize_into(&mut data, &message)
            .map_err(EncodeError::Serialize)?;
        self.queue
            .send(OutgoingFrame { data, _budget: budget })
            .map_err(|_| SendError::ConnectionClosed)
    }

    fn recipient_node_id(&self) -> proto::EntityId {
        self.recipient_node_id
    }

    fn cloned(&self) -> Box<dyn PeerSender> {
        Box::new(self.clone())
    }
}

/// Matches `bincode::serialize` on the wire and stops sizing when the frame limit is exceeded.
fn encoding() -> impl Options + Copy {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .allow_trailing_bytes()
        .with_limit(MAX_FRAME_LENGTH as u64)
}

/// Why the sender refused to queue a peer message.
/// The node receives it inside [`SendError::Other`].
#[derive(Debug, Error)]
pub(crate) enum EncodeError {
    /// The encoded message would not fit in a frame, so the peer could not receive it.
    #[error("the encoded message would exceed the frame limit of {MAX_FRAME_LENGTH} bytes")]
    ExceedsFrameLimit,
    /// Serializing the message failed.
    #[error("could not serialize the message")]
    Serialize(#[source] bincode::Error),
}

impl From<EncodeError> for SendError {
    fn from(error: EncodeError) -> Self {
        SendError::from(anyhow::Error::new(error))
    }
}

#[cfg(test)]
mod tests;
