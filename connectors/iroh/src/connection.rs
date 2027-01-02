//! The Presence handshake and bidirectional exchange of Ankurah peer messages.
//!
//! The server opens the stream and sends its Presence first. Each node registers the peer before accepting peer
//! messages; the client sends its Presence after registration.

use ankurah_core::{
    connector::{NodeComms, PeerConnectionError},
    error::NodeHaltReason,
};
use ankurah_proto as proto;
use ankurah_signals::Wait;
use iroh::endpoint::Connection;
use std::{future::Future, sync::Arc};
use tokio::{select, sync::mpsc};
use tracing::warn;

mod control;
mod frames;
mod handshake;
pub(crate) mod registry;
mod sender;

use self::{
    control::StopReason,
    frames::{FrameReader, FrameWriter, Frames},
    handshake::RegisteredPeer,
    registry::PeerRegistry,
    sender::OutgoingFrame,
};
use crate::ConnectionError;

/// The QUIC application close code for a connection that ended without an error.
const CLOSE_ENDED: u32 = 0;
/// The QUIC application close code for a connection that ended with an error, including a refusal.
const CLOSE_FAILED: u32 = 1;

/// Serves an incoming connection until it ends.
pub(crate) async fn accept(
    node: &dyn NodeComms,
    registry: &Arc<PeerRegistry>,
    connection: &Connection,
) -> Result<(), ConnectionError> {
    until_closed(connection, async {
        let (frames, registered) = handshake::accept(node, registry, connection).await?;
        exchange(connection, node, frames, registered).await
    })
    .await
}

/// Serves an outgoing connection until it ends.
///
/// Calls `on_registered` with the server's Presence once the node has registered the server and sent the server its
/// own Presence.
pub(crate) async fn dial(
    node: &dyn NodeComms,
    registry: &Arc<PeerRegistry>,
    connection: &Connection,
    on_registered: impl FnOnce(&proto::Presence),
) -> Result<(), ConnectionError> {
    until_closed(connection, async {
        let (frames, registered) = handshake::dial(node, registry, connection, on_registered).await?;
        exchange(connection, node, frames, registered).await
    })
    .await
}

/// Waits for the node to halt and returns the reason.
/// A halted node registers no peers, so its connections must end.
pub(crate) async fn halted(node: &dyn NodeComms) -> NodeHaltReason {
    node.state().wait_for(|state| state.halt_reason().cloned()).await
}

/// Closes the connection and tells the peer whether it ended with an error.
pub(crate) fn close(connection: &Connection, outcome: &Result<(), ConnectionError>) {
    let code = if outcome.is_ok() { CLOSE_ENDED } else { CLOSE_FAILED };
    connection.close(code.into(), b"");
}

/// Cancels pending work when the connection closes.
///
/// Registration may wait without reading the stream. Detect a disconnect
/// during that wait so the registry can release the peer's registration.
async fn until_closed(
    connection: &Connection,
    serve: impl Future<Output = Result<(), ConnectionError>>,
) -> Result<(), ConnectionError> {
    select! {
        biased;
        outcome = serve => outcome,
        reason = connection.closed() => Err(reason.into()),
    }
}

/// Exchanges peer messages until either stream half ends or the connection stops.
///
/// Read and write independently: if both peers write more than the receive window without reading, they deadlock.
async fn exchange(
    connection: &Connection,
    node: &dyn NodeComms,
    frames: Frames,
    peer: RegisteredPeer,
) -> Result<(), ConnectionError> {
    let RegisteredPeer {
        peer,
        id,
        registration: _registration,
        outgoing,
        control,
    } = peer;
    let (writer, reader) = frames.split();
    // A stop must interrupt even a write blocked by flow control. Dropping the writer finishes the stream.
    select! {
        biased;
        reason = control.stopped() => match reason {
            StopReason::Replaced => Ok(()),
            StopReason::OutgoingQueueFull => Err(ConnectionError::OutgoingQueueFull),
        },
        outcome = accept_streams(connection,node,peer,id) => outcome,
        outcome = read_and_dispatch(node,peer, reader) => outcome,
        outcome = write_queued(writer, outgoing) => outcome,
    }
}

/// Each exchange can wait on policy, storage or the other endpoint independently.
/// Dropping the connection cancels its handlers, including stalled readers.
async fn accept_streams(
    connection: &Connection,
    node: &dyn NodeComms,
    peer: proto::EntityId,
    id: ankurah_core::connector::ConnectionId,
) -> Result<(), ConnectionError> {
    let mut active = tokio::task::JoinSet::new();
    loop {
        select! {
            stream = connection.accept_bi() => {
                let stream = sender::stream(stream?);
                let node = node.cloned();
                active.spawn(async move {
                    if let Err(error) = node.handle_stream(peer,id,stream).await {
                        tracing::debug!("peer stream ended: {error:#}");
                    }
                });
            }
            Some(result) = active.join_next(), if !active.is_empty() => {
                if let Err(error) = result { warn!("peer stream handler failed: {error}"); }
            }
        }
    }
}

/// Passes each of the peer's messages to the node until the peer finishes its stream or sends anything else.
async fn read_and_dispatch(
    node: &dyn NodeComms,
    peer: proto::EntityId,
    mut reader: FrameReader,
) -> Result<(), ConnectionError> {
    while let Some(message) = reader.receive().await {
        match message? {
            proto::Message::PeerMessage(message) if message.is_control_from(peer) => dispatch(node, message),
            proto::Message::PeerMessage(_) => return Err(ConnectionError::InvalidControl),
            proto::Message::PresenceRejected(rejection) => return Err(PeerConnectionError::Protocol(rejection).into()),
            proto::Message::Presence(_) => return Err(ConnectionError::DuplicatePresence),
        }
        // Buffered reads do not consume Tokio's cooperative budget. Yield so a busy reader cannot starve writes
        // or prevent the connection from stopping.
        tokio::task::yield_now().await;
    }
    Ok(())
}

/// Writes queued frames in order until all senders close or a write fails.
async fn write_queued(
    mut writer: FrameWriter,
    mut outgoing: mpsc::UnboundedReceiver<OutgoingFrame>,
) -> Result<(), ConnectionError> {
    while let Some(frame) = outgoing.recv().await {
        // The frame keeps its share of the byte budget until the write ends.
        writer.send(frame.data).await?;
    }
    Ok(())
}

/// Passes a peer message to the node in a separate task, as Ankurah's WebSocket connectors do.
/// Handling a message may wait for a reply on this connection, so it must not block the next read.
fn dispatch(node: &dyn NodeComms, message: proto::NodeMessage) {
    let node = node.cloned();
    tokio::spawn(async move {
        // As with the WebSocket connectors, a message the node cannot handle does not end the connection.
        if let Err(error) = node.handle_message(message).await {
            warn!("could not handle peer message: {error:#}");
        }
    });
}

#[cfg(test)]
mod tests;
