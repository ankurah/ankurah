//! Presence exchange and peer admission, including frame limits, step deadlines, and refusal delivery.

use ankurah_core::connector::{NodeComms, PeerConnectionError};
use ankurah_proto as proto;
use iroh::endpoint::Connection;
use std::{future::Future, sync::Arc, time::Duration};
use tokio::{sync::mpsc, time::timeout};
use tracing::debug;

use super::{
    control::ConnectionControl,
    frames::{Frames, MAX_FRAME_LENGTH},
    registry::{PeerRegistration, PeerRegistry},
    sender::{IrohPeerSender, OutgoingFrame},
};
use crate::{error::WithCauses, ConnectionError};

/// The largest frame allowed before the peer is registered.
/// This prevents a peer from reserving the full frame allowance with a length prefix and then stalling.
pub(super) const MAX_HANDSHAKE_FRAME_LENGTH: usize = 64 * 1024;

/// The timeout for each network step of the handshake.
/// This prevents a peer from keeping a connection open without completing Ankurah's handshake after QUIC connects.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Runs one handshake step with a timeout.
async fn handshake_step<T, E>(step: impl Future<Output = Result<T, E>>) -> Result<T, ConnectionError>
where
    ConnectionError: From<E>,
{
    Ok(timeout(HANDSHAKE_TIMEOUT, step)
        .await
        .map_err(|_| ConnectionError::HandshakeTimeout)??)
}

/// Opens the stream, advertises this node, and registers the client.
pub(super) async fn accept(
    node: &dyn NodeComms,
    registry: &Arc<PeerRegistry>,
    connection: &Connection,
) -> Result<(Frames, RegisteredPeer), ConnectionError> {
    // A halted node must not advertise its Presence or register peers.
    let presence = node.presence().await.map_err(PeerConnectionError::from)?;
    let (send, receive) = handshake_step(connection.open_bi()).await?;
    let mut frames = Frames::new(send, receive, MAX_HANDSHAKE_FRAME_LENGTH);
    // The client cannot see the new stream until the server writes to it.
    send_handshake(&mut frames, &proto::Message::Presence(presence)).await?;
    let client = peer_presence(&mut frames).await?;
    let registered = register_or_refuse(connection, registry, &mut frames, client).await?;
    Ok((frames, registered))
}

/// Registers the server before sending this node's Presence.
pub(super) async fn dial(
    node: &dyn NodeComms,
    registry: &Arc<PeerRegistry>,
    connection: &Connection,
    on_registered: impl FnOnce(&proto::Presence),
) -> Result<(Frames, RegisteredPeer), ConnectionError> {
    let (send, receive) = handshake_step(connection.accept_bi()).await?;
    let mut frames = Frames::new(send, receive, MAX_HANDSHAKE_FRAME_LENGTH);
    let server = peer_presence(&mut frames).await?;
    let registered = register_or_refuse(connection, registry, &mut frames, server.clone()).await?;
    let presence = node.presence().await.map_err(PeerConnectionError::from)?;
    send_handshake(&mut frames, &proto::Message::Presence(presence)).await?;
    on_registered(&server);
    Ok((frames, registered))
}

/// Sends one handshake message with a timeout.
/// A peer can complete the QUIC handshake without granting enough receive capacity for the node's Presence.
pub(super) async fn send_handshake(frames: &mut Frames, message: &proto::Message) -> Result<(), ConnectionError> {
    let data = bincode::serialize(message)?;
    handshake_step(frames.writer.send(data)).await
}

/// Receives the peer's next handshake message.
pub(super) async fn receive_handshake(frames: &mut Frames) -> Result<proto::Message, ConnectionError> {
    let bytes = handshake_step(async {
        frames
            .reader
            .receive_bytes()
            .await
            .unwrap_or(Err(ConnectionError::ClosedBeforePresence))
    })
    .await?;
    if let Some(rejection) = proto::PresenceRejection::for_frame(&bytes) {
        let _ = send_refusal(frames, rejection.clone()).await;
        return Err(PeerConnectionError::Protocol(rejection).into());
    }
    Ok(bincode::deserialize(&bytes)?)
}

/// Delivers a refusal before the connection closes.
async fn send_refusal(frames: &mut Frames, rejection: proto::PresenceRejection) -> Result<(), ConnectionError> {
    send_handshake(frames, &proto::Message::PresenceRejected(rejection)).await?;
    frames.writer.finish()?;
    // Wait for acknowledgment or a stop from the peer; closing immediately could discard the refusal.
    handshake_step(frames.writer.stopped()).await?;
    Ok(())
}

/// Reads the peer's Presence, which must be its first message unless the peer refuses the node's.
pub(super) async fn peer_presence(frames: &mut Frames) -> Result<proto::Presence, ConnectionError> {
    match receive_handshake(frames).await? {
        proto::Message::Presence(presence) => Ok(presence),
        proto::Message::PresenceRejected(rejection) => Err(PeerConnectionError::Protocol(rejection).into()),
        proto::Message::PeerMessage(_) => Err(ConnectionError::MessageBeforePresence),
    }
}

/// A registered peer and its outgoing message queue.
pub(super) struct RegisteredPeer {
    pub(super) peer: proto::EntityId,
    pub(super) id: ankurah_core::connector::ConnectionId,
    pub(super) registration: PeerRegistration,
    pub(super) outgoing: mpsc::UnboundedReceiver<OutgoingFrame>,
    pub(super) control: Arc<ConnectionControl>,
}

/// Registers the peer with the node, or refuses it.
/// As with Ankurah's other connectors, a peer that uses another protocol version receives `PresenceRejected`
/// before the connection closes.
pub(super) async fn register_or_refuse(
    connection: &Connection,
    registry: &Arc<PeerRegistry>,
    frames: &mut Frames,
    presence: proto::Presence,
) -> Result<RegisteredPeer, ConnectionError> {
    let peer = presence.node_id;
    let (mut sender, outgoing, control) = IrohPeerSender::new(peer);
    sender.connection = Some(connection.clone());
    let id = control.id;
    match registry.register(presence, sender, control.clone()).await {
        Ok(registration) => {
            frames.set_max_frame_length(MAX_FRAME_LENGTH);
            Ok(RegisteredPeer {
                peer,
                id,
                registration,
                outgoing,
                control,
            })
        }
        Err(PeerConnectionError::Protocol(rejection)) => {
            // Failure to deliver the refusal does not change the reason for refusing the peer.
            if let Err(error) = send_refusal(frames, rejection.clone()).await {
                debug!("could not send the refusal to the peer: {}", WithCauses(&error));
            }
            Err(PeerConnectionError::Protocol(rejection).into())
        }
        Err(error) => Err(error.into()),
    }
}

#[cfg(test)]
mod tests;
