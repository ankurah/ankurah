use ankurah_core::connector::{PeerSender, SendError};
use ankurah_proto as proto;
use async_trait::async_trait;
use tokio::sync::mpsc;
use tracing::{debug, warn};

/// PeerSender implementation for websocket connections
#[derive(Clone)]
pub struct WebsocketPeerSender {
    pub(crate) mux: ankurah_websocket_stream::Mux,
    tx: mpsc::UnboundedSender<Vec<u8>>,
    recipient_node_id: proto::EntityId,
}

impl WebsocketPeerSender {
    pub fn new(recipient_node_id: proto::EntityId) -> (Self, mpsc::UnboundedReceiver<Vec<u8>>) {
        Self::with_policy(recipient_node_id, Default::default())
    }

    pub(crate) fn with_policy(
        recipient_node_id: proto::EntityId,
        policy: ankurah_websocket_stream::StreamPolicy,
    ) -> (Self, mpsc::UnboundedReceiver<Vec<u8>>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let output = tx.clone();
        let mux = ankurah_websocket_stream::Mux::with_policy(true, policy, move |data| {
            output.send(data).map_err(|_| std::io::ErrorKind::BrokenPipe.into())
        });
        (Self { tx, recipient_node_id, mux }, rx)
    }
}

#[async_trait]
impl PeerSender for WebsocketPeerSender {
    fn streams(&self) -> Option<&dyn ankurah_core::connector::PeerStreams> { Some(&self.mux) }

    fn send_message(&self, message: proto::NodeMessage) -> Result<(), SendError> {
        debug!("Queuing message for peer {}", self.recipient_node_id);

        let data = bincode::serialize(&proto::Message::PeerMessage(message)).map_err(anyhow::Error::from)?;
        self.tx.send(data).map_err(|_| {
            warn!("Failed to send message to peer {} - channel closed", self.recipient_node_id);
            SendError::ConnectionClosed
        })
    }

    fn recipient_node_id(&self) -> proto::EntityId { self.recipient_node_id }

    fn cloned(&self) -> Box<dyn PeerSender> { Box::new(self.clone()) }
}
