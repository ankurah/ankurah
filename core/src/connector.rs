use ankurah_proto as proto;
pub use ankurah_proto_stream::{PeerStream, StreamId};
use async_trait::async_trait;

/// A local token shared by a connector's sender and its incoming stream dispatcher.
/// A reconnect to the same node gets a different token.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ConnectionId(u128);

impl ConnectionId {
    pub fn new() -> Self { Self(rand::random()) }
}

impl Default for ConnectionId {
    fn default() -> Self { Self::new() }
}

/// Opening must not hold up incoming dispatch, including replies on other streams.
#[async_trait]
pub trait PeerStreams: Send + Sync {
    fn connection_id(&self) -> ConnectionId;
    async fn open(&self) -> Result<PeerStream, SendError>;
    /// End this registration on both sides. A lost live update must cause
    /// resubscription, never a silently stale query on a healthy connection.
    fn abort(&self);
}

use crate::{policy::PolicyAgent, storage::StorageEngine, Node, NodeState};

/// A peer rejected before its connection becomes available to the node.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum PeerConnectionError {
    #[error("{0}")]
    Protocol(#[from] proto::PresenceRejection),
    #[error("node halted: {0}")]
    NodeHalted(#[from] crate::error::NodeHaltReason),
}

#[async_trait]
pub trait PeerSender: Send + Sync {
    /// Message-only transports (including the deterministic simulator) can
    /// retain whole-message dispatch. Production connectors supply streams.
    fn streams(&self) -> Option<&dyn PeerStreams> { None }
    fn send_message(&self, message: proto::NodeMessage) -> Result<(), SendError>;
    /// The node ID of the recipient of this message
    fn recipient_node_id(&self) -> proto::EntityId;
    fn cloned(&self) -> Box<dyn PeerSender>;
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum SendError {
    #[error("Connection closed")]
    ConnectionClosed,
    #[error("Send timeout")]
    Timeout,
    #[error("Other error: {0}")]
    Other(#[source] std::sync::Arc<anyhow::Error>),
    #[error("Unknown error")]
    Unknown,
}

impl From<anyhow::Error> for SendError {
    fn from(error: anyhow::Error) -> Self { Self::Other(std::sync::Arc::new(error)) }
}

#[async_trait]
pub trait NodeComms: Send + Sync {
    fn id(&self) -> proto::EntityId;
    /// Build our handshake identity while the node is running or starting.
    async fn presence(&self) -> Result<proto::Presence, crate::error::NodeHaltReason>;
    async fn register_peer(&self, presence: proto::Presence, sender: Box<dyn PeerSender>) -> Result<(), PeerConnectionError>;
    fn state(&self) -> ankurah_signals::Read<NodeState>;
    fn deregister_peer(&self, node_id: proto::EntityId);
    fn deregister_connection(&self, peer: proto::EntityId, _connection: ConnectionId) { self.deregister_peer(peer) }
    async fn handle_stream(&self, _peer: proto::EntityId, _connection: ConnectionId, _stream: PeerStream) -> anyhow::Result<()> {
        anyhow::bail!("this node does not accept peer streams")
    }
    async fn handle_message(&self, message: proto::NodeMessage) -> anyhow::Result<()>;
    fn cloned(&self) -> Box<dyn NodeComms>;
}

#[async_trait]
impl<SE: StorageEngine + Send + Sync + 'static, PA: PolicyAgent + Send + Sync + 'static> NodeComms for Node<SE, PA> {
    fn id(&self) -> proto::EntityId { self.id }
    async fn presence(&self) -> Result<proto::Presence, crate::error::NodeHaltReason> { self.presence().await }
    async fn register_peer(&self, presence: proto::Presence, sender: Box<dyn PeerSender>) -> Result<(), PeerConnectionError> {
        self.register_peer(presence, sender).await
    }
    fn state(&self) -> ankurah_signals::Read<NodeState> { self.state() }
    fn deregister_peer(&self, node_id: proto::EntityId) {
        //
        self.deregister_peer(node_id);
    }
    fn deregister_connection(&self, peer: proto::EntityId, connection: ConnectionId) { self.deregister_connection(peer, connection) }
    async fn handle_stream(&self, peer: proto::EntityId, connection: ConnectionId, stream: PeerStream) -> anyhow::Result<()> {
        self.handle_stream(peer, connection, stream).await
    }
    async fn handle_message(&self, message: proto::NodeMessage) -> anyhow::Result<()> {
        //
        self.handle_message(message).await
    }
    fn cloned(&self) -> Box<dyn NodeComms> { Box::new(self.clone()) }
}
