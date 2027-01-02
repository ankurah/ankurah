use ankurah_core::connector::{ConnectionId, PeerStream, PeerStreams};
use ankurah_core::policy::PolicyAgent;
use ankurah_core::signals::{Read, Wait};
use ankurah_core::storage::StorageEngine;
use ankurah_core::NodeState;
use ankurah_proto as proto;
use async_trait::async_trait;
use tokio::sync::mpsc;
use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};

enum Delivery {
    Message(proto::NodeMessage),
    Stream(PeerStream),
}

fn pipe(end: tokio::io::DuplexStream, signed: bool) -> PeerStream {
    let (read, write) = tokio::io::split(end);
    let stream = PeerStream::new(read.compat(), write.compat_write());
    if signed {
        stream
    } else {
        stream.trust_transport()
    }
}

use ankurah_core::connector::{PeerSender, SendError};
use ankurah_core::node::{Node, WeakNode};

#[derive(Clone)]
/// Sender for local process connection
pub struct LocalProcessSender {
    sender: mpsc::Sender<Delivery>,
    abort: tokio::sync::watch::Sender<bool>,
    connection: ConnectionId,
    node_id: proto::EntityId,
    signed: bool,
}

#[async_trait]
impl PeerStreams for LocalProcessSender {
    fn connection_id(&self) -> ConnectionId { self.connection }

    fn abort(&self) { self.abort.send_replace(true); }

    async fn open(&self) -> Result<PeerStream, SendError> {
        let (local, remote) = tokio::io::duplex(64 * 1024);
        self.sender.send(Delivery::Stream(pipe(remote, self.signed))).await.map_err(|_| SendError::ConnectionClosed)?;
        Ok(pipe(local, self.signed))
    }
}

impl PeerSender for LocalProcessSender {
    fn streams(&self) -> Option<&dyn PeerStreams> { Some(self) }
    fn send_message(&self, message: proto::NodeMessage) -> Result<(), SendError> {
        self.sender.try_send(Delivery::Message(message)).map_err(|_| SendError::ConnectionClosed)?;
        Ok(())
    }

    fn recipient_node_id(&self) -> proto::EntityId { self.node_id }

    fn cloned(&self) -> Box<dyn PeerSender> { Box::new(self.clone()) }
}

/// connector which establishes one sender between each of the two given nodes
pub struct LocalProcessConnection<SE1, PA1, SE2, PA2>
where
    SE1: StorageEngine + Send + Sync + 'static,
    PA1: PolicyAgent + Send + Sync + 'static,
    SE2: StorageEngine + Send + Sync + 'static,
    PA2: PolicyAgent + Send + Sync + 'static,
{
    connection: ConnectionId,
    receiver1_task: tokio::task::JoinHandle<()>,
    receiver2_task: tokio::task::JoinHandle<()>,
    node1: WeakNode<SE1, PA1>,
    node2: WeakNode<SE2, PA2>,
    node1_id: proto::EntityId,
    node2_id: proto::EntityId,
}

impl<SE1, PA1, SE2, PA2> LocalProcessConnection<SE1, PA1, SE2, PA2>
where
    SE1: StorageEngine + Send + Sync + 'static,
    PA1: PolicyAgent + Send + Sync + 'static,
    SE2: StorageEngine + Send + Sync + 'static,
    PA2: PolicyAgent + Send + Sync + 'static,
{
    /// Establish an in-process connection using the integrity of the private pipes.
    pub async fn new(node1: &Node<SE1, PA1>, node2: &Node<SE2, PA2>) -> anyhow::Result<Self> { Self::connect(node1, node2, false).await }

    /// Require signed streams in both directions, including on local pipes.
    pub async fn new_signed(node1: &Node<SE1, PA1>, node2: &Node<SE2, PA2>) -> anyhow::Result<Self> {
        Self::connect(node1, node2, true).await
    }

    async fn connect(node1: &Node<SE1, PA1>, node2: &Node<SE2, PA2>, signed: bool) -> anyhow::Result<Self> {
        let (node1_tx, node1_rx) = mpsc::channel(1024);
        let (node2_tx, node2_rx) = mpsc::channel(1024);

        let connection = ConnectionId::new();
        let (abort, closed) = tokio::sync::watch::channel(false);
        let register_node1 = async {
            node1
                .register_peer(
                    node2.presence().await?,
                    Box::new(LocalProcessSender { connection, signed, abort: abort.clone(), sender: node2_tx, node_id: node2.id }),
                )
                .await
        };
        let register_node2 = async {
            node2
                .register_peer(
                    node1.presence().await?,
                    Box::new(LocalProcessSender { connection, signed, abort: abort.clone(), sender: node1_tx, node_id: node1.id }),
                )
                .await
        };
        register_node1.await?;
        if let Err(error) = register_node2.await {
            node1.deregister_connection(node2.id, connection);
            return Err(error.into());
        }

        let receiver1_task = Self::setup_receiver(node1.clone(), node2.id, node2.state(), connection, node1_rx, closed.clone());
        let receiver2_task = Self::setup_receiver(node2.clone(), node1.id, node1.state(), connection, node2_rx, closed.clone());

        Ok(Self {
            connection,
            node1: node1.weak(),
            node2: node2.weak(),
            node1_id: node1.id,
            node2_id: node2.id,
            receiver1_task,
            receiver2_task,
        })
    }

    fn setup_receiver<SE, PA>(
        node: Node<SE, PA>,
        peer_id: proto::EntityId,
        peer_state: Read<NodeState>,
        connection: ConnectionId,
        mut rx: mpsc::Receiver<Delivery>,
        mut closed: tokio::sync::watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()>
    where
        SE: StorageEngine + Send + Sync + 'static,
        PA: PolicyAgent + Send + Sync + 'static,
    {
        tokio::spawn(async move {
            let node_state = node.state();
            loop {
                let message = tokio::select! {
                    biased;
                    _ = closed.wait_for(|abort| *abort) => break,
                    _ = node_state.wait_for(|state| state.halt_reason().is_some()) => break,
                    _ = peer_state.wait_for(|state| state.halt_reason().is_some()) => break,
                    message = rx.recv() => match message { Some(message) => message, None => break },
                };
                let node = node.clone();
                tokio::spawn(async move {
                    let result = match message {
                        Delivery::Message(message) if message.is_control_from(peer_id) => node.handle_message(message).await,
                        Delivery::Message(_) => Err(anyhow::anyhow!("invalid peer control message")),
                        Delivery::Stream(stream) => node.handle_stream(peer_id, connection, stream).await,
                    };
                    if let Err(error) = result {
                        tracing::debug!(%error, "local peer dispatch ended");
                    }
                });
            }
            node.deregister_connection(peer_id, connection);
        })
    }
}

impl<SE1, PA1, SE2, PA2> Drop for LocalProcessConnection<SE1, PA1, SE2, PA2>
where
    SE1: StorageEngine + Send + Sync + 'static,
    PA1: PolicyAgent + Send + Sync + 'static,
    SE2: StorageEngine + Send + Sync + 'static,
    PA2: PolicyAgent + Send + Sync + 'static,
{
    fn drop(&mut self) {
        self.receiver1_task.abort();
        self.receiver2_task.abort();
        if let Some(node1) = self.node1.upgrade() {
            node1.deregister_connection(self.node2_id, self.connection);
        }
        if let Some(node2) = self.node2.upgrade() {
            node2.deregister_connection(self.node1_id, self.connection);
        }
    }
}
