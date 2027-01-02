use ankurah_core::{connector::PeerConnectionError, policy::PolicyAgent, storage::StorageEngine, Node};
use iroh::{
    endpoint::Connection,
    protocol::{AcceptError, ProtocolHandler},
};
use std::{fmt, sync::Arc};
use tokio::select;
use tokio_util::sync::CancellationToken;
use tracing::debug;

use crate::{connection, connection::registry::PeerRegistry, error::WithCauses, ConnectionError};

/// An iroh protocol handler that accepts connections from a node's Ankurah peers.
///
/// The program mounts the server on its own router, alongside its other protocols:
/// `Router::builder(endpoint).accept(ALPN, IrohServer::new(node))`. The server ends its connections when the router
/// shuts down or the node halts.
pub struct IrohServer<SE, PA>
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    node: Node<SE, PA>,
    shutdown: CancellationToken,
    registry: Arc<PeerRegistry>,
}

impl<SE, PA> IrohServer<SE, PA>
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    /// Creates a protocol handler that accepts connections from `node`'s peers.
    pub fn new(node: Node<SE, PA>) -> Self {
        Self {
            registry: Arc::new(PeerRegistry::new(Box::new(node.clone()))),
            node,
            shutdown: CancellationToken::new(),
        }
    }
}

impl<SE, PA> fmt::Debug for IrohServer<SE, PA>
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IrohServer").field("node_id", &self.node.id).finish()
    }
}

impl<SE, PA> ProtocolHandler for IrohServer<SE, PA>
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        let endpoint_id = connection.remote_id();
        debug!("accepted iroh connection from endpoint {endpoint_id}");
        let outcome = select! {
            biased;
            _ = self.shutdown.cancelled() => Ok(()),
            reason = connection::halted(&self.node) => {
                Err(ConnectionError::Peer(PeerConnectionError::NodeHalted(reason)))
            },
            outcome = connection::accept(&self.node, &self.registry, &connection) => outcome,
        };
        connection::close(&connection, &outcome);
        // iroh's router logs only the error's own message, which leaves out its causes.
        if let Err(error) = &outcome {
            debug!("connection from endpoint {endpoint_id} failed: {}", WithCauses(error));
        }
        outcome.map_err(AcceptError::from_err)
    }

    /// Signals all connections to stop. Each task cleans up its peer registration when it next runs.
    async fn shutdown(&self) {
        self.shutdown.cancel()
    }
}
