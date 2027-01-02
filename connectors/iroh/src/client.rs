use ankurah_core::{
    connector::PeerConnectionError, error::NodeHaltReason, policy::PolicyAgent, storage::StorageEngine, Node,
};
use ankurah_proto as proto;
use ankurah_signals::{Get, Mut, Read, Wait};
use iroh::{Endpoint, EndpointAddr, EndpointId};
use std::{sync::Arc, time::Duration};
use tokio::{
    select,
    task::{JoinError, JoinHandle},
    time::{sleep, Instant},
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info};

use crate::{connection, connection::registry::PeerRegistry, error::WithCauses, ConnectionError, ALPN};

/// The state of a client's connection to a server.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum ConnectionState {
    /// The client has no active connection or error to report.
    Disconnected,
    /// The client is connecting to the server.
    Connecting {
        /// The server's endpoint id.
        endpoint_id: EndpointId,
    },
    /// The client has registered the server with its node and sent the server its own Presence.
    /// The server registers the client when it receives that Presence, and the connection ends if the server refuses
    /// it.
    Connected {
        /// The server's endpoint id.
        endpoint_id: EndpointId,
        /// The Presence received from the server.
        server_presence: proto::Presence,
    },
    /// The error that ended the last attempt, while the client waits to redial, or the reason the node halted.
    Error(ConnectionError),
}

/// The wait before the first redial.
const INITIAL_BACKOFF: Duration = Duration::from_secs(1);
/// The longest wait before a redial.
const MAX_BACKOFF: Duration = Duration::from_secs(30);
/// The connection duration that resets the reconnect backoff.
const LASTING_CONNECTION: Duration = Duration::from_secs(30);

struct Inner<SE, PA>
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    node: Node<SE, PA>,
    endpoint: Endpoint,
    server_addr: EndpointAddr,
    connection_state: Mut<ConnectionState>,
    shutdown: CancellationToken,
    registry: Arc<PeerRegistry>,
}

/// Connects your node to the node served at an iroh endpoint and keeps it connected.
///
/// The client uses the program's endpoint and never closes it. See [`ConnectionState::Connected`] for when the
/// connection is ready to exchange peer messages.
///
/// After a disconnect, the client waits one second before redialing. The delay doubles up to thirty seconds after
/// each failed attempt or connection lasting less than thirty seconds. A connection lasting at least thirty seconds
/// resets the delay to one second. The client stops when shut down or dropped, or when its node halts. It reports a
/// halt in its connection state.
///
/// Use one client per server. Two clients for the same pair of nodes repeatedly replace each other's registration.
pub struct IrohClient<SE, PA>
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    inner: Arc<Inner<SE, PA>>,
    task: Option<JoinHandle<()>>,
}

/// The outcome of a connection attempt and when it became connected.
struct Attempt {
    /// When the client reported itself connected, if it did.
    connected_at: Option<Instant>,
    /// How the attempt ended: `Ok` if the connection ended without an error.
    outcome: Result<(), ConnectionError>,
}

impl<SE, PA> IrohClient<SE, PA>
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    /// Creates a client that connects `node` to the node at `server_addr` through `endpoint`.
    ///
    /// Call this within a Tokio runtime because the connection runs in its own task.
    pub fn new(node: Node<SE, PA>, endpoint: Endpoint, server_addr: EndpointAddr) -> Self {
        info!("creating iroh client for endpoint {}", server_addr.id);

        let inner = Arc::new(Inner {
            registry: Arc::new(PeerRegistry::new(Box::new(node.clone()))),
            node,
            endpoint,
            server_addr,
            connection_state: Mut::new(ConnectionState::Disconnected),
            shutdown: CancellationToken::new(),
        });

        let task = tokio::spawn(Self::run_connection_loop(inner.clone()));
        Self {
            inner,
            task: Some(task),
        }
    }

    /// Returns the connection state as a reactive signal.
    pub fn state(&self) -> Read<ConnectionState> {
        self.inner.connection_state.read()
    }

    /// Returns whether the client is in [`ConnectionState::Connected`].
    pub fn is_connected(&self) -> bool {
        self.inner
            .connection_state
            .with(|state| matches!(state, ConnectionState::Connected { .. }))
    }

    /// Stops the client and waits for connection cleanup, including peer deregistration.
    ///
    /// The endpoint stays open because the program owns it. This fails only if the connection task panicked.
    pub async fn shutdown(mut self) -> Result<(), JoinError> {
        info!("shutting down iroh client");
        // Only this method and `Drop` take the task. This method consumes the client, so the task is still present.
        let task = self.task.take().expect("the client's task must still be present");
        self.inner.shutdown.cancel();
        task.await
    }

    /// Waits for [`ConnectionState::Connected`] or returns the next observed connection error.
    ///
    /// The client keeps retrying after an error. This wait may miss an error replaced by a new attempt before
    /// it is observed.
    pub async fn wait_connected(&self) -> Result<(), ConnectionError> {
        self.state()
            .wait_for(|state| match state {
                ConnectionState::Connected { .. } => Some(Ok(())),
                ConnectionState::Error(error) => Some(Err(error.clone())),
                ConnectionState::Disconnected | ConnectionState::Connecting { .. } => None,
            })
            .await
    }

    /// Returns the node id from the server's Presence while connected.
    pub fn server_node_id(&self) -> Option<proto::EntityId> {
        match self.state().get() {
            ConnectionState::Connected { server_presence, .. } => Some(server_presence.node_id),
            _ => None,
        }
    }

    async fn run_connection_loop(inner: Arc<Inner<SE, PA>>) {
        let mut backoff = INITIAL_BACKOFF;
        info!("starting iroh connection loop to endpoint {}", inner.server_addr.id);

        let halted = loop {
            let attempt = select! {
                biased;
                halted = Self::stopped(&inner) => break halted,
                attempt = Self::connect_once(&inner) => attempt,
            };
            if attempt
                .connected_at
                .is_some_and(|connected_at| connected_at.elapsed() >= LASTING_CONNECTION)
            {
                backoff = INITIAL_BACKOFF;
            }
            match attempt.outcome {
                Ok(()) => {
                    info!("connection to endpoint {} ended", inner.server_addr.id);
                    inner.connection_state.set(ConnectionState::Disconnected);
                }
                Err(error) => {
                    error!(
                        "connection to endpoint {} failed: {}",
                        inner.server_addr.id,
                        WithCauses(&error)
                    );
                    inner.connection_state.set(ConnectionState::Error(error));
                }
            }
            // Back off after clean disconnects too, to prevent a reconnect loop when the server repeatedly closes.
            info!("redialing endpoint {} in {:?}", inner.server_addr.id, backoff);
            select! {
                biased;
                halted = Self::stopped(&inner) => break halted,
                _ = sleep(backoff) => {}
            }
            backoff = (backoff * 2).min(MAX_BACKOFF);
        };

        inner.connection_state.set(match halted {
            Some(reason) => ConnectionState::Error(ConnectionError::Peer(PeerConnectionError::NodeHalted(reason))),
            None => ConnectionState::Disconnected,
        });
    }

    /// Waits until the loop must stop, returning `None` on shutdown or the reason the node halted.
    async fn stopped(inner: &Inner<SE, PA>) -> Option<NodeHaltReason> {
        select! {
            biased;
            _ = inner.shutdown.cancelled() => None,
            reason = connection::halted(&inner.node) => Some(reason),
        }
    }

    async fn connect_once(inner: &Inner<SE, PA>) -> Attempt {
        debug!("connecting to endpoint {}", inner.server_addr.id);
        let endpoint_id = inner.server_addr.id;
        inner.connection_state.set(ConnectionState::Connecting { endpoint_id });

        let mut connected_at = None;
        let outcome = async {
            let connection = inner.endpoint.connect(inner.server_addr.clone(), ALPN).await?;
            let outcome = connection::dial(&inner.node, &inner.registry, &connection, |server_presence| {
                info!(
                    "connected to node {} at endpoint {}",
                    server_presence.node_id, endpoint_id
                );
                connected_at = Some(Instant::now());
                inner.connection_state.set(ConnectionState::Connected {
                    endpoint_id,
                    server_presence: server_presence.clone(),
                });
            })
            .await;
            connection::close(&connection, &outcome);
            outcome
        }
        .await;
        Attempt { connected_at, outcome }
    }
}

impl<SE, PA> Drop for IrohClient<SE, PA>
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    /// Stops the connection task. Cleanup runs when the runtime next polls it; use [`IrohClient::shutdown`] to wait.
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            debug!("iroh client dropped; stopping its connection");
            self.inner.shutdown.cancel();
            self.inner.connection_state.set(ConnectionState::Disconnected);
            task.abort();
        }
    }
}
