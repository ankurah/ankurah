//! Shared setup for loopback connection tests.

use super::*;
use super::{
    handshake::{peer_presence, receive_handshake, register_or_refuse, send_handshake, MAX_HANDSHAKE_FRAME_LENGTH},
    sender::IrohPeerSender,
};
use iroh::{
    endpoint::{presets, PortmapperConfig, QuicTransportConfig, VarInt},
    Endpoint, EndpointAddr,
};
use std::time::Duration;
use tokio::{task::JoinHandle, time::timeout};

use crate::{
    fake_node::{presence, FakeNode},
    ALPN,
};

// A smaller receive window makes it easy to exercise flow control with a single frame.
const STREAM_RECEIVE_WINDOW: u32 = 64 * 1024;
const LARGE_ACK: usize = 1024 * 1024;
const SCENARIO_TIMEOUT: Duration = Duration::from_secs(30);

/// Fails a stalled scenario after thirty seconds.
async fn bounded(scenario: impl Future<Output = ()>) {
    timeout(SCENARIO_TIMEOUT, scenario)
        .await
        .unwrap_or_else(|_| panic!("the scenario did not finish within {SCENARIO_TIMEOUT:?}"));
}

/// Binds an endpoint that connects only on this machine and grants its peers the small stream receive window.
async fn bind_endpoint() -> Endpoint {
    let transport = QuicTransportConfig::builder()
        .stream_receive_window(VarInt::from_u32(STREAM_RECEIVE_WINDOW))
        .build();
    Endpoint::builder(presets::Minimal)
        .clear_ip_transports()
        .bind_addr("127.0.0.1:0")
        .expect("the loopback address must be a valid bind address")
        .portmapper_config(PortmapperConfig::Disabled)
        .transport_config(transport)
        .alpns(vec![ALPN.to_vec()])
        .bind()
        .await
        .expect("the endpoint must bind")
}

/// Both ends of a loopback connection.
struct ConnectionPair {
    server: Connection,
    client: Connection,
    endpoints: [Endpoint; 2],
}

impl ConnectionPair {
    async fn new() -> Self {
        let (server_endpoint, client_endpoint) = (bind_endpoint().await, bind_endpoint().await);
        let server_addr = server_endpoint
            .bound_sockets()
            .into_iter()
            .fold(EndpointAddr::new(server_endpoint.id()), EndpointAddr::with_ip_addr);
        let (server, client) = tokio::join!(
            async {
                let incoming = server_endpoint
                    .accept()
                    .await
                    .expect("the server endpoint must be open");
                incoming.await.expect("the server must accept the connection")
            },
            async {
                client_endpoint
                    .connect(server_addr, ALPN)
                    .await
                    .expect("the client must connect")
            },
        );
        Self {
            server,
            client,
            endpoints: [server_endpoint, client_endpoint],
        }
    }

    async fn close(self) {
        for endpoint in self.endpoints {
            endpoint.close().await;
        }
    }
}

fn registry_of(node: &FakeNode) -> Arc<PeerRegistry> {
    Arc::new(PeerRegistry::new(Box::new(node.clone())))
}

/// A task running one side of the connection.
type ConnectionTask = JoinHandle<Result<(), ConnectionError>>;

fn serve_server(node: &FakeNode, registry: &Arc<PeerRegistry>, connection: &Connection) -> ConnectionTask {
    let (node, registry, connection) = (node.clone(), registry.clone(), connection.clone());
    tokio::spawn(async move { accept(&node, &registry, &connection).await })
}

fn serve_client(node: &FakeNode, registry: &Arc<PeerRegistry>, connection: &Connection) -> ConnectionTask {
    let (node, registry, connection) = (node.clone(), registry.clone(), connection.clone());
    tokio::spawn(async move { dial(&node, &registry, &connection, |_| {}).await })
}

/// Completes the client handshake without reading subsequent peer messages.
async fn handshake_as_client(connection: &Connection, node_id: proto::EntityId) -> Frames {
    let (send, receive) = connection.accept_bi().await.expect("the server must open the stream");
    let mut frames = Frames::new(send, receive, MAX_HANDSHAKE_FRAME_LENGTH);
    let server_presence = receive_handshake(&mut frames)
        .await
        .expect("the server must send its Presence");
    assert!(matches!(server_presence, proto::Message::Presence(_)));
    send_handshake(&mut frames, &proto::Message::Presence(presence(node_id)))
        .await
        .expect("the client's Presence must be sent");
    frames
}

async fn wait_until(what: &str, condition: impl Fn() -> bool) {
    timeout(Duration::from_secs(10), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

async fn outcome_of(serving: ConnectionTask, expectation: &str) -> Result<(), ConnectionError> {
    timeout(Duration::from_secs(5), serving)
        .await
        .unwrap_or_else(|_| panic!("{expectation}"))
        .expect("the connection's task must not panic")
}

mod flow_control;
mod registration;
