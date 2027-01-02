use ankurah_core::storage::StorageEngine;
use ankurah_core::{connector::PeerConnectionError, signals::Wait};
use ankurah_proto as proto;
use ankurah_websocket_stream::StreamPolicy;
use anyhow::Result;
use axum::{
    extract::{
        ws::{WebSocket, WebSocketUpgrade},
        State,
    },
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use axum_extra::{headers, TypedHeader};
use bincode::deserialize;
use futures_util::StreamExt;
use std::net::IpAddr;
use std::{future::Future, net::SocketAddr, ops::ControlFlow, pin::Pin, time::Duration};
use tower::ServiceBuilder;
use tower_http::trace::{DefaultMakeSpan, DefaultOnRequest, DefaultOnResponse, TraceLayer};
#[cfg(feature = "instrument")]
use tracing::instrument;
use tracing::{debug, error, info, warn, Level};

use ankurah_core::{node::Node, policy::PolicyAgent};

use crate::{client_ip::SmartClientIp, OptionalUserAgent};

use super::state::Connection;

// A peer that cannot decode our Presence will never send its own, so the
// pre-establishment state must not be allowed to live for the socket lifetime.
const INITIAL_PRESENCE_TIMEOUT: Duration = Duration::from_secs(10);

pub struct WebsocketServer<SE, PA>
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    node: Option<Node<SE, PA>>,
    stream_policy: StreamPolicy,
}

impl<SE, PA> WebsocketServer<SE, PA>
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    pub fn new(node: Node<SE, PA>) -> Self { Self { node: Some(node), stream_policy: StreamPolicy::default() } }

    /// Permit unsigned streams with clients that also opt in. Only use
    /// where every connection and any TLS termination are trusted.
    pub fn trust_transport(mut self) -> Self {
        self.stream_policy = StreamPolicy::TrustTransport;
        self
    }

    pub fn route_handler(
        &self,
    ) -> impl Clone + Send + 'static + Fn(WebSocketUpgrade, SmartClientIp, OptionalUserAgent) -> Pin<Box<dyn Future<Output = Response> + Send>>
    {
        let node = self.node.as_ref().expect("websocket server cannot produce a route after being run").clone();

        let stream_policy = self.stream_policy;
        move |ws: WebSocketUpgrade, SmartClientIp(client_ip): SmartClientIp, OptionalUserAgent(user_agent)| {
            let node = node.clone();
            Box::pin(async move { upgrade_connection(ws, client_ip, user_agent, node, stream_policy) })
        }
    }

    pub async fn run(&mut self, bind_address: &str) -> Result<()> {
        let Some(node) = self.node.take() else {
            return Err(anyhow::anyhow!("Already been run"));
        };
        let app = Router::new().route("/ws", get(ws_handler)).with_state((node, self.stream_policy)).layer(
            ServiceBuilder::new()
                .layer(
                    TraceLayer::new_for_http()
                        .make_span_with(DefaultMakeSpan::new().level(Level::INFO))
                        .on_request(DefaultOnRequest::new().level(Level::INFO))
                        .on_response(DefaultOnResponse::new().level(Level::INFO)),
                )
                .into_inner(),
        );

        let listener = tokio::net::TcpListener::bind(bind_address).await?;
        info!("Websocket server listening on {}", listener.local_addr()?);

        axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>()).await?;

        Ok(())
    }
}

async fn ws_handler<SE, PA>(
    ws: WebSocketUpgrade,
    SmartClientIp(client_ip): SmartClientIp,
    user_agent: Option<TypedHeader<headers::UserAgent>>,
    State((node, stream_policy)): State<(Node<SE, PA>, StreamPolicy)>,
) -> impl IntoResponse
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    let user_agent = user_agent.map(|TypedHeader(user_agent)| user_agent.to_string());
    upgrade_connection(ws, client_ip, user_agent, node, stream_policy)
}

fn upgrade_connection<SE, PA>(
    ws: WebSocketUpgrade,
    client_ip: IpAddr,
    user_agent: Option<String>,
    node: Node<SE, PA>,
    stream_policy: StreamPolicy,
) -> Response
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    debug!("Websocket server upgrading connection");
    let user_agent = format_user_agent(user_agent);
    debug!("`{user_agent}` at {client_ip} connected.");
    ws.on_upgrade(move |socket| handle_websocket(socket, client_ip, node, stream_policy))
}

fn format_user_agent(user_agent: Option<String>) -> String { user_agent.unwrap_or_else(|| String::from("Unknown browser")) }

#[cfg_attr(feature = "instrument", instrument(level = "debug", skip_all, fields(client_ip = %client_ip)))]
async fn handle_websocket<SE, PA>(socket: WebSocket, client_ip: IpAddr, node: Node<SE, PA>, stream_policy: StreamPolicy)
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    info!("Websocket server connected to {}", client_ip);

    let presence = match node.presence().await {
        Ok(presence) => presence,
        Err(error) => {
            warn!("Cannot admit websocket peer at {client_ip}: {error}");
            return;
        }
    };

    let (sender, mut receiver) = socket.split();
    let mut conn = Connection::Initial(Some(sender));
    let initial_presence_deadline = tokio::time::Instant::now() + INITIAL_PRESENCE_TIMEOUT;

    // Immediately send server presence after connection
    if let Err(e) = conn.send(proto::Message::Presence(presence)).await {
        debug!("Error sending presence to {client_ip}: {:?}", e);
        return;
    }

    let node_state = node.state();
    let receive = async {
        loop {
            let next = if matches!(conn, Connection::Initial(_)) {
                match tokio::time::timeout_at(initial_presence_deadline, receiver.next()).await {
                    Ok(next) => next,
                    Err(_) => {
                        warn!("Peer at {client_ip} did not send presence within {INITIAL_PRESENCE_TIMEOUT:?}; closing");
                        break;
                    }
                }
            } else if let Connection::Established(sender) = &conn {
                tokio::select! {
                    _ = sender.mux.stopped() => break,
                    next = receiver.next() => next,
                }
            } else {
                break;
            };
            let Some(msg) = next else { break };

            if let Ok(msg) = msg {
                if process_message(msg, client_ip, &mut conn, node.clone(), stream_policy).await.is_break() {
                    break;
                }
            } else {
                debug!("client {client_ip} abruptly disconnected");
                break;
            }
        }
    };
    tokio::select! {
        biased;
        _ = node_state.wait_for(|state| state.halt_reason().is_some()) => {}
        _ = receive => {}
    }

    // Clean up peer registration if we had registered one
    if let Connection::Established(peer_sender) = conn {
        use ankurah_core::connector::{PeerSender, PeerStreams};
        peer_sender.mux.close();
        node.deregister_connection(peer_sender.recipient_node_id(), peer_sender.mux.connection_id());
    }

    debug!("Websocket context {client_ip} destroyed");
}

#[cfg_attr(feature = "instrument", instrument(level = "debug", skip_all, fields(client_ip = %client_ip)))]
async fn process_message<SE, PA>(
    msg: axum::extract::ws::Message,
    client_ip: IpAddr,
    state: &mut Connection,
    node: Node<SE, PA>,
    stream_policy: StreamPolicy,
) -> ControlFlow<(), ()>
where
    SE: StorageEngine + Send + Sync + 'static,
    PA: PolicyAgent + Send + Sync + 'static,
{
    match msg {
        axum::extract::ws::Message::Binary(d) => {
            debug!(">>> {} sent {} bytes", client_ip, d.len());

            if ankurah_websocket_stream::Mux::is_frame(&d) {
                use ankurah_core::connector::{PeerSender, PeerStreams};
                let Connection::Established(sender) = state else { return ControlFlow::Break(()) };
                match sender.mux.receive(&d) {
                    Ok(Some(stream)) => {
                        let peer = sender.recipient_node_id();
                        let id = sender.mux.connection_id();
                        tokio::spawn(async move {
                            if let Err(error) = node.handle_stream(peer, id, stream).await {
                                debug!("stream ended: {error:#}");
                            }
                        });
                    }
                    Ok(None) => {}
                    Err(_) => return ControlFlow::Break(()),
                }
                return ControlFlow::Continue(());
            }
            if let Ok(message) = deserialize::<proto::Message>(&d) {
                match message {
                    proto::Message::Presence(presence) => {
                        // Pre-check the version while we can still reply through the
                        // connection and await the flush; register_peer re-enforces
                        // this for every transport.
                        if !proto::protocol_compatible(presence.protocol_version) {
                            let rejection =
                                proto::PresenceRejection { expected: proto::PROTOCOL_VERSION, received: presence.protocol_version };
                            warn!("Refusing peer at {client_ip}: {rejection}");
                            let _ = state.send(proto::Message::PresenceRejected(rejection)).await;
                            return ControlFlow::Break(());
                        }
                        match state {
                            Connection::Initial(sender) => {
                                if let Some(sender) = sender.take() {
                                    debug!("Received client presence from {}", client_ip);

                                    use super::sender::WebSocketClientSender;
                                    // Register peer sender for this client
                                    let sender = WebSocketClientSender::new(presence.node_id, stream_policy, sender);

                                    match node.register_peer(presence, Box::new(sender.clone())).await {
                                        Ok(()) => *state = Connection::Established(sender),
                                        Err(rejection) => {
                                            warn!("Refusing peer at {client_ip}: {rejection}");
                                            if let PeerConnectionError::Protocol(rejection) = rejection {
                                                let _ = sender.send_message(proto::Message::PresenceRejected(rejection));
                                            }
                                            return ControlFlow::Break(());
                                        }
                                    }
                                }
                            }
                            _ => warn!("Received presence from {} but already have a peer sender - ignoring", client_ip),
                        }
                    }
                    proto::Message::PeerMessage(msg) => {
                        if let Connection::Established(sender) = state {
                            use ankurah_core::connector::PeerSender;
                            if !msg.is_control_from(sender.recipient_node_id()) {
                                return ControlFlow::Break(());
                            }
                            tokio::spawn(async move {
                                if let Err(e) = node.handle_message(msg).await {
                                    error!("Error handling message from {}: {:?}", client_ip, e);
                                }
                            });
                        } else {
                            warn!("Received peer message from {} but not connected as a peer", client_ip);
                        }
                    }
                    proto::Message::PresenceRejected(rejection) => {
                        warn!("Peer at {} refused our presence: {}", client_ip, rejection);
                        return ControlFlow::Break(());
                    }
                }
            } else if let Connection::Initial(_) = state {
                // A peer whose handshake we cannot read will never establish;
                // close instead of leaving the connection dangling.
                error!("Failed to deserialize handshake message from {client_ip}; closing");
                return ControlFlow::Break(());
            } else {
                error!("Failed to deserialize message from {}", client_ip);
            }
        }
        axum::extract::ws::Message::Text(t) => {
            debug!(">>> {client_ip} sent str: {t:?}");
        }
        axum::extract::ws::Message::Close(c) => {
            if let Some(cf) = c {
                debug!(">>> {} sent close with code {} and reason `{}`", client_ip, cf.code, cf.reason);
            } else {
                debug!(">>> {client_ip} somehow sent close message without CloseFrame");
            }
            return ControlFlow::Break(());
        }
        axum::extract::ws::Message::Pong(v) => {
            debug!(">>> {client_ip} sent pong with {v:?}");
        }
        axum::extract::ws::Message::Ping(v) => {
            debug!(">>> {client_ip} sent ping with {v:?}");
        }
    }
    ControlFlow::Continue(())
}
