//! A test double for node registration and message delivery.

use ankurah_core::{
    connector::{NodeComms, PeerConnectionError, PeerSender, SendError},
    error::NodeHaltReason,
    NodeState,
};
use ankurah_proto as proto;
use ankurah_signals::Read;
use async_trait::async_trait;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use tokio::sync::{mpsc, oneshot};

/// A fake node with controllable registration and a message inbox.
#[derive(Clone)]
pub(crate) struct FakeNode(Arc<FakeNodeState>);

struct FakeNodeState {
    id: proto::EntityId,
    registered: Mutex<HashMap<proto::EntityId, Box<dyn PeerSender>>>,
    held: Mutex<Option<HeldRegistration>>,
    inbox: mpsc::UnboundedSender<proto::NodeMessage>,
    received: tokio::sync::Mutex<mpsc::UnboundedReceiver<proto::NodeMessage>>,
}

/// Pauses registration until the test supplies an outcome.
struct HeldRegistration {
    arrived: oneshot::Sender<()>,
    outcome: oneshot::Receiver<Result<(), PeerConnectionError>>,
}

/// Lets a test wait for registration to begin, then release it with a chosen outcome.
pub(crate) struct Gate {
    pub(crate) arrived: oneshot::Receiver<()>,
    pub(crate) release: oneshot::Sender<Result<(), PeerConnectionError>>,
}

impl FakeNode {
    pub(crate) fn new() -> Self {
        let (inbox, received) = mpsc::unbounded_channel();
        Self(Arc::new(FakeNodeState {
            id: proto::EntityId::random(),
            registered: Mutex::default(),
            held: Mutex::default(),
            inbox,
            received: tokio::sync::Mutex::new(received),
        }))
    }

    pub(crate) fn hold_next_registration(&self) -> Gate {
        let (arrived_tx, arrived) = oneshot::channel();
        let (release, outcome) = oneshot::channel();
        *self.0.held.lock().unwrap() = Some(HeldRegistration {
            arrived: arrived_tx,
            outcome,
        });
        Gate { arrived, release }
    }

    pub(crate) fn is_registered(&self, node_id: proto::EntityId) -> bool {
        self.0.registered.lock().unwrap().contains_key(&node_id)
    }

    pub(crate) fn send_to(&self, node_id: proto::EntityId, message: proto::NodeMessage) -> Result<(), SendError> {
        let registered = self.0.registered.lock().unwrap();
        registered
            .get(&node_id)
            .expect("the node id must be registered")
            .send_message(message)
    }

    pub(crate) async fn received(&self) -> proto::NodeMessage {
        self.0
            .received
            .lock()
            .await
            .recv()
            .await
            .expect("the test node holds its own inbox")
    }
}

#[async_trait]
impl NodeComms for FakeNode {
    fn id(&self) -> proto::EntityId {
        self.0.id
    }

    async fn presence(&self) -> Result<proto::Presence, NodeHaltReason> {
        Ok(presence(self.0.id))
    }

    async fn register_peer(
        &self,
        presence: proto::Presence,
        sender: Box<dyn PeerSender>,
    ) -> Result<(), PeerConnectionError> {
        let held = self.0.held.lock().unwrap().take();
        if let Some(HeldRegistration { arrived, outcome }) = held {
            arrived.send(()).expect("the test must wait for registration to begin");
            outcome.await.expect("the test must release the registration")?;
        }
        self.0.registered.lock().unwrap().insert(presence.node_id, sender);
        Ok(())
    }

    fn state(&self) -> Read<NodeState> {
        unimplemented!("the registry and connections do not read the node's state")
    }

    fn deregister_peer(&self, node_id: proto::EntityId) {
        self.0.registered.lock().unwrap().remove(&node_id);
    }

    async fn handle_message(&self, message: proto::NodeMessage) -> anyhow::Result<()> {
        self.0.inbox.send(message).expect("the test node holds its own inbox");
        Ok(())
    }

    fn cloned(&self) -> Box<dyn NodeComms> {
        Box::new(self.clone())
    }
}

/// The Presence of a durable node that uses this protocol version.
pub(crate) fn presence(node_id: proto::EntityId) -> proto::Presence {
    proto::Presence {
        node_id,
        durable: true,
        stream_key: [0; 32],
        streaming_fetch: false,
        protocol_version: proto::PROTOCOL_VERSION,
    }
}

/// A peer message whose encoding takes a few dozen bytes.
pub(crate) fn small_message() -> proto::NodeMessage {
    proto::NodeMessage::UnsubscribeQuery {
        from: proto::EntityId::random(),
        query_id: proto::QueryId::new(),
    }
}

/// An oversized control message for queue and receive-window tests.
pub(crate) fn large_ack(from: proto::EntityId, to: proto::EntityId, length: usize) -> proto::NodeMessage {
    proto::NodeMessage::UpdateAck(proto::NodeUpdateAck {
        id: proto::UpdateId::new(),
        from,
        to,
        body: proto::NodeUpdateAckBody::Error("x".repeat(length)),
    })
}
