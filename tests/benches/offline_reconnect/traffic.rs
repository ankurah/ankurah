//! Untimed diagnostic transport. Count the messages the same nodes exchange
//! without serializing payloads or locking a counter in the timed benchmark.
use super::{proto, scenario, Replica, Workload};
use ankurah::core::connector::{PeerSender, SendError};
use proto::{DeltaContent, NodeMessage, NodeRequestBody, NodeResponseBody};
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
};
use tokio::{sync::mpsc, task::JoinHandle};

#[derive(Debug, Default)]
struct Counts {
    bytes: u64,
    requests: usize,
    responses: usize,
    missing_event_requests: usize,
    bridge_events: usize,
    states: usize,
    received: BTreeSet<(proto::EntityId, proto::EventId)>,
}

impl Counts {
    fn record(&mut self, message: &NodeMessage) {
        self.bytes += bincode::serialized_size(message).unwrap();
        match message {
            NodeMessage::Request { request, .. } => {
                self.requests += 1;
                if matches!(request.body, NodeRequestBody::GetEvents { .. }) {
                    self.missing_event_requests += 1;
                }
            }
            NodeMessage::Response(response) => {
                self.responses += 1;
                if let NodeResponseBody::Fetch(deltas) = &response.body {
                    for delta in deltas {
                        match &delta.content {
                            DeltaContent::EventBridge { events } => {
                                self.bridge_events += events.len();
                                for fragment in events {
                                    let event: proto::Attested<proto::Event> = (delta.entity_id, fragment.clone()).into();
                                    self.received.insert((response.to, event.payload.id()));
                                }
                            }
                            DeltaContent::StateAndRelation { .. } | DeltaContent::StateSnapshot { .. } => self.states += 1,
                        }
                    }
                }
            }
            _ => {}
        }
    }
}

pub(super) async fn measure(name: &str, workload: Workload) {
    let (errors, mut failed) = mpsc::unbounded_channel();
    let traffic = Traffic { counts: Arc::default(), errors };
    tokio::select! {
        biased;
        Some(error) = failed.recv() => panic!("{name} message failed: {error:#}"),
        _ = scenario(workload, async |a, b| traffic.connect(a, b).await) => {}
    }
    let counts = traffic.counts.lock().unwrap();
    let repeats = counts.bridge_events - counts.received.len();
    println!(
        "{name}: {} bytes, {} requests, {} responses, {} GetEvents requests, {} bridge events ({} repeated), {} states",
        counts.bytes, counts.requests, counts.responses, counts.missing_event_requests, counts.bridge_events, repeats, counts.states
    );
}

struct Traffic {
    counts: Arc<Mutex<Counts>>,
    errors: mpsc::UnboundedSender<anyhow::Error>,
}

impl Traffic {
    // Match LocalProcessConnection. Queue during registration, then dispatch in
    // send order. Handlers may need a reply, so they must run concurrently.
    async fn connect(&self, a: &Replica, b: &Replica) -> Connection {
        let to_b = self.register(a, b).await;
        let to_a = self.register(b, a).await;
        Connection { a: a.clone(), b: b.clone(), receivers: [self.dispatch(a.clone(), to_a), self.dispatch(b.clone(), to_b)] }
    }

    async fn register(&self, from: &Replica, to: &Replica) -> mpsc::Receiver<NodeMessage> {
        let (tx, rx) = mpsc::channel(1024);
        let sender = Sender { recipient: to.id, tx, counts: self.counts.clone() };
        from.register_peer(to.presence().await.unwrap(), Box::new(sender)).await.unwrap();
        rx
    }

    fn dispatch(&self, to: Replica, mut rx: mpsc::Receiver<NodeMessage>) -> JoinHandle<()> {
        let errors = self.errors.clone();
        tokio::spawn(async move {
            while let Some(message) = rx.recv().await {
                let node = to.clone();
                let errors = errors.clone();
                tokio::spawn(async move {
                    if let Err(error) = node.handle_message(message).await {
                        let _ = errors.send(error);
                    }
                });
            }
        })
    }
}

struct Connection {
    a: Replica,
    b: Replica,
    receivers: [JoinHandle<()>; 2],
}

impl Drop for Connection {
    fn drop(&mut self) {
        for receiver in &self.receivers {
            receiver.abort();
        }
        self.a.deregister_peer(self.b.id);
        self.b.deregister_peer(self.a.id);
    }
}

#[derive(Clone)]
struct Sender {
    recipient: proto::EntityId,
    tx: mpsc::Sender<NodeMessage>,
    counts: Arc<Mutex<Counts>>,
}

impl PeerSender for Sender {
    fn send_message(&self, message: NodeMessage) -> Result<(), SendError> {
        let slot = self.tx.try_reserve().map_err(|_| SendError::ConnectionClosed)?;
        self.counts.lock().unwrap().record(&message);
        slot.send(message);
        Ok(())
    }

    fn recipient_node_id(&self) -> proto::EntityId { self.recipient }

    fn cloned(&self) -> Box<dyn PeerSender> { Box::new(self.clone()) }
}
