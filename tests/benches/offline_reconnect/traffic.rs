//! Untimed diagnostic transport. Count the messages the same nodes exchange
//! without serializing payloads or locking a counter in the timed benchmark.
use super::{proto, Replica};
use ankurah::core::connector::{PeerSender, SendError};
use proto::{DeltaContent, NodeMessage, NodeRequestBody, NodeResponseBody};
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
};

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

#[derive(Clone, Default)]
pub(super) struct Traffic(Arc<Mutex<Counts>>);

impl Traffic {
    pub(super) fn report(&self, name: &str) {
        let counts = self.0.lock().unwrap();
        let repeats = counts.bridge_events - counts.received.len();
        println!(
            "{name}: {} bytes, {} requests, {} responses, {} GetEvents requests, {} bridge events ({} repeated), {} states",
            counts.bytes, counts.requests, counts.responses, counts.missing_event_requests, counts.bridge_events, repeats, counts.states
        );
    }

    pub(super) async fn connect(&self, a: &Replica, b: &Replica) -> Connection {
        let link = Connection(a.clone(), b.clone());
        for (from, to) in [(a, b), (b, a)] {
            let sender = Sender { to: to.clone(), traffic: self.clone() };
            from.register_peer(to.presence().await.unwrap(), Box::new(sender)).await.unwrap();
        }
        link
    }
}

pub(super) struct Connection(Replica, Replica);
impl Drop for Connection {
    fn drop(&mut self) {
        self.0.deregister_peer(self.1.id);
        self.1.deregister_peer(self.0.id);
    }
}

#[derive(Clone)]
struct Sender {
    to: Replica,
    traffic: Traffic,
}

impl PeerSender for Sender {
    fn send_message(&self, message: NodeMessage) -> Result<(), SendError> {
        self.traffic.0.lock().unwrap().record(&message);
        let node = self.to.clone();
        tokio::spawn(async move {
            node.handle_message(message).await.unwrap();
        });
        Ok(())
    }

    fn recipient_node_id(&self) -> proto::EntityId { self.to.id }

    fn cloned(&self) -> Box<dyn PeerSender> { Box::new(self.clone()) }
}
