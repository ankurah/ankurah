use super::*;
use std::time::Duration;
use tokio::{runtime, sync::mpsc, time::timeout};

use crate::{
    connection::sender::OutgoingFrame,
    fake_node::{presence, small_message, FakeNode, Gate},
};

const SCENARIO_TIMEOUT: Duration = Duration::from_secs(30);

/// Tests both deterministic registration ordering and concurrent access to the registry.
/// Each runtime gets thirty seconds to finish the scenario.
fn on_both_runtimes(scenario: impl AsyncFn()) {
    for mut builder in [
        runtime::Builder::new_current_thread(),
        runtime::Builder::new_multi_thread(),
    ] {
        let runtime = builder.enable_all().build().expect("the test runtime must build");
        let flavor = runtime.handle().runtime_flavor();
        runtime.block_on(async {
            timeout(SCENARIO_TIMEOUT, scenario()).await.unwrap_or_else(|_| {
                panic!("the scenario did not finish within {SCENARIO_TIMEOUT:?} on the {flavor:?} runtime")
            })
        });
    }
}

fn registry_of(node: &FakeNode) -> Arc<PeerRegistry> {
    Arc::new(PeerRegistry::new(Box::new(node.clone())))
}

struct Registered {
    registration: PeerRegistration,
    outgoing: mpsc::UnboundedReceiver<OutgoingFrame>,
    control: Arc<ConnectionControl>,
}

type Registering = tokio::task::JoinHandle<Result<Registered, PeerConnectionError>>;

fn start_registering(registry: &Arc<PeerRegistry>, node_id: proto::EntityId) -> Registering {
    let registry = registry.clone();
    tokio::spawn(async move {
        let (sender, outgoing, control) = IrohPeerSender::new(node_id);
        let registration = registry.register(presence(node_id), sender, control.clone()).await?;
        Ok(Registered {
            registration,
            outgoing,
            control,
        })
    })
}

async fn register(registry: &Arc<PeerRegistry>, node_id: proto::EntityId) -> Registered {
    start_registering(registry, node_id)
        .await
        .unwrap()
        .expect("the test node must register the peer")
}

async fn hold_registration(
    registry: &Arc<PeerRegistry>,
    node: &FakeNode,
    node_id: proto::EntityId,
) -> (Registering, Gate) {
    let mut gate = node.hold_next_registration();
    let registering = start_registering(registry, node_id);
    (&mut gate.arrived).await.expect("the registration must reach the gate");
    (registering, gate)
}

#[test]
fn replacement_survives_old_connection_cleanup() {
    on_both_runtimes(async || {
        let (node, node_id) = (FakeNode::new(), proto::EntityId::random());
        let registry = registry_of(&node);
        let older = register(&registry, node_id).await;
        let (newer, gate) = hold_registration(&registry, &node, node_id).await;
        assert_eq!(
            older.control.stop_reason(),
            None,
            "the older connection must keep serving until the new connection registers"
        );

        gate.release.send(Ok(())).unwrap();
        let mut newer = newer.await.unwrap().expect("the new connection must register");
        assert_eq!(older.control.stop_reason(), Some(StopReason::Replaced));
        drop(older);
        assert!(
            node.is_registered(node_id),
            "the older connection's cleanup deregistered the newer one"
        );

        node.send_to(node_id, small_message()).unwrap();
        assert!(newer.outgoing.try_recv().is_ok());
        drop(newer.registration);
        assert!(!node.is_registered(node_id));
    });
}

#[test]
fn replacement_completes_after_old_connection_ends() {
    on_both_runtimes(async || {
        let (node, node_id) = (FakeNode::new(), proto::EntityId::random());
        let registry = registry_of(&node);
        let older = register(&registry, node_id).await;
        let (newer, gate) = hold_registration(&registry, &node, node_id).await;

        drop(older);
        assert!(
            node.is_registered(node_id),
            "the older connection's cleanup deregistered the peer while the new connection was registering"
        );
        gate.release.send(Ok(())).unwrap();
        let mut newer = newer.await.unwrap().expect("the new connection must register");

        node.send_to(node_id, small_message()).unwrap();
        assert!(newer.outgoing.try_recv().is_ok());
        drop(newer.registration);
        assert!(!node.is_registered(node_id));
    });
}

#[test]
fn failed_replacement_cleans_up_ended_connection() {
    on_both_runtimes(async || {
        let (node, node_id) = (FakeNode::new(), proto::EntityId::random());
        let registry = registry_of(&node);
        let older = register(&registry, node_id).await;
        let (newer, gate) = hold_registration(&registry, &node, node_id).await;

        drop(older);
        gate.release
            .send(Err(PeerConnectionError::NodeHalted(
                ankurah_core::error::NodeHaltReason::Reset,
            )))
            .unwrap();
        assert!(newer.await.unwrap().is_err());
        assert!(!node.is_registered(node_id), "a registration outlived both connections");
    });
}

#[test]
fn failed_replacement_restores_live_connection() {
    on_both_runtimes(async || {
        let (node, node_id) = (FakeNode::new(), proto::EntityId::random());
        let registry = registry_of(&node);
        let mut older = register(&registry, node_id).await;
        let (newer, gate) = hold_registration(&registry, &node, node_id).await;

        gate.release
            .send(Err(PeerConnectionError::NodeHalted(
                ankurah_core::error::NodeHaltReason::Reset,
            )))
            .unwrap();
        assert!(newer.await.unwrap().is_err());
        assert_eq!(older.control.stop_reason(), None);
        node.send_to(node_id, small_message()).unwrap();
        assert!(older.outgoing.try_recv().is_ok());

        // The older connection owns the registration again, so its cleanup must deregister the peer.
        drop(older.registration);
        assert!(!node.is_registered(node_id));
    });
}

#[test]
fn canceled_replacement_restores_live_connection() {
    on_both_runtimes(async || {
        let (node, node_id) = (FakeNode::new(), proto::EntityId::random());
        let registry = registry_of(&node);
        let mut older = register(&registry, node_id).await;
        let (newer, _gate) = hold_registration(&registry, &node, node_id).await;

        newer.abort();
        assert!(newer.await.is_err_and(|error| error.is_cancelled()));
        assert_eq!(older.control.stop_reason(), None);
        node.send_to(node_id, small_message()).unwrap();
        assert!(older.outgoing.try_recv().is_ok());

        drop(older.registration);
        assert!(!node.is_registered(node_id));
    });
}

#[test]
fn different_peers_register_independently() {
    on_both_runtimes(async || {
        let node = FakeNode::new();
        let registry = registry_of(&node);
        let (held, _gate) = hold_registration(&registry, &node, proto::EntityId::random()).await;

        let other = proto::EntityId::random();
        let registered = timeout(Duration::from_secs(5), register(&registry, other))
            .await
            .expect("registering one peer must not wait for another peer");
        assert!(node.is_registered(other));

        drop(registered);
        held.abort();
    });
}

#[test]
fn ended_connections_release_peer_record() {
    on_both_runtimes(async || {
        let (node, node_id) = (FakeNode::new(), proto::EntityId::random());
        let registry = registry_of(&node);
        let older = register(&registry, node_id).await;
        let (newer, _gate) = hold_registration(&registry, &node, node_id).await;
        let waiting = start_registering(&registry, node_id);
        timeout(Duration::from_secs(5), async {
            while registry.registrations_of(node_id) != Some(2) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the third registration must wait for its turn");

        // Each connection ends a different way: one while it waits for its turn, one while the node registers it,
        // and one after its registration completed.
        waiting.abort();
        assert!(waiting.await.is_err_and(|error| error.is_cancelled()));
        newer.abort();
        assert!(newer.await.is_err_and(|error| error.is_cancelled()));
        drop(older);

        assert_eq!(registry.registrations_of(node_id), None);
        assert!(!node.is_registered(node_id));
    });
}
