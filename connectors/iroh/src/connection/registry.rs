//! Peer registrations for one connector, protected from cleanup by an older connection.
//!
//! An Ankurah node keeps one registration per node id. Registering a peer again replaces that registration;
//! deregistering removes the current one. When a peer reconnects, its older connection can end after the new one
//! registers. The older connection's cleanup must not remove the new registration. This registry tracks which
//! connection owns each registration, so that only that connection can remove it.
//!
//! A registration ends with its connection, with one exception: when an older connection ends while a newer
//! connection registers the same peer, the older registration lasts until the newer one settles. The newer
//! registration replaces it if it completes, and the registry removes it if the newer one fails or is canceled.

use ankurah_core::connector::{NodeComms, PeerConnectionError};
use ankurah_proto as proto;
use std::{
    collections::{hash_map::Entry, HashMap},
    sync::{Arc, Mutex, MutexGuard},
};
use tokio::sync::OwnedMutexGuard;

use super::{
    control::{ConnectionControl, StopReason},
    sender::IrohPeerSender,
};

pub(crate) struct PeerRegistry {
    node: Box<dyn NodeComms>,
    /// Never locked across an await: registration guards must be able to acquire it in `Drop`.
    peers: Mutex<HashMap<proto::EntityId, PeerRecord>>,
}

/// Ownership and pending registrations for one peer.
#[derive(Default)]
struct PeerRecord {
    /// The current owner, including a connection still registering.
    owner: Option<Arc<ConnectionControl>>,
    /// The previous owner, retained until the new registration succeeds.
    displaced: Option<Displaced>,
    /// Active and waiting registration attempts.
    registrations: usize,
    /// Serializes registrations so the owner matches the last sender inserted into the node.
    registering: Arc<tokio::sync::Mutex<()>>,
}

impl PeerRecord {
    /// Whether the record can be removed.
    fn is_unused(&self) -> bool {
        self.owner.is_none() && self.registrations == 0
    }
}

struct Displaced {
    connection: Arc<ConnectionControl>,
    /// Whether the displaced connection ended during the wait.
    /// If it did, only the waiting connection can still deregister the peer.
    ended: bool,
}

impl PeerRegistry {
    /// Creates the registry of a connector that serves `node`.
    pub(crate) fn new(node: Box<dyn NodeComms>) -> Self {
        Self {
            node,
            peers: Mutex::default(),
        }
    }

    /// Registers the peer identified by `presence` with the node on behalf of `connection`.
    ///
    /// Registrations of the same peer take turns; different peers register independently.
    /// The connection claims the registration before waiting in `register_peer`. If an older connection to that
    /// peer ends during the wait, its cleanup leaves the peer registered. A successful registration stops the
    /// older connection. If registration fails or this future is dropped, the older connection regains ownership
    /// of the registration. If that connection has ended, the registry deregisters the peer instead.
    pub(crate) async fn register(
        self: &Arc<Self>,
        presence: proto::Presence,
        sender: IrohPeerSender,
        connection: Arc<ConnectionControl>,
    ) -> Result<PeerRegistration, PeerConnectionError> {
        let turn = self.wait_turn(presence.node_id).await;
        let claim = self.claim(turn, connection);
        self.node.register_peer(presence, Box::new(sender)).await?;
        Ok(claim.complete())
    }

    /// Waits for earlier registration attempts for the peer identified by `node_id`.
    async fn wait_turn(self: &Arc<Self>, node_id: proto::EntityId) -> RegistrationTurn {
        let registering = {
            let mut peers = self.peers();
            let record = peers.entry(node_id).or_default();
            record.registrations += 1;
            record.registering.clone()
        };
        // Count waiting registrations too, so cancellation cannot leave an unused record behind.
        let mut turn = RegistrationTurn {
            registry: self.clone(),
            node_id,
            held: None,
        };
        turn.held = Some(registering.lock_owned().await);
        turn
    }

    /// Reserves the peer registration for `connection` until it succeeds or rolls back.
    fn claim(self: &Arc<Self>, turn: RegistrationTurn, connection: Arc<ConnectionControl>) -> RegistrationClaim {
        let node_id = turn.node_id;
        {
            let mut peers = self.peers();
            let record = peers.entry(node_id).or_default();
            // Registrations of the same peer take turns, so the owner has displaced no other connection.
            record.displaced = record.owner.replace(connection.clone()).map(|previous| Displaced {
                connection: previous,
                ended: false,
            });
        }
        RegistrationClaim {
            ownership: Some(Ownership {
                registry: self.clone(),
                node_id,
                connection,
            }),
            _turn: turn,
        }
    }

    /// Stops the displaced connection, if it is still running, after the new connection registers with the node.
    fn complete(&self, ownership: &Ownership) {
        let displaced = self
            .peers()
            .get_mut(&ownership.node_id)
            .and_then(|record| record.displaced.take());
        if let Some(displaced) = displaced.filter(|displaced| !displaced.ended) {
            displaced.connection.stop_connection(StopReason::Replaced);
        }
    }

    /// Restores ownership of the registration to the displaced connection if the replacement failed.
    /// If the displaced connection has ended, deregisters the peer because no other connection can do so.
    fn rollback(&self, ownership: &Ownership) {
        let mut peers = self.peers();
        let Some(record) = peers.get_mut(&ownership.node_id) else {
            return;
        };
        // The claim still holds its registration turn, so no other connection can have taken ownership.
        record.owner = None;
        if let Some(displaced) = record.displaced.take() {
            if displaced.ended {
                self.node
                    .deregister_connection(ownership.node_id, displaced.connection.id);
            } else {
                record.owner = Some(displaced.connection);
            }
        }
    }

    /// Deregisters the peer if the ended connection still owns its registration.
    fn release(&self, ownership: &Ownership) {
        let mut peers = self.peers();
        let Entry::Occupied(mut entry) = peers.entry(ownership.node_id) else {
            return;
        };
        let record = entry.get_mut();
        if record
            .owner
            .as_ref()
            .is_some_and(|owner| Arc::ptr_eq(owner, &ownership.connection))
        {
            record.owner = None;
            if record.is_unused() {
                entry.remove();
            }
            self.node
                .deregister_connection(ownership.node_id, ownership.connection.id);
        } else if let Some(displaced) = record
            .displaced
            .as_mut()
            .filter(|displaced| Arc::ptr_eq(&displaced.connection, &ownership.connection))
        {
            // The new sender may already be installed in the node. Let the pending registration complete or
            // roll back before deciding who must deregister it.
            displaced.ended = true;
        }
    }

    fn peers(&self) -> MutexGuard<'_, HashMap<proto::EntityId, PeerRecord>> {
        // Every critical section finishes changing the map before it calls into the node, the only call that can
        // panic while the lock is held, so the map stays consistent across a poisoned lock.
        self.peers.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Counts active and waiting registration attempts for the peer, or returns `None` if it has no record.
    #[cfg(test)]
    pub(crate) fn registrations_of(&self, node_id: proto::EntityId) -> Option<usize> {
        self.peers().get(&node_id).map(|record| record.registrations)
    }
}

/// Keeps the peer record alive while a registration waits or runs.
struct RegistrationTurn {
    registry: Arc<PeerRegistry>,
    node_id: proto::EntityId,
    /// Acquired when this registration reaches the front of the queue.
    held: Option<OwnedMutexGuard<()>>,
}

impl Drop for RegistrationTurn {
    fn drop(&mut self) {
        {
            let mut peers = self.registry.peers();
            if let Entry::Occupied(mut entry) = peers.entry(self.node_id) {
                entry.get_mut().registrations -= 1;
                if entry.get().is_unused() {
                    entry.remove();
                }
            }
        }
        // Release the next registration only after updating the record.
        drop(self.held.take());
    }
}

/// Identifies a connection's claim to a peer registration.
struct Ownership {
    registry: Arc<PeerRegistry>,
    node_id: proto::EntityId,
    connection: Arc<ConnectionControl>,
}

/// Deregisters the peer on drop, unless a newer connection owns the registration.
pub(crate) struct PeerRegistration(Ownership);

impl Drop for PeerRegistration {
    fn drop(&mut self) {
        self.0.registry.release(&self.0)
    }
}

/// Rolls back ownership if registration fails or is canceled.
struct RegistrationClaim {
    ownership: Option<Ownership>,
    /// Held until commit or rollback completes.
    _turn: RegistrationTurn,
}

impl RegistrationClaim {
    fn complete(mut self) -> PeerRegistration {
        // Only this method and `Drop` take the ownership. This method consumes the claim, so `Drop` has not run yet.
        let ownership = self
            .ownership
            .take()
            .expect("a claim must retain ownership until it is completed or dropped");
        ownership.registry.complete(&ownership);
        PeerRegistration(ownership)
    }
}

impl Drop for RegistrationClaim {
    fn drop(&mut self) {
        if let Some(ownership) = self.ownership.take() {
            ownership.registry.rollback(&ownership);
        }
    }
}

#[cfg(test)]
mod tests;
