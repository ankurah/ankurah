use super::{update_resident_and_rebase, TransactionError};
use crate::entity::RemoteTrxEntity;
use crate::internal::prelude::*;
use crate::node::event_admissibility::check_genesis_membership;
use crate::policy::ContextPolicy;
use crate::retrieval::{LocalEventGetter, LocalStateGetter};
use crate::storage::{self, StorageTransaction};
use crate::util::retry::retry_on;
use ankurah_proto::{Attested, EntityId, EntityState, Event};
use ankurah_signals::{Peek, Signal};
use indexmap::{map::Entry, IndexMap};

/// Apply received events through transaction-local forks and one atomic storage transaction.
pub(crate) struct RemoteTransaction<'a, SE: StorageEngine + 'static, PA: PolicyAgent, C: Signal> {
    node: &'a Node<SE, PA>,
    policy: &'a ContextPolicy<'a, PA, C>,
    entities: TransactionEntities,
    state_getter: LocalStateGetter<SE>,
    event_getter: LocalEventGetter<SE>,
    failed: bool,
}

/// Keep each entity's working fork alive until the transaction finishes or is dropped.
struct TransactionEntities {
    entries: IndexMap<EntityId, RemoteTrxEntity>,
}

impl<'a, SE: StorageEngine + 'static, PA: PolicyAgent, C: Signal + Peek<Vec<PA::ContextData>>> RemoteTransaction<'a, SE, PA, C> {
    pub(crate) fn new(node: &'a Node<SE, PA>, policy: &'a ContextPolicy<'a, PA, C>) -> Self {
        Self {
            node,
            policy,
            entities: TransactionEntities { entries: IndexMap::new() },
            state_getter: LocalStateGetter::new(node.storage.clone()),
            // Received events must resolve their lineage from local storage only.
            event_getter: LocalEventGetter::new(node.storage.clone(), node.durable),
            failed: false,
        }
    }

    /// Reuse the working fork, making it on first access.
    async fn get_entity(&mut self, event: &Event) -> Result<RemoteTrxEntity, MutationError> {
        let entity = match self.entities.entries.entry(event.entity_id) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let entity = RemoteTrxEntity::for_event(&self.node.entities, &self.state_getter, &self.event_getter, event).await?;
                entry.insert(entity)
            }
        };
        Ok(entity.clone())
    }

    /// Validate, apply, and retain one borrowed event. Commit checks the complete write against this node's policy.
    /// Failure or cancellation poisons the transaction, preventing further additions or commit.
    pub(crate) async fn add_event(&mut self, event: &Attested<Event>) -> Result<(), TransactionError> {
        if self.failed {
            return Err(MutationError::TransactionFailed.into());
        }
        // Clear only on success, so errors and dropped futures leave the transaction poisoned.
        self.failed = true;
        event.payload.validate_structure()?;
        check_genesis_membership(&event.payload)?;
        let entity = self.get_entity(&event.payload).await?;

        entity.apply_events(&self.event_getter, std::slice::from_ref(event)).await?;
        self.failed = false;
        Ok(())
    }

    /// Commit storage, then publish the events and notify the reactor.
    /// Any failure before storage commits drops the transaction without publishing its writes.
    pub(crate) async fn commit(self) -> Result<(), TransactionError> {
        if self.failed {
            return Err(MutationError::TransactionFailed.into());
        }
        let (node, policy) = (self.node, self.policy);
        for entity in self.entities.entries.values() {
            entity.data().rebase(node, policy, &self.event_getter).await?;
        }

        retry_on!(TransactionError::Storage(storage::TransactionError::Conflict { observed }), {
            let mut announcements = Vec::new();
            for entity in self.entities.entries.values() {
                announcements.push(entity.data().events_since_base(&self.event_getter).await?);
            }
            let mut storage = node.storage.transaction();
            for entity in self.entities.entries.values() {
                storage.add_events(&entity.data().events()).await?;
                let state = EntityState { entity_id: entity.id(), state: entity.to_state()? };
                let attestation = policy.attest_state(node, &state);
                storage.set_state(&entity.data().base_head(), &Attested::opt(state, attestation)).await?;
            }

            let publication = node.commit_publication_lock.lock().await;
            storage.commit().await?;
            // Tests widen the window between the storage commit and the publication, in which a read
            // may load what was committed (tests/tests/publication_window.rs).
            #[cfg(feature = "test-helpers")]
            if let Some(ms) = std::env::var("ANKURAH_TEST_PUBLICATION_DELAY_MS").ok().and_then(|v| v.parse::<u64>().ok()) {
                tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
            }
            let mut changes = Vec::new();
            for (entity, events) in self.entities.entries.values().zip(announcements) {
                if let Some(change) = entity.commit(&node.entities, events)? {
                    changes.push(change);
                }
            }
            drop(publication);
            node.reactor.notify_change(changes).await;
            Ok(())
        }, recover {
            update_resident_and_rebase(
                &observed,
                |id| self.entities.entries.get(id).map(RemoteTrxEntity::data),
                node,
                policy,
                &self.event_getter,
            )
            .await?;
        })
    }
}

impl Drop for TransactionEntities {
    fn drop(&mut self) {
        for entity in self.entries.values() {
            entity.rollback();
        }
    }
}
