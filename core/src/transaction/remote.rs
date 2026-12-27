use crate::entity::RemoteTrxEntity;
use crate::internal::prelude::*;
use crate::node::event_admissibility::check_genesis_membership;
use crate::policy::ContextPolicy;
use crate::reactor::{ChangeNotification, ReactorTransaction};
use crate::retrieval::{LocalEventGetter, LocalStateGetter};
use crate::storage::StorageTransaction;
use ankurah_proto::{Attested, EntityId, EntityState, Event};
use ankurah_signals::{Peek, Signal};
use indexmap::{map::Entry, IndexMap};

/// Apply received events through transaction-local forks and one atomic storage transaction.
pub(crate) struct RemoteTransaction<'a, SE: StorageEngine + 'static, PA: PolicyAgent, C: Signal> {
    node: &'a Node<SE, PA>,
    policy: &'a ContextPolicy<'a, PA, C>,
    storage: SE::Transaction<'a>,
    history: crate::node::HistoryWrites,
    reactor_trx: ReactorTransaction<'a>,
    entities: TransactionEntities,
    state_getter: LocalStateGetter<SE>,
    event_getter: LocalEventGetter<SE>,
    failed: bool,
}

/// Keep each entity's original state and working fork alive until the transaction finishes or is dropped.
struct TransactionEntities {
    entries: IndexMap<EntityId, TransactionEntity>,
}

struct TransactionEntity {
    before: Entity,
    fork: RemoteTrxEntity,
}

impl<'a, SE: StorageEngine + 'static, PA: PolicyAgent, C: Signal + Peek<Vec<PA::ContextData>>> RemoteTransaction<'a, SE, PA, C> {
    pub(crate) fn new(node: &'a Node<SE, PA>, policy: &'a ContextPolicy<'a, PA, C>) -> Self {
        Self {
            node,
            policy,
            storage: node.storage.transaction(),
            history: node.history_writes(),
            reactor_trx: node.reactor.transaction(),
            entities: TransactionEntities { entries: IndexMap::new() },
            state_getter: LocalStateGetter::new(node.storage.clone()),
            // Received events must resolve their lineage from local storage only.
            event_getter: LocalEventGetter::new(node.storage.clone(), node.durable),
            failed: false,
        }
    }

    /// Reuse the working fork, capturing its original state on first access.
    async fn get_entity(&mut self, event: &Event) -> Result<RemoteTrxEntity, MutationError> {
        let entity = match self.entities.entries.entry(event.entity_id) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let fork = RemoteTrxEntity::for_event(&self.node.entities, &self.state_getter, &self.event_getter, event).await?;
                let before = fork.snapshot();
                self.reactor_trx.before_change(&before);
                entry.insert(TransactionEntity { before, fork })
            }
        };
        Ok(entity.fork.clone())
    }

    /// Apply and authorize one borrowed event and its resulting state, writing both through storage.
    /// Failure or cancellation poisons the transaction, preventing further additions or commit.
    pub(crate) async fn add_event(&mut self, event: &Attested<Event>) -> Result<(), MutationError> {
        if self.failed {
            return Err(MutationError::TransactionFailed);
        }
        // Clear only on success, so errors and dropped futures leave the transaction poisoned.
        self.failed = true;
        event.payload.validate_structure()?;
        check_genesis_membership(&event.payload)?;
        let entity = self.get_entity(&event.payload).await?;
        let expected_head = entity.head();

        let mut event = event.clone();
        let before = &self.entities.entries[&entity.id()].before;
        let after = entity.read();
        entity
            .apply_events(&self.event_getter, std::slice::from_mut(&mut event), |event| {
                self.policy.check_write_event(self.node, before, &after, event)
            })
            .await?;
        self.storage.add_events(std::slice::from_ref(&event)).await?;
        let state = EntityState { entity_id: entity.id(), state: entity.to_state()? };
        let attestation = self.policy.attest_state(self.node, &state);
        let state = Attested::opt(state, attestation);
        self.storage.set_state(&expected_head, &state).await?;
        self.history.record(&expected_head, state.payload, std::slice::from_ref(&event));
        self.failed = false;
        Ok(())
    }

    // TODO evaluate whether we should keep this - temporarily including this for component minting
    pub(crate) fn entity(&self, id: &EntityId) -> Option<Entity> { self.entities.entries.get(id).map(|entity| entity.fork.read()) }

    // TODO evaluate whether we should keep this - temporarily including this for component minting
    pub(crate) fn created_entities(&self) -> impl Iterator<Item = Entity> + '_ {
        self.entities.entries.values().filter(|entity| entity.before.head().is_empty()).map(|entity| entity.fork.read())
    }

    /// Commit storage, then publish the events and notify the reactor.
    /// Any failure before storage commits drops the transaction without publishing its writes.
    pub(crate) async fn commit(mut self) -> Result<(), MutationError> {
        if self.failed {
            return Err(MutationError::TransactionFailed);
        }
        let publication = self.node.commit_publication_lock.lock().await;
        self.history.write(&mut self.storage).await?;
        self.storage.commit().await?.committed()?;
        // Tests widen the window between the storage commit and the publication, in which a read
        // may load what was committed (tests/tests/publication_window.rs).
        #[cfg(feature = "test-helpers")]
        if let Some(ms) = std::env::var("ANKURAH_TEST_PUBLICATION_DELAY_MS").ok().and_then(|v| v.parse::<u64>().ok()) {
            tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
        }
        for (_, entity) in self.entities.entries.drain(..) {
            // Nothing else can have published a durable node's own events: its reads publish nothing, and its
            // storage commit excluded other writers.
            let change = entity.fork.commit(&self.node.entities, &self.event_getter, self.node.durable).await?;
            if !change.events().is_empty() {
                self.reactor_trx.after_change(change);
            }
        }
        drop(publication);
        self.reactor_trx.commit().await;
        Ok(())
    }

    // TODO evaluate whether we should keep this - temporarily including this for component minting
    /// Commit a local installation on either kind of node, publishing all of its changes.
    /// Kept separate from peer commits until the multimastering changes land.
    pub(crate) async fn commit_local(mut self) -> Result<(), MutationError> {
        if self.failed {
            return Err(MutationError::TransactionFailed);
        }
        let publication = self.node.commit_publication_lock.lock().await;
        self.history.write(&mut self.storage).await?;
        self.storage.commit().await?.committed()?;
        // Tests widen the window between the storage commit and the publication, in which a read
        // may load what was committed (tests/tests/publication_window.rs).
        #[cfg(feature = "test-helpers")]
        if let Some(ms) = std::env::var("ANKURAH_TEST_PUBLICATION_DELAY_MS").ok().and_then(|v| v.parse::<u64>().ok()) {
            tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
        }
        for (_, entity) in self.entities.entries.drain(..) {
            // This installation was not relayed; a read that loaded the committed state did not notify queries.
            let change = entity.fork.commit(&self.node.entities, &self.event_getter, true).await?;
            if !change.events().is_empty() {
                self.reactor_trx.after_change(change);
            }
        }
        drop(publication);
        self.reactor_trx.commit().await;
        Ok(())
    }
}

impl Drop for TransactionEntities {
    fn drop(&mut self) {
        for entity in self.entries.values() {
            entity.fork.rollback();
        }
    }
}
