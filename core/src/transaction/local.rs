use super::{update_resident_and_rebase, TransactionError};
use crate::internal::prelude::*;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use ankurah_proto::{Attested, EntityId, EntityState, Event};

use crate::context::{ContextAuth, DynContextInner};
use crate::entity::LocalTrxEntity;
use crate::model::{Model, MutableBorrow};
use crate::node::event_admissibility::check_genesis_membership;
use crate::policy::ContextPolicy;
use crate::retrieval::CachedEventGetter;
use crate::storage::{self, StorageTransaction};
use crate::util::retry::retry_on;

use ankurah_signals::{Mut, Peek, Read};
use append_only_vec::AppendOnlyVec;

#[cfg(feature = "wasm")]
use wasm_bindgen::prelude::*;

// Q. When do we want unified vs individual property storage for TypeEngine operations?
// A. When we start to care about differentiating possible recipients for different properties.

/// Peer delivery is separate from local commit success. Retain the signal returned by `Transaction::peer_sync`
/// before consuming the transaction to observe the first delivery attempt; failed delivery is not retried here.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(tag = "status", content = "error", rename_all = "snake_case")]
#[cfg_attr(feature = "uniffi", derive(uniffi::Enum))]
pub enum PeerSyncStatus {
    /// No local storage commit has been confirmed, so peer delivery has not started.
    NotStarted,
    /// Storage accepted the write; local notification or peer delivery is still in progress.
    Pending,
    /// All peers selected for this attempt acknowledged it, or no peers required a send.
    Complete,
    Failed(String),
    /// Storage accepted the write, but its commit future was dropped before peer delivery finished.
    Interrupted,
}

#[cfg(feature = "wasm")]
impl From<PeerSyncStatus> for JsValue {
    fn from(status: PeerSyncStatus) -> Self {
        serde_wasm_bindgen::to_value(&status).expect("peer synchronization status contains only strings and enum tags")
    }
}

#[cfg(feature = "uniffi")]
#[uniffi::export(callback_interface)]
pub trait PeerSyncListener: Send + Sync {
    fn changed(&self, status: PeerSyncStatus);
}

/// A canceled commit future cannot leave its retained delivery signal permanently pending.
struct PeerSyncAttempt<'a>(&'a Mut<PeerSyncStatus>);

impl Drop for PeerSyncAttempt<'_> {
    fn drop(&mut self) {
        if matches!(self.0.peek(), PeerSyncStatus::Pending) {
            self.0.set(PeerSyncStatus::Interrupted);
        }
    }
}

#[cfg_attr(feature = "wasm", wasm_bindgen)]
#[cfg_attr(feature = "uniffi", derive(uniffi::Object))]
pub struct Transaction {
    pub(crate) dyncontext: Arc<dyn DynContextInner + Send + Sync + 'static>,
    pub(crate) id: proto::TransactionId,
    pub(crate) entities: AppendOnlyVec<LocalTrxEntity>,
    /// Prevents concurrent get/edit calls from appending separate snapshots of the same EntityId
    /// to `entities`; AppendOnlyVec makes appends thread-safe, but does not enforce uniqueness.
    snapshot_creation_lock: Mutex<()>,
    pub(crate) alive: Arc<AtomicBool>,
    peer_sync: Mut<PeerSyncStatus>,
}

#[cfg(feature = "wasm")]
#[wasm_bindgen]
impl Transaction {
    #[wasm_bindgen(js_name = "peerSync")]
    pub fn js_peer_sync(&self) -> ankurah_signals::jsvalue::JsValueRead { self.peer_sync().into() }

    #[wasm_bindgen(js_name = "commit")]
    pub async fn js_commit(self) -> Result<(), JsValue> {
        let _ = self.dyncontext.commit_local_trx(&self).await?;
        Ok(())
    }
}

impl Transaction {
    pub(crate) fn new(dyncontext: Arc<dyn DynContextInner + Send + Sync + 'static>) -> Self {
        Self {
            dyncontext,
            id: proto::TransactionId::new(),
            entities: AppendOnlyVec::new(),
            snapshot_creation_lock: Mutex::new(()),
            alive: Arc::new(AtomicBool::new(true)),
            peer_sync: Mut::new(PeerSyncStatus::NotStarted),
        }
    }

    /// Observe peer delivery independently of the local commit result. Keep this handle before calling `commit`.
    pub fn peer_sync(&self) -> Read<PeerSyncStatus> { self.peer_sync.read() }

    pub(crate) fn add_entity(&self, entity: LocalTrxEntity) -> &LocalTrxEntity {
        let index = self.entities.push(entity);
        &self.entities[index]
    }

    /// Mint an entity after registering its model in the current system epoch.
    pub async fn create<'rec, 'trx: 'rec, M: Model>(&'trx self, model: &M) -> Result<MutableBorrow<'rec, M::Mutable>, MutationError> {
        let (model_id, epoch) = self.dyncontext.schema_resolver().ensure_registered(M::descriptor()).await?;

        let system = self.dyncontext.system_id().ok_or(MutationError::SystemNotReady)?;
        let entity = LocalTrxEntity::new(Some(system), proto::AuthorId::Unknown, epoch, self.alive.clone());
        model.initialize_new_entity(&entity, model_id, epoch)?;
        self.dyncontext.check_write(&entity.read())?;

        let entity_ref = self.add_entity(entity);
        Ok(MutableBorrow::new(entity_ref)?)
    }
    fn get_trx_entity(&self, id: &EntityId) -> Option<&LocalTrxEntity> { self.entities.iter().find(|e| e.assigned_id() == Some(*id)) }

    /// Retrieve an entity for editing, registering the model locally or remotely if needed.
    /// Reuses this transaction's existing snapshot when present.
    pub async fn get<'rec, 'trx: 'rec, M: Model>(&'trx self, id: &EntityId) -> Result<MutableBorrow<'rec, M::Mutable>, RetrievalError> {
        let (model, _) = self.dyncontext.schema_resolver().ensure_registered(M::descriptor()).await?;
        let source = match self.get_trx_entity(id) {
            Some(entity) => entity.read(),
            None => self.dyncontext.get_entity(*id, false).await?,
        };
        self.authorize_edit(&model, &source)?;
        let entity = {
            let _guard = self.snapshot_creation_lock.lock().unwrap();
            match self.get_trx_entity(id) {
                Some(entity) => entity,
                None => self.add_entity(LocalTrxEntity::edit(&source, proto::AuthorId::Unknown, self.alive.clone())?),
            }
        };
        MutableBorrow::new(entity)
    }

    /// Edit a committed entity using local model bindings; fails if registration is needed.
    /// Reuses this transaction's existing snapshot when present.
    /// Local edits may outlive node halt; committing them cannot.
    pub fn edit<'rec, 'trx: 'rec, M: Model>(&'trx self, source: &Entity) -> Result<MutableBorrow<'rec, M::Mutable>, RetrievalError> {
        let resident = Entity::from_resident(source.resident()?);
        let model = self.dyncontext.schema_resolver().bind_descriptor_local(M::descriptor(), &resident)?;
        self.authorize_edit(&model, &resident)?;
        let entity = if let Some(entity) = self.get_trx_entity(&resident.id()) {
            entity
        } else {
            let _guard = self.snapshot_creation_lock.lock().unwrap();
            match self.get_trx_entity(&resident.id()) {
                Some(entity) => entity,
                None => self.add_entity(LocalTrxEntity::edit(&resident, proto::AuthorId::Unknown, self.alive.clone())?),
            }
        };
        MutableBorrow::new(entity)
    }

    /// Check that the typed view applies and this context may edit the entity.
    fn authorize_edit(&self, model: &ModelId, entity: &Entity) -> Result<(), RetrievalError> {
        if !entity.has_membership(model) {
            return Err(RetrievalError::MissingComponent { entity_id: entity.id(), model_id: *model });
        }
        self.dyncontext.check_write(entity)?;
        Ok(())
    }

    /// Commit locally and publish to readers, then synchronize the events with peers.
    /// Observe `peer_sync` for the separate delivery result; a peer refusal does not undo the local write.
    #[must_use]
    pub async fn commit(self) -> Result<(), TransactionError> {
        let _ = self.dyncontext.commit_local_trx(&self).await?;
        Ok(())
    }

    /// Commits the transaction and returns the events that were created.
    /// This is primarily useful for testing DAG structures.
    #[cfg(feature = "test-helpers")]
    #[must_use]
    pub async fn commit_and_return_events(self) -> Result<Vec<ankurah_proto::Event>, TransactionError> {
        self.dyncontext.commit_local_trx(&self).await
    }

    pub fn rollback(self) {
        // Mark transaction as no longer alive
        self.alive.store(false, Ordering::Release);
        // The transaction will be dropped without committing
    }

    // TODO: Implement delete functionality after core query/edit operations are stable
    // For now, "removal" from result sets is handled by edits that cause entities to no longer match queries
    /*
    pub async fn delete<'rec, 'trx: 'rec, M: Model>(
        &'trx self,
        id: impl Into<ID>,
    ) -> Result<(), crate::error::RetrievalError> {
        let id = id.into();
        let entity = self.fetch_entity(id, M::collection()).await?;
        let entity = Arc::new(entity.clone());
        self.node.delete_entity(entity).await?;
        Ok(())
    }
    */
}

impl Transaction {
    /// Validate and commit locally, publish entity changes, then synchronize the events with peers.
    /// Privileged contexts bypass policy, not epoch or event-validity checks.
    /// The public `commit` reaches this through the context, which supplies the typed node and its auth.
    pub(crate) async fn commit_with<SE, PA>(
        &self,
        node: &Node<SE, PA>,
        auth: &ContextAuth<SessionSet<PA::ContextData>>,
    ) -> Result<Vec<Event>, TransactionError>
    where
        SE: StorageEngine + Send + Sync + 'static,
        PA: PolicyAgent + Send + Sync + 'static,
    {
        let epoch = node.system.require_system_ready().map_err(MutationError::from)?;

        if self.alive.compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire).is_err() {
            return Err(MutationError::General("Transaction already committed or rolled back".into()).into());
        }

        let policy = ContextPolicy::new(&node.policy_agent, auth.clone());
        let relay_credential = match auth {
            ContextAuth::Sessions(sessions) => Some(sessions.write_credential()?),
            ContextAuth::Privileged => None,
        };

        let mut entity_events = Vec::new();
        // Mint once: every storage attempt writes these exact events; peers receive them only after local success.
        for entity in self.entities.iter() {
            if entity.system_epoch() != epoch {
                return Err(MutationError::ForeignEntity.into());
            }
            entity.mint_event()?;
            let events = entity.data().events();
            for event in &events {
                event.payload.validate_structure()?;
                check_genesis_membership(&event.payload)?;
            }
            if !events.is_empty() {
                entity_events.push((entity, events));
            } else {
                // An unchanged edit still returns its views to the resident entity.
                entity.rollback();
            }
        }

        // A Node can hold a state without the events under it, so applying a head can read history from a durable peer.
        let credentials = policy.credentials();
        let event_getter = CachedEventGetter::new(node, &credentials);

        // Check the complete pending write after incorporating any newer upstream history.
        for (entity, _) in &entity_events {
            entity.data().rebase(node, &policy, &event_getter).await?;
        }

        let _delivery = PeerSyncAttempt(&self.peer_sync);
        let attested_events = retry_on!(TransactionError::Storage(storage::TransactionError::Conflict { observed }), {
            let mut announcements = Vec::new();
            for (entity, _) in &entity_events {
                announcements.push(entity.data().events_since_base(&event_getter).await?);
            }
            let mut storage_trx = node.storage.transaction();
            let mut attested_events = Vec::new();
            for (entity, events) in &entity_events {
                storage_trx.add_events(events).await?;
                let state = EntityState { entity_id: entity.id(), state: entity.to_state()? };
                let attestation = policy.attest_state(node, &state);
                storage_trx.set_state(&entity.data().base_head(), &Attested::opt(state, attestation)).await?;
                attested_events.extend_from_slice(events);
            }

            let publication = node.commit_publication_lock.lock().await;
            storage_trx.commit().await?;
            self.peer_sync.set(PeerSyncStatus::Pending);
            // Tests widen the window between the storage commit and the publication, in which a read
            // may load what was committed (tests/tests/publication_window.rs).
            #[cfg(feature = "test-helpers")]
            if let Some(ms) = std::env::var("ANKURAH_TEST_PUBLICATION_DELAY_MS").ok().and_then(|v| v.parse::<u64>().ok()) {
                tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
            }
            let mut changes = Vec::new();
            for ((entity, _), events) in entity_events.iter().zip(announcements) {
                if let Some(change) = entity.commit(&node.entities, events)? {
                    changes.push(change);
                }
            }
            drop(publication);
            node.reactor.notify_change(changes).await;
            Ok(attested_events)
        }, recover {
            update_resident_and_rebase(&observed, |id| self.get_trx_entity(id).map(LocalTrxEntity::data), node, &policy, &event_getter).await?;
        })?;

        let delivery = match relay_credential {
            Some(credential) => node.relay_committed_events(&credential, self.id.clone(), &attested_events).await,
            None => Ok(()),
        };
        self.peer_sync.set(match delivery {
            Ok(()) => PeerSyncStatus::Complete,
            Err(error) => PeerSyncStatus::Failed(error.to_string()),
        });
        Ok(attested_events.into_iter().map(|event| event.payload).collect())
    }
}

impl Drop for Transaction {
    fn drop(&mut self) {
        // Mark transaction as no longer alive when dropped
        self.alive.store(false, Ordering::Release);
        for entity in self.entities.iter() {
            entity.rollback();
        }
    }
}

// A foreign caller such as Swift polls `commit` from its own threads, which have
// no Tokio runtime; committing reaches storage engines that need one.
#[cfg(feature = "uniffi")]
#[uniffi::export(async_runtime = "tokio")]
impl Transaction {
    #[uniffi::method(name = "peer_sync_status")]
    pub fn uniffi_peer_sync_status(&self) -> PeerSyncStatus { self.peer_sync.peek() }

    #[uniffi::method(name = "subscribe_peer_sync")]
    pub fn uniffi_subscribe_peer_sync(&self, listener: Box<dyn PeerSyncListener>) -> Arc<ankurah_signals::SubscriptionGuard> {
        use ankurah_signals::Subscribe;
        Arc::new(self.peer_sync.subscribe(move |status| listener.changed(status)))
    }

    /// Commit the transaction (UniFFI version - uses Arc<Self>)
    /// Simply borrows self and calls commit_local_trx - the alive flag prevents double commits
    #[uniffi::method(name = "commit")]
    pub async fn uniffi_commit(self: Arc<Self>) -> Result<(), TransactionError> {
        let _ = self.dyncontext.commit_local_trx(&self).await?;
        Ok(())
    }

    /// Rollback the transaction (UniFFI version)
    #[uniffi::method(name = "rollback")]
    pub fn uniffi_rollback(&self) {
        self.alive.store(false, Ordering::Release);
        for entity in self.entities.iter() {
            entity.rollback();
        }
    }
}
