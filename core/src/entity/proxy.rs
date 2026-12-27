use super::{
    entity::EntityInner,
    state::EntityState,
    trx::{LocalTrxEntity, LocalTrxEntityInner, RemoteTrxEntityInner},
};
use crate::{property::PropertyAccessError, schema::NodeEpoch};
use ankurah_proto::EntityId;
use ankurah_signals::broadcast::{Broadcast, ListenerGuard};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

/// Reads a transaction entity's working state until commit or rollback redirects it:
/// to the resident entity, or to nothing for a rolled-back creation.
pub(super) struct EntityProxy {
    target: RwLock<ProxyTarget>,
    /// Notifies readers when the target changes, so they can follow its signals.
    pub(super) broadcast: Broadcast,
    // Observers deduplicate by broadcast ID. Draft reads and committed history
    // must be independently trackable, even in the same callback.
    committed: OnceLock<(Broadcast, ListenerGuard)>,
    pub(super) node_epoch: NodeEpoch,
    subscription: Mutex<Option<ListenerGuard>>,
}

#[derive(Debug, Clone)]
pub(super) enum ProxyTarget {
    Local(Arc<LocalTrxEntityInner>),
    Remote(Arc<RemoteTrxEntityInner>),
    Resident(Arc<EntityInner>),
    /// A rolled-back creation has no committed entity to read.
    RolledBack(RolledBackCreation),
}

/// Where a rolled-back creation's id comes from: a remote fork's came with its genesis event,
/// and a local draft freezes its dead genesis only when something asks.
#[derive(Debug, Clone)]
pub(super) enum RolledBackCreation {
    Remote(EntityId),
    Local(Arc<LocalTrxEntityInner>),
}

impl RolledBackCreation {
    fn id(&self) -> EntityId {
        match self {
            Self::Remote(id) => *id,
            Self::Local(entity) => entity.id(),
        }
    }

    fn assigned_id(&self) -> Option<EntityId> {
        match self {
            Self::Remote(id) => Some(*id),
            Self::Local(entity) => entity.assigned_id(),
        }
    }
}

impl EntityProxy {
    pub(super) fn new(target: ProxyTarget, node_epoch: NodeEpoch) -> Self {
        let broadcast = Broadcast::new();
        let subscription = target.listen(&broadcast);
        Self { target: RwLock::new(target), broadcast, committed: OnceLock::new(), node_epoch, subscription: Mutex::new(subscription) }
    }

    /// A creation starts reporting history when it redirects to a resident.
    pub(super) fn committed_broadcast(self: &Arc<Self>) -> &Broadcast {
        let (broadcast, _) = self.committed.get_or_init(|| {
            let committed = Broadcast::new();
            let forward = committed.clone();
            let proxy = Arc::downgrade(self);
            let guard = self.broadcast.reference().listen(move |_| {
                if proxy.upgrade().is_some_and(|proxy| proxy.resident().is_ok()) {
                    forward.send(());
                }
            });
            (committed, guard)
        });
        broadcast
    }

    pub(super) fn id(&self) -> EntityId {
        let target = self.target.read().unwrap().clone();
        match target {
            ProxyTarget::Local(entity) => entity.id(),
            ProxyTarget::Remote(entity) => entity.id(),
            ProxyTarget::Resident(entity) => entity.id,
            ProxyTarget::RolledBack(creation) => creation.id(),
        }
    }

    /// The identity, if already assigned; unlike `id`, this never freezes a pending genesis.
    pub(super) fn assigned_id(&self) -> Option<EntityId> {
        match &*self.target.read().unwrap() {
            ProxyTarget::Local(entity) => entity.assigned_id(),
            ProxyTarget::Remote(entity) => Some(entity.id()),
            ProxyTarget::Resident(entity) => Some(entity.id),
            ProxyTarget::RolledBack(creation) => creation.assigned_id(),
        }
    }

    pub(super) fn with_state<T>(&self, read: impl FnOnce(&EntityState) -> T) -> Result<T, PropertyAccessError> {
        // Do not hold the target lock across callbacks or lazy genesis generation.
        let target = self.target.read().unwrap().clone();
        match target {
            ProxyTarget::Local(entity) => Ok(read(&entity.data().state)),
            ProxyTarget::Remote(entity) => Ok(read(&entity.data().state)),
            ProxyTarget::Resident(entity) => Ok(read(&entity.state)),
            ProxyTarget::RolledBack(_) => Err(PropertyAccessError::TransactionClosed),
        }
    }

    pub(super) fn local_trx_entity(&self) -> Option<LocalTrxEntity> {
        match &*self.target.read().unwrap() {
            ProxyTarget::Local(entity) => Some(LocalTrxEntity(entity.clone())),
            _ => None,
        }
    }

    /// A pending edit has a committed upstream. A creation acquires one only on commit.
    pub(super) fn upstream(&self) -> Option<Arc<EntityInner>> {
        match &*self.target.read().unwrap() {
            ProxyTarget::Local(entity) => entity.upstream().cloned(),
            ProxyTarget::Remote(entity) => match &**entity {
                RemoteTrxEntityInner::Mut { upstream, .. } => Some(upstream.clone()),
                RemoteTrxEntityInner::New { .. } => None,
            },
            ProxyTarget::Resident(entity) => Some(entity.clone()),
            ProxyTarget::RolledBack(_) => None,
        }
    }

    pub(super) fn resident(&self) -> Result<Arc<EntityInner>, PropertyAccessError> {
        match &*self.target.read().unwrap() {
            ProxyTarget::Resident(entity) => Ok(entity.clone()),
            ProxyTarget::RolledBack(_) => Err(PropertyAccessError::TransactionClosed),
            ProxyTarget::Local(_) | ProxyTarget::Remote(_) => Err(PropertyAccessError::Uncommitted),
        }
    }

    /// Commit or rollback redirects a proxy once; transaction drop cannot undo publication.
    pub(super) fn finish(&self, target: ProxyTarget) {
        let mut current = self.target.write().unwrap();
        if matches!(*current, ProxyTarget::Resident(_) | ProxyTarget::RolledBack(_)) {
            return;
        }
        let subscription = target.listen(&self.broadcast);
        *current = target;
        *self.subscription.lock().unwrap() = subscription;
        drop(current);
        self.broadcast.send(());
    }
}

impl ProxyTarget {
    fn listen(&self, broadcast: &Broadcast) -> Option<ListenerGuard> {
        let source = match self {
            Self::Local(entity) => &entity.data().state.broadcast,
            Self::Remote(entity) => &entity.data().state.broadcast,
            Self::Resident(entity) => &entity.state.broadcast,
            Self::RolledBack(_) => return None,
        };
        let broadcast = broadcast.clone();
        Some(source.reference().listen(move |_| broadcast.send(())))
    }
}

impl std::fmt::Debug for EntityProxy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EntityProxy").field("target", &*self.target.read().unwrap()).finish()
    }
}
