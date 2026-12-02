mod error;
mod local;
pub(crate) mod remote;

pub use error::TransactionError;
#[cfg(feature = "uniffi")]
pub use local::PeerSyncListener;
pub use local::{PeerSyncStatus, Transaction};

use crate::entity::TrxEntity;
use crate::internal::prelude::*;
use crate::policy::ContextPolicy;
use crate::retrieval::GetEvents;
use ankurah_proto::{Attested, EntityId, EntityState};
use ankurah_signals::{Peek, Signal};
use futures::future::{join_all, try_join_all};
use std::collections::BTreeMap;

/// Ready a refused write to try again: each upstream behind storage takes in what storage holds, then each transaction
/// entity rebases onto its upstream.
pub(crate) async fn update_resident_and_rebase<'a, SE, PA, C, G>(
    observed: &BTreeMap<EntityId, Option<Attested<EntityState>>>,
    find: impl Fn(&EntityId) -> Option<&'a TrxEntity>,
    node: &Node<SE, PA>,
    policy: &ContextPolicy<'_, PA, C>,
    getter: &G,
) -> Result<(), MutationError>
where
    SE: StorageEngine + 'static,
    PA: PolicyAgent,
    C: Signal + Peek<Vec<PA::ContextData>>,
    G: GetEvents + Send + Sync,
{
    // Every upstream behind storage takes in what storage holds, all at once. Each finishes, and the reactor hears of
    // every change together, before a failure or a rebase can end the commit.
    let caught_up = join_all(observed.iter().filter_map(|(id, stored)| {
        let entity = find(id)?;
        let stored_head = stored.as_ref().map(|stored| stored.payload.state.head.clone()).unwrap_or_default();
        if stored_head == entity.base_head() {
            return None;
        }
        Some(async move {
            // Storage holds nothing for an entity we forked: another Node removed it, and this write can never land.
            let stored = stored.as_ref().ok_or(RetrievalError::EntityNotFound(*id))?;
            let getter = entity.event_getter(getter);
            let resident = node.entities.update_resident(&getter, &stored.payload).await?;
            // Another delivery may have stored this creation since the transaction began.
            let upstream = entity.attach_upstream(resident).clone();
            Ok::<_, MutationError>((entity, upstream))
        })
    }))
    .await;
    // The transaction's base fell behind even if a silent read already loaded the stored state into its resident.
    let updated = caught_up.iter().flatten().map(|(_, upstream)| upstream.clone());
    node.reactor.notify_change(updated.map(|upstream| EntityChange::new(Entity::from_resident(upstream), Vec::new())).collect()).await;

    // Then every entity rebases onto its upstream, all at once.
    let behind = caught_up.into_iter().collect::<Result<Vec<_>, _>>()?;
    try_join_all(behind.iter().map(|(entity, _)| entity.rebase(node, policy, getter))).await?;
    Ok(())
}
