use std::{collections::BTreeSet, sync::Arc};

use ankql::ast::{Resolved, Selection};
use ankurah_core::error::RetrievalError;
use ankurah_proto::{Attested, EntityId, EntityState, KnownEntity, StateFragment};
use ankurah_storage_common::{materialization_plan::MaterializationPlan, selection::RowFilter, traits::EntityStateStream};

use crate::{database::Database, error::sled_error};

/// Both projections use the same cursor, filtering, ordering and limit.
/// Head projection releases each state on the worker. Its single result
/// channel also lets the worker detect cancellation while scanning.
pub(crate) enum Output {
    States(ankurah_core::storage::SelectionSender),
    Heads { list: Vec<KnownEntity>, result: tokio::sync::oneshot::Sender<Vec<KnownEntity>> },
}

impl Output {
    pub(crate) fn drain(&mut self, mut rows: impl EntityStateStream) -> Result<(), RetrievalError> {
        use futures::TryStreamExt;
        futures::executor::block_on(async {
            while let Some(row) = rows.try_next().await? {
                if !self.push(row).await {
                    break;
                }
            }
            Ok(())
        })
    }

    pub(crate) fn is_closed(&self) -> bool {
        match self {
            Self::States(out) => out.is_closed(),
            Self::Heads { result, .. } => result.is_closed(),
        }
    }

    pub(crate) async fn push(&mut self, row: Attested<EntityState>) -> bool {
        match self {
            Self::States(out) => out.send(row).await.is_ok(),
            Self::Heads { list, result } => {
                if result.is_closed() {
                    return false;
                }
                list.push(KnownEntity { entity_id: row.payload.entity_id, head: row.payload.state.head });
                true
            }
        }
    }

    pub(crate) fn finish(self) {
        if let Self::Heads { list, result } = self {
            let _ = result.send(list);
        }
    }
}

/// Join materialization keys before loading state. The one-materialization
/// indexed path stays in SledModelStore.
pub(super) async fn fetch(
    database: Arc<Database>,
    selection: Selection<Resolved>,
    reset: tokio::sync::OwnedRwLockReadGuard<()>,
    mut out: Output,
) -> Result<(), RetrievalError> {
    tokio::task::spawn_blocking(move || {
        futures::executor::block_on(async move {
            let _reset = reset;
            let plan = MaterializationPlan::new(&selection);
            let mut materializations = std::collections::BTreeMap::new();
            for model in &plan.models {
                let ids = match database.materialization(model)? {
                    Some(tree) => entity_ids(&tree)?,
                    None => BTreeSet::new(),
                };
                materializations.insert(*model, ids);
            }
            let all = if plan.needs_all_entities() { entity_ids(&database.entities_tree)? } else { BTreeSet::new() };
            let mut filter = RowFilter::new(&selection);
            for id in plan.candidate_ids(&materializations, all) {
                if filter.full() || out.is_closed() {
                    break;
                }
                if let Some(bytes) = database.entities_tree.get(id.to_bytes()).map_err(sled_error)? {
                    let fragment: StateFragment = bincode::deserialize(bytes.as_ref())?;
                    if let Some(row) = filter.push(Attested::<EntityState>::from_parts(id, fragment))? {
                        if !out.push(row).await {
                            return Ok(());
                        }
                    }
                }
            }
            for row in filter.finish() {
                if !out.push(row).await {
                    break;
                }
            }
            out.finish();
            Ok(())
        })
    })
    .await?
}

fn entity_ids(tree: &sled::Tree) -> Result<BTreeSet<EntityId>, RetrievalError> {
    tree.iter()
        .keys()
        .map(|key| {
            let bytes = key.map_err(sled_error)?;
            let bytes = bytes.as_ref().try_into().map_err(RetrievalError::storage)?;
            Ok(EntityId::from_bytes(bytes))
        })
        .collect()
}
