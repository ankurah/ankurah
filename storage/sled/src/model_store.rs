use ankql::ast::Resolved;
use ankql::selection::map_references;
use ankurah_storage_common::{ColumnPath, EngineColumns};
#[cfg(debug_assertions)]
use std::sync::atomic::AtomicBool;

use crate::engine::Output;
use ankql::ast::Predicate;
use ankurah_core::indexing::KeySpec;
use ankurah_core::{error::RetrievalError, ComponentId};
use ankurah_proto::PropertyId;
use ankurah_storage_common::{filtering::ValueSetStream, KeyBounds, OrderByComponents, Plan, Planner, PlannerConfig, ScanDirection};
use futures::Stream;
use std::sync::Arc;

use tokio::task;

use crate::entity::{SledEntityExt, SledEntityExtFromMats, SledEntityLookup};
use crate::materialization::ProjectedEntity;
use crate::scan_index::SledIndexScanner;
use crate::scan_model::{SledMaterializationKeyScanner, SledMaterializationLookup, SledMaterializationScanner};
use crate::{database::Database, property::planner_column_for_slot};
use ankurah_storage_common::traits::EntityIdStream;

#[derive(Clone)]
/// Private handle state for one Sled model materialization.
pub struct SledModelStoreInner {
    /// Durable model represented by `tree`.
    pub model_id: ComponentId,
    /// Shared canonical stores and engine-private registries.
    pub database: Arc<Database>,
    /// Projected rows for `model_id`.
    pub tree: sled::Tree,
    #[cfg(debug_assertions)]
    /// Runtime test switch for disabling open-ended scan prefix guards.
    pub prefix_guard_disabled: Arc<AtomicBool>,
}

/// Private Sled helper for one model's projected query surface.
pub struct SledModelStore(SledModelStoreInner);

impl SledModelStore {
    /// Construct a model materialization handle from engine-owned resources.
    pub fn new(
        model_id: ComponentId,
        database: Arc<Database>,
        tree: sled::Tree,
        #[cfg(debug_assertions)] prefix_guard_disabled: Arc<AtomicBool>,
    ) -> Self {
        Self(SledModelStoreInner {
            model_id,
            database,
            tree,
            #[cfg(debug_assertions)]
            prefix_guard_disabled,
        })
    }
}

impl SledModelStore {
    /// Query this model's projection and hydrate matching canonical states.
    pub(crate) async fn fetch_states(
        &self,
        selection: ankql::ast::Selection<Resolved>,
        sort_in_rust: bool,
        reset: tokio::sync::OwnedRwLockReadGuard<()>,
        out: Output,
    ) -> Result<(), RetrievalError> {
        let inner = self.0.clone();
        Ok(task::spawn_blocking(move || {
            let _reset = reset;
            let mut scan = Scan { inner, out };
            scan.fetch_states_blocking(selection, sort_in_rust)?;
            scan.out.finish();
            Ok::<_, RetrievalError>(())
        })
        .await??)
    }
}

struct Scan {
    inner: SledModelStoreInner,
    out: Output,
}

impl std::ops::Deref for Scan {
    type Target = SledModelStoreInner;
    fn deref(&self) -> &Self::Target { &self.inner }
}

impl Scan {
    fn fetch_states_blocking(&mut self, selection: ankql::ast::Selection<Resolved>, sort_in_rust: bool) -> Result<(), RetrievalError> {
        let resolved_selection = selection.clone();
        let manager = &self.database.property_manager;

        // Pre-resolve every referenced identity to sled's numeric slot before
        // planning. The planner API carries string physical addresses, so the
        // slot is encoded losslessly at that boundary only.
        let referenced = selection.referenced_properties();
        let mut resolved_columns: std::collections::HashMap<PropertyId, String> = std::collections::HashMap::new();
        for pid in &referenced {
            if pid == &PropertyId::Id {
                resolved_columns.insert(pid.clone(), "id".to_owned());
            } else if let Some(slot) = manager.slot_of(pid)? {
                resolved_columns.insert(pid.clone(), planner_column_for_slot(slot));
            }
        }

        // Read-side absence, by durable identity: a referenced property this
        // engine never materialized (no column in the durable map) is absent,
        // with no fallback to a name. Fold those to NULL and drop any ORDER BY
        // key on one. `PropertyId::Id` is pinned to the "id"
        // column, so it is never absent.
        let absent: Vec<PropertyId> = referenced.into_iter().filter(|pid| !resolved_columns.contains_key(pid)).collect();
        if selection.predicate.referenced_properties().iter().any(|property| absent.contains(property)) {
            // Keep missing-property comparisons fail-closed, including under NOT.
            let ids = SledMaterializationKeyScanner::new(&self.tree, &KeyBounds::empty(), ScanDirection::Forward)?;
            return self.filter_candidate_states(ids, &selection, false);
        }
        let selection = if absent.is_empty() { selection } else { selection.assume_null(&absent) };

        let mut selection = map_references(
            &selection,
            &|path| ColumnPath::new(resolved_columns[&path.property_id()].clone(), path.subpath.clone()),
            &|model| *model,
        );
        // The planner assumes string keys for ORDER BY. Keep indexes for the
        // predicate, then sort reference slots numerically before applying LIMIT.
        let order = if sort_in_rust { selection.order_by.take() } else { None };
        let plans = Planner::new(PlannerConfig::full_support()).plan(&selection, "id");
        let mut plan = plans.into_iter().next().ok_or_else(|| RetrievalError::Other("No plan generated".into()))?;
        if let Some(order) = order {
            match &mut plan {
                Plan::Index { order_by_spill, .. } | Plan::TableScan { order_by_spill, .. } => order_by_spill.spill = order,
                Plan::EmptyScan => return Ok(()),
            }
        }

        // Execute the chosen plan using streaming pipeline architecture
        match plan {
            Plan::EmptyScan => Ok(()),

            Plan::Index { index_spec, bounds, scan_direction, remaining_predicate, order_by_spill } =>
            //
            {
                self.exec_index_scan_plan(index_spec, bounds, scan_direction, remaining_predicate, order_by_spill, &resolved_selection)
            }

            Plan::TableScan { bounds, scan_direction, remaining_predicate, order_by_spill } => {
                self.exec_table_scan_plan(bounds, scan_direction, remaining_predicate, order_by_spill, &resolved_selection)
            }
        }
    }
    fn exec_index_scan_plan(
        &mut self,
        mut index_spec: KeySpec<String>,
        mut bounds: KeyBounds,
        scan_direction: ScanDirection,
        remaining_predicate: Predicate<EngineColumns>,
        order_by_spill: OrderByComponents,
        selection: &ankql::ast::Selection<Resolved>,
    ) -> Result<(), RetrievalError> {
        use ankurah_core::{
            indexing::IndexKeyPart,
            value::{Value, ValueType},
        };
        use ankurah_storage_common::{Endpoint, KeyBoundComponent};
        // Sled orders entity IDs by bytes, not their base64 display strings.
        for keypart in &mut index_spec.keyparts {
            if keypart.key == "id" {
                keypart.value_type = ValueType::Ref;
            }
        }
        let column = crate::materialization::MATERIALIZATION_COLUMN.to_owned();
        let membership = Endpoint::incl(Value::String(self.model_id.to_string()));
        index_spec.keyparts.insert(0, IndexKeyPart::asc(column.clone(), ValueType::String));
        bounds.keyparts.insert(0, KeyBoundComponent { column, low: membership.clone(), high: membership });

        // Debug flag for disabling equality-prefix guard (testing only)
        let prefix_guard_disabled = {
            #[cfg(debug_assertions)]
            {
                use std::sync::atomic::Ordering;
                self.prefix_guard_disabled.load(Ordering::Relaxed)
            }
            #[cfg(not(debug_assertions))]
            false
        };

        let (index, match_type) = self.database.index_manager.assure_index_exists(&index_spec, &self.database.db)?;

        let ids = SledIndexScanner::new(&index, &bounds, scan_direction, match_type, prefix_guard_disabled)?;
        if !selection.predicate.referenced_models().is_empty() {
            return self.filter_candidate_states(ids, selection, order_by_spill.is_satisfied());
        }
        let limit = selection.limit;

        if remaining_predicate == Predicate::True && order_by_spill.is_satisfied() {
            return self.out.drain(ids.limit(limit).entities(&self.inner.database.entities_tree));
        }

        // Values path: ids → projected-value lookup → filter/sort/limit →
        // canonical entity lookup. Sled has no multi-get API, so the final
        // primary-tree point reads are the native index-to-record access path.
        let projected = SledMaterializationLookup::new(&self.tree, ids);
        self.finish_projected_scan(projected, remaining_predicate, order_by_spill, limit)
    }

    /// Reject nonmembers before loading state, preserving index order and LIMIT after filtering.
    fn filter_candidate_states(
        &mut self,
        ids: impl EntityIdStream,
        selection: &ankql::ast::Selection<Resolved>,
        ordered: bool,
    ) -> Result<(), RetrievalError> {
        use ankurah_storage_common::materialization_plan::MaterializationPlan;
        use futures::{StreamExt, TryStreamExt};

        if selection.limit == Some(0) {
            return Ok(());
        }
        futures::executor::block_on(async {
            let plan = MaterializationPlan::new(selection);
            let ids = ids.try_filter_map(|id| {
                futures::future::ready(
                    self.inner
                        .database
                        .memberships(id)
                        .map(|memberships| plan.may_match_memberships(|model| memberships.contains(model)).then_some(id)),
                )
            });
            let mut states = ids.entities(&self.database.entities_tree);
            let mut remaining = selection.clone();
            if ordered {
                remaining.order_by = None;
            }
            let mut filter = ankurah_storage_common::selection::RowFilter::new(&remaining);
            while !filter.full() && !self.out.is_closed() {
                let Some(state) = states.next().await else { break };
                if let Some(row) = filter.push(state?)? {
                    if !self.out.push(row).await {
                        return Ok(());
                    }
                }
            }
            for row in filter.finish() {
                if !self.out.push(row).await {
                    break;
                }
            }
            Ok(())
        })
    }
    fn exec_table_scan_plan(
        &mut self,
        bounds: KeyBounds,
        scan_direction: ScanDirection,
        remaining_predicate: Predicate<EngineColumns>,
        order_by_spill: OrderByComponents,
        selection: &ankql::ast::Selection<Resolved>,
    ) -> Result<(), RetrievalError> {
        if !selection.predicate.referenced_models().is_empty() {
            let ids = SledMaterializationKeyScanner::new(&self.tree, &bounds, scan_direction)?;
            return self.filter_candidate_states(ids, selection, order_by_spill.is_satisfied());
        }
        let limit = selection.limit;
        if remaining_predicate == Predicate::True && order_by_spill.is_satisfied() {
            let ids = SledMaterializationKeyScanner::new(&self.tree, &bounds, scan_direction)?;
            let states = SledEntityLookup::new(&self.database.entities_tree, ids.limit(limit));
            return self.out.drain(states);
        }

        // Values path: scan the model's projected-value tree, then share the
        // same filter/sort/limit/hydration pipeline as an index scan.
        let scanner = SledMaterializationScanner::new(&self.tree, &bounds, scan_direction)?;
        self.finish_projected_scan(scanner, remaining_predicate, order_by_spill, limit)
    }

    fn finish_projected_scan<S>(
        &mut self,
        projected: S,
        remaining_predicate: Predicate<EngineColumns>,
        order_by_spill: OrderByComponents,
        limit: Option<u64>,
    ) -> Result<(), RetrievalError>
    where
        S: Stream<Item = ProjectedEntity> + Unpin,
    {
        let entities_tree = &self.inner.database.entities_tree;
        let needs_spill = !order_by_spill.spill.is_empty();
        match remaining_predicate {
            Predicate::True => match (needs_spill, limit) {
                (true, Some(limit)) => self.out.drain(projected.top_k(order_by_spill, limit as usize).entities(entities_tree)),
                (true, None) => self.out.drain(projected.sort_by(order_by_spill).entities(entities_tree)),
                (false, limit) => self.out.drain(projected.limit(limit).entities(entities_tree)),
            },
            _ => {
                let filtered = projected.filter_predicate(&remaining_predicate);
                match (needs_spill, limit) {
                    (true, Some(limit)) => self.out.drain(filtered.top_k(order_by_spill, limit as usize).entities(entities_tree)),
                    (true, None) => self.out.drain(filtered.sort_by(order_by_spill).entities(entities_tree)),
                    (false, limit) => self.out.drain(filtered.limit(limit).entities(entities_tree)),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ankurah_core::{
        property::backend::{lww::LWWBackend, PropertyBackend},
        storage::{StorageCommitOutcome, StorageEngine, StorageTransaction},
        value::Value,
    };
    use ankurah_proto::EntityState;
    use ankurah_proto::{Attested, Clock, EntityId, EventId, PropertyId, State, StateBuffers};
    use std::collections::{BTreeMap, BTreeSet};

    fn entity_id(byte: u8) -> EntityId { EntityId::from_bytes([byte; EntityId::BYTE_LEN]) }

    fn state_with_strings(entity_id: EntityId, event_byte: u8, values: &[(PropertyId, &str)]) -> Attested<EntityState> {
        let backend = LWWBackend::new();
        for (property, value) in values {
            backend.set(*property, Some(Value::String((*value).to_owned())));
        }
        let event = ankurah_core::test_helpers::commit_backend(&backend, event_byte).unwrap();
        Attested::opt(
            EntityState {
                entity_id,
                state: State {
                    state_buffers: StateBuffers(BTreeMap::from([("lww".to_owned(), backend.to_state_buffer().unwrap())])),
                    memberships: BTreeSet::new(),
                    // A synthetic first-generation state: the engine stores what it is given, and stamping is not exercised here.
                    head: Clock::singleton(&event),
                },
            },
            None,
        )
    }

    fn state_for_model(mut state: Attested<EntityState>, model: ComponentId) -> Attested<EntityState> {
        state.payload.state.memberships = [model].into();
        state
    }

    fn state_for_models(mut state: Attested<EntityState>, models: impl IntoIterator<Item = ComponentId>) -> Attested<EntityState> {
        state.payload.state.memberships = models.into_iter().collect();
        state
    }

    async fn commit_canonical_state(engine: &crate::SledStorageEngine, expected_head: Clock, state: Attested<EntityState>) {
        let mut transaction = engine.transaction();
        transaction.set_state(&expected_head, &state).await.unwrap();
        let outcome = transaction.commit().await.unwrap();
        assert!(matches!(outcome, StorageCommitOutcome::Committed(_)));
    }

    async fn commit_state(engine: &crate::SledStorageEngine, expected_head: Clock, model: ComponentId, state: Attested<EntityState>) {
        commit_canonical_state(engine, expected_head, state_for_model(state, model)).await;
    }

    #[tokio::test]
    async fn head_projection_preserves_row_order_limits_and_read_errors() {
        use ankql::ast::{OrderByItem, OrderDirection, Selection};

        let engine = crate::SledStorageEngine::new_test().unwrap();
        let [a, b] = [1, 2].map(|n| ComponentId::EntityId(entity_id(n)));
        let property = PropertyId::EntityId(entity_id(3));
        let single = Predicate::member_of(a);
        let union = Predicate::Or(Box::new(single.clone()), Box::new(Predicate::member_of(b)));
        assert!(engine.select_heads(&Selection::from(single.clone())).await.unwrap().is_empty());
        for (n, value) in [(4, "a"), (5, "b"), (6, "b"), (7, "c")] {
            let state = state_with_strings(entity_id(n), n, &[(property, value)]);
            commit_state(&engine, Clock::default(), a, state).await;
        }
        for predicate in [single.clone(), union.clone()] {
            let selection = Selection {
                predicate,
                order_by: Some(vec![OrderByItem { path: property.into(), direction: OrderDirection::Desc }]),
                limit: Some(2),
            };
            let rows = engine.fetch_states(&selection).await.unwrap();
            let heads = engine.select_heads(&selection).await.unwrap();
            assert_eq!(rows.len(), 2);
            assert_eq!(heads.len(), rows.len());
            assert_eq!(heads[0].entity_id, entity_id(7));
            for (head, row) in heads.iter().zip(rows) {
                assert_eq!(head.entity_id, row.payload.entity_id);
                assert_eq!(head.head, row.payload.state.head);
            }
        }
        engine.database.lock().unwrap().entities_tree.insert(entity_id(7).to_bytes(), &[0xff]).unwrap();
        for predicate in [single, union] {
            assert!(engine.select_heads(&Selection::from(predicate)).await.is_err());
        }
    }

    #[tokio::test]
    async fn write_refreshes_every_canonical_membership_materialization() {
        let engine = crate::SledStorageEngine::new_test().unwrap();
        let model_a = ComponentId::EntityId(entity_id(0x11));
        let model_b = ComponentId::EntityId(entity_id(0x12));
        let property_a = PropertyId::EntityId(entity_id(0x21));
        let property_b = PropertyId::EntityId(entity_id(0x22));
        let entity = entity_id(0x31);

        let initial = state_for_models(state_with_strings(entity, 1, &[(property_a, "a1"), (property_b, "b1")]), [model_a, model_b]);
        commit_canonical_state(&engine, Clock::default(), initial.clone()).await;
        let updated = state_for_models(state_with_strings(entity, 2, &[(property_a, "a2"), (property_b, "b2")]), [model_a, model_b]);
        commit_canonical_state(&engine, initial.payload.state.head, updated).await;

        let selection = ankql::ast::Selection {
            predicate: Predicate::Comparison {
                left: Box::new(ankql::ast::Expr::Path(property_b.into())),
                operator: ankql::ast::ComparisonOperator::Equal,
                right: Box::new(ankql::ast::Expr::Literal(Value::String("b2".into()))),
            },
            order_by: None,
            limit: None,
        };
        let found = engine.fetch_states(&selection.clone().and_member_of(model_b)).await.unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].payload.entity_id, entity);
    }

    #[tokio::test]
    async fn shared_index_prefix_cannot_omit_another_models_entities() {
        use ankurah_core::{indexing::IndexKeyPart, value::ValueType};

        let engine = crate::SledStorageEngine::new_test().unwrap();
        let [a, b] = [1, 2].map(|byte| ComponentId::EntityId(entity_id(byte)));
        let [p, q] = [3, 4].map(|byte| PropertyId::EntityId(entity_id(byte)));
        commit_state(&engine, Clock::default(), a, state_with_strings(entity_id(5), 1, &[(p, "x"), (q, "y")])).await;
        commit_state(&engine, Clock::default(), b, state_with_strings(entity_id(6), 2, &[(p, "x")])).await;
        {
            let database = engine.database.lock().unwrap();
            let spec = KeySpec::new(vec![
                IndexKeyPart::asc(crate::materialization::MATERIALIZATION_COLUMN, ValueType::String),
                IndexKeyPart::asc(planner_column_for_slot(database.property_manager.slot_of(&p).unwrap().unwrap()), ValueType::String),
                IndexKeyPart::asc(planner_column_for_slot(database.property_manager.slot_of(&q).unwrap().unwrap()), ValueType::String),
            ]);
            database.index_manager.assure_index_exists(&spec, &database.db).unwrap();
        }
        let selection = ankql::ast::Selection::from(Predicate::Comparison {
            left: Box::new(ankql::ast::Expr::Path(p.into())),
            operator: ankql::ast::ComparisonOperator::Equal,
            right: Box::new(ankql::ast::Expr::Literal(Value::String("x".into()))),
        })
        .and_member_of(b);
        let found = engine.fetch_states(&selection).await.unwrap();
        assert_eq!(found.iter().map(|state| state.payload.entity_id).collect::<Vec<_>>(), vec![entity_id(6)]);
    }

    #[tokio::test]
    async fn membership_rejection_does_not_read_entity_state() {
        use ankql::ast::{ComparisonOperator, Expr, OrderByItem, OrderDirection, Selection};

        let engine = crate::SledStorageEngine::new_test().unwrap();
        let [a, b] = [1, 2].map(|byte| ComponentId::EntityId(entity_id(byte)));
        let property = PropertyId::EntityId(entity_id(3));
        commit_canonical_state(&engine, Clock::default(), state_for_models(state_with_strings(entity_id(5), 1, &[(property, "a")]), [a]))
            .await;
        commit_canonical_state(
            &engine,
            Clock::default(),
            state_for_models(state_with_strings(entity_id(6), 2, &[(property, "b")]), [a, b]),
        )
        .await;
        let comparison = Predicate::Comparison {
            left: Box::new(Expr::Path(property.into())),
            operator: ComparisonOperator::GreaterThanOrEqual,
            right: Box::new(Expr::Literal(Value::String("a".into()))),
        };
        let mut selection = Selection {
            predicate: comparison.clone(),
            order_by: Some(vec![OrderByItem { path: property.into(), direction: OrderDirection::Asc }]),
            limit: Some(1),
        }
        .and_member_of(b)
        .and_member_of(a);
        engine.fetch_states(&selection).await.unwrap();

        // Leave the index and membership records intact; reading this excluded entity must fail.
        engine.database.lock().unwrap().entities_tree.insert(entity_id(5).to_bytes(), &[0xff]).unwrap();
        for ordered in [true, false] {
            if !ordered {
                selection.order_by = None;
            }
            let states = engine.fetch_states(&selection).await.unwrap();
            assert_eq!(states.iter().map(|state| state.payload.entity_id).collect::<Vec<_>>(), vec![entity_id(6)]);
        }
        let union = Selection::from(Predicate::Or(Box::new(Predicate::member_of(b)), Box::new(comparison))).and_member_of(a);
        assert!(engine.fetch_states(&union).await.is_err(), "OR permits the unreadable entity, so it must still be read");
    }

    #[tokio::test]
    async fn stale_head_rolls_back_the_complete_batch() {
        let engine = crate::SledStorageEngine::new_test().unwrap();
        let model_a = ComponentId::EntityId(entity_id(0x41));
        let model_b = ComponentId::EntityId(entity_id(0x42));
        let property = PropertyId::EntityId(entity_id(0x43));
        let first_id = entity_id(0x44);
        let second_id = entity_id(0x45);
        let first = state_with_strings(first_id, 1, &[(property, "first-old")]);
        let second = state_with_strings(second_id, 2, &[(property, "second-old")]);
        commit_state(&engine, Clock::default(), model_a, first.clone()).await;
        commit_state(&engine, Clock::default(), model_a, second.clone()).await;

        let mut transaction = engine.transaction();
        transaction
            .set_state(&first.payload.state.head, &state_for_model(state_with_strings(first_id, 3, &[(property, "first-new")]), model_b))
            .await
            .unwrap();
        transaction
            .set_state(&Clock::default(), &state_for_model(state_with_strings(second_id, 4, &[(property, "second-new")]), model_b))
            .await
            .unwrap();
        let outcome = transaction.commit().await.unwrap();
        let StorageCommitOutcome::Conflict { observed } = outcome else {
            panic!("one stale expected head must reject the complete batch");
        };
        assert_eq!(observed[&first_id].as_ref().unwrap().payload.state.head, first.payload.state.head);
        assert_eq!(observed[&second_id].as_ref().unwrap().payload.state.head, second.payload.state.head);
        assert_eq!(engine.get_state(first_id).await.unwrap().payload.state.head, first.payload.state.head);
        assert_eq!(engine.get_state(second_id).await.unwrap().payload.state.head, second.payload.state.head);

        let all = ankql::ast::Selection::<Resolved> { predicate: ankql::ast::Predicate::True, order_by: None, limit: None };
        assert!(
            engine.fetch_states(&all.clone().and_member_of(model_b)).await.unwrap().is_empty(),
            "a rejected batch must not publish associations or projections"
        );
    }

    #[tokio::test]
    async fn distinct_tip_generations_survive_a_write_and_a_read() {
        let engine = crate::SledStorageEngine::new_test().unwrap();
        let entity = entity_id(0x51);
        let mut state = state_with_strings(entity, 1, &[(PropertyId::EntityId(entity_id(0x52)), "value")]);
        // Synthetic tips with distinct generations: the engine must retain each association.
        state.payload.state.head = Clock::new(vec![(7, EventId::from_bytes([1; 32])), (2, EventId::from_bytes([2; 32]))]).unwrap();
        commit_canonical_state(&engine, Clock::default(), state.clone()).await;
        let stored = engine.get_state(entity).await.unwrap().payload.state;
        assert_eq!(stored.head, state.payload.state.head);
    }
}
