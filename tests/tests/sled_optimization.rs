mod common;

use ankql::ast::{ComparisonOperator, Expr, OrderByItem, OrderDirection, Predicate, PropertyPath, Selection};
use ankurah::core::storage::StorageEngine;
use ankurah::BaseComponent;
use ankurah::{policy::DEFAULT_CONTEXT as c, proto::EntityId, Component, Node, PermissiveAgent};
use ankurah_core_types::Value;
use ankurah_storage_sled::SledStorageEngine;
use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Component, Debug, Serialize, Deserialize, Clone)]
pub struct TestEntity {
    pub name: String,
    pub value: i64,
}

#[tokio::test]
async fn test_id_range_optimization_integration() -> Result<()> {
    // Setup
    let storage_engine = SledStorageEngine::new_test()?;
    let node = Node::new_durable(Arc::new(storage_engine), PermissiveAgent::new());
    node.wait_ready().await?;
    let context = node.context_async(c).await.unwrap();

    // Create multiple entities
    let mut entity_ids = Vec::new();
    for i in 0..10 {
        let trx = context.begin();
        let entity = trx.create(&TestEntity { name: format!("Entity {}", i), value: i as i64 }).await?;
        entity_ids.push(entity.id());
        trx.commit().await?;

        // Small delay to ensure different timestamps in EntityId
        tokio::time::sleep(tokio::time::Duration::from_millis(2)).await;
    }

    // Test 1: Simple ORDER BY id ASC with LIMIT (should use optimization)
    let selection_asc = Selection {
        predicate: Predicate::True,
        order_by: Some(vec![OrderByItem { path: PropertyPath::id(), direction: OrderDirection::Asc }]),
        limit: Some(5),
    };

    // Fetch results directly from storage to test optimization
    let model_id = context.resolve_model_id::<TestEntity>().await?;
    let results_asc = node.storage.fetch_states(&selection_asc.clone().and_member_of(model_id)).await?;

    // Should get exactly 5 results
    assert_eq!(results_asc.len(), 5, "Should return exactly 5 results due to LIMIT");

    // Results should be in ascending ID order
    let result_ids_asc: Vec<EntityId> = results_asc.iter().map(|r| r.payload.entity_id).collect();
    for i in 1..result_ids_asc.len() {
        assert!(result_ids_asc[i] > result_ids_asc[i - 1], "Results should be in ascending order");
    }

    // Test 2: ORDER BY id DESC (should use FullScan reverse + skip sorting)
    let selection_desc = Selection {
        predicate: Predicate::True,
        order_by: Some(vec![OrderByItem { path: PropertyPath::id(), direction: OrderDirection::Desc }]),
        limit: Some(3),
    };

    let results_desc = node.storage.fetch_states(&selection_desc.clone().and_member_of(model_id)).await?;

    // Validate descending results
    assert_eq!(results_desc.len(), 3, "Should return exactly 3 results due to LIMIT");

    let result_ids_desc: Vec<EntityId> = results_desc.iter().map(|r| r.payload.entity_id).collect();
    for i in 1..result_ids_desc.len() {
        assert!(result_ids_desc[i] < result_ids_desc[i - 1], "Results should be in descending order");
    }

    // Test 3: ORDER BY name (should require in-memory sorting, no optimization)
    let name_path: PropertyPath = common::resolved_prop(&node, TestEntity::descriptor(), "name").into();
    let selection_name = Selection {
        predicate: Predicate::True,
        order_by: Some(vec![OrderByItem { path: name_path, direction: OrderDirection::Asc }]),
        limit: Some(5),
    };

    let results_name = node.storage.fetch_states(&selection_name.clone().and_member_of(model_id)).await?;

    // Validate name-sorted results - we just check that we get the expected count
    // The actual sorting behavior is tested in unit tests
    assert_eq!(results_name.len(), 5, "Should return exactly 5 results due to LIMIT");

    Ok(())
}

#[tokio::test]
async fn test_id_range_with_where_clause() -> Result<()> {
    // This test validates that WHERE id >= X ORDER BY id works correctly

    let storage_engine = SledStorageEngine::new_test()?;
    let node = Node::new_durable(Arc::new(storage_engine), PermissiveAgent::new());
    node.wait_ready().await?;
    let context = node.context_async(c).await.unwrap();

    // Create several entities
    let mut entity_ids = Vec::new();
    for i in 0..8 {
        let trx = context.begin();
        let entity = trx.create(&TestEntity { name: format!("Entity {}", i), value: i as i64 }).await?;
        entity_ids.push(entity.id());
        trx.commit().await?;

        // Ensure different timestamps for EntityIDs
        tokio::time::sleep(tokio::time::Duration::from_millis(3)).await;
    }

    entity_ids.sort();
    let start_id = entity_ids[2].clone(); // Start from the 3rd entity

    // Query with WHERE id >= start_id ORDER BY id. Hand-built storage-level
    // selections carry the canonical resolved literal: name resolution casts
    // an id comparison's string to Value::Ref before storage sees it.
    let selection = Selection {
        predicate: Predicate::Comparison {
            left: Box::new(Expr::Path(PropertyPath::id())),
            operator: ComparisonOperator::GreaterThanOrEqual,
            right: Box::new(Expr::Literal(Value::Ref(start_id))),
        },
        order_by: Some(vec![OrderByItem { path: PropertyPath::id(), direction: OrderDirection::Asc }]),
        limit: Some(3),
    };

    let model_id = context.resolve_model_id::<TestEntity>().await?;
    let results = node.storage.fetch_states(&selection.clone().and_member_of(model_id)).await?;

    // Should get exactly 3 results
    assert_eq!(results.len(), 3, "Should return exactly 3 results due to LIMIT");

    // Results should be in ascending order and all >= start_id
    let result_ids: Vec<EntityId> = results.iter().map(|r| r.payload.entity_id).collect();

    // Verify ordering
    for i in 1..result_ids.len() {
        assert!(result_ids[i] > result_ids[i - 1], "Results should be in strictly ascending order");
    }

    // Verify all results are >= start_id
    for id in &result_ids {
        assert!(id >= &start_id, "All results should be >= start_id");
    }

    Ok(())
}

#[tokio::test]
async fn test_negated_residual_is_filtered_before_limit() -> Result<()> {
    let storage = SledStorageEngine::new_test()?;
    let node = Node::new_durable(Arc::new(storage), PermissiveAgent::new());
    node.wait_ready().await?;
    let context = node.context_async(c).await.unwrap();

    let trx = context.begin();
    let mut ids = Vec::new();
    for (name, value) in [("0", 8), ("a", 7), ("b", 7), ("c", 7)] {
        ids.push(trx.create(&TestEntity { name: name.to_owned(), value }).await?.id());
    }
    trx.commit().await?;

    let model_id = context.resolve_model_id::<TestEntity>().await?;
    // The value index excludes "0". In name order, "a" is the first candidate;
    // rejecting it must leave room for "b" to satisfy LIMIT 1.
    for (parsed, expected) in [
        (ankurah::selection!("value = {} ORDER BY name LIMIT 1", 7i64), ids[1]),
        (ankurah::selection!("value = {} AND NOT (name = 'a' AND value = {}) ORDER BY name LIMIT 1", 7i64, 7i64), ids[2]),
    ] {
        let selection = ankql::selection::map_references(
            &parsed,
            &|path| {
                let ankql::ast::PathExpr::Named { steps, .. } = path else { unreachable!("parsed text names its properties") };
                common::resolved_prop(&node, TestEntity::descriptor(), &steps[0]).into()
            },
            &|model| *model.as_id().expect("model ID in storage fixture"),
        )
        .and_member_of(model_id);
        // Read storage directly so subsequent core filtering cannot hide an incorrect result.
        let results = node.storage.fetch_states(&selection).await?;
        assert_eq!(results.iter().map(|state| state.payload.entity_id).collect::<Vec<_>>(), vec![expected], "{parsed}");
    }

    Ok(())
}
