mod common;
use ankurah_storage_indexeddb_wasm::IndexedDBStorageEngine;
use common::*;

use wasm_bindgen_test::*;

// Note: Database connection and index creation tests moved to separate files
// Range constraint tests have been replaced by planner integration tests

#[wasm_bindgen_test]
pub async fn test_indexeddb_basic_workflow() -> Result<(), anyhow::Error> {
    let (ctx, db_name) = setup_context().await?;

    // Create a simple test - just verify IndexedDB storage works
    create_albums(&ctx, vec![("Walking on a Dream", "2008")]).await?;

    // Verify we can query the album
    assert_eq!(names(&ctx.fetch::<Album>("name = 'Walking on a Dream'").await?), vec!["Walking on a Dream"]);
    assert_eq!(years(&ctx.fetch::<Album>("name = 'Walking on a Dream'").await?), vec!["2008"]);

    // Cleanup
    IndexedDBStorageEngine::cleanup(&db_name).await?;
    Ok(())
}

#[wasm_bindgen_test]
async fn compact_selection_survives_a_yield_and_detects_changes() -> anyhow::Result<()> {
    use ankurah::{core::storage::StorageEngine, policy::DEFAULT_CONTEXT, Node, PermissiveAgent};
    use futures::TryStreamExt;
    setup();
    let db = format!("scan-{}", ulid::Ulid::new());
    {
        let storage = std::sync::Arc::new(IndexedDBStorageEngine::open(&db).await?);
        let node = Node::new_durable(storage.clone(), PermissiveAgent::new());
        let ctx = node.context_async(DEFAULT_CONTEXT).await?;
        create_albums(&ctx, vec![("A", "2025"), ("B", "2026")]).await?;
        let selection = ankql::ast::Predicate::member_of(ctx.resolve_model_id::<Album>().await?).into();
        let heads = storage.select_heads(&selection).await?;
        assert_eq!(heads.len(), 2);
        let mut scan = storage.scan_states(&selection);
        let first = scan.try_next().await?.unwrap();
        assert_eq!(first.payload.entity_id, heads[0].entity_id);
        assert_eq!(first.payload.state.head, heads[0].head);
        gloo_timers::future::TimeoutFuture::new(10).await;
        let tx = ctx.begin();
        ctx.get::<Album>(heads[1].entity_id).await?.edit(&tx)?.year()?.replace("2027")?;
        tx.commit().await?;
        assert!(matches!(scan.try_next().await, Err(ankurah::error::RetrievalError::SelectionChanged)));
        let mut fresh = storage.scan_states(&selection);
        assert!(fresh.try_next().await?.is_some());
        gloo_timers::future::TimeoutFuture::new(10).await;
        assert!(fresh.try_next().await?.is_some());
        assert!(fresh.try_next().await?.is_none());
    }
    IndexedDBStorageEngine::cleanup(&db).await?;
    Ok(())
}
