mod common;
use crate::common::*;
use anyhow::Result;
use std::sync::Arc;

#[tokio::test]
async fn test_predicate_update() -> Result<()> {
    let storage_engine = SledStorageEngine::new_test()?;
    let node = Node::new_durable(Arc::new(storage_engine), PermissiveAgent::new());

    let context = node.context_async(DEFAULT_CONTEXT).await?;

    // Create some test albums
    let trx = context.begin();
    let a_id = trx.create(&Album { name: "Alpha".to_owned(), year: "2020".to_owned() }).await?.id();
    let b_id = trx.create(&Album { name: "Bravo".to_owned(), year: "2021".to_owned() }).await?.id();
    let c_id = trx.create(&Album { name: "Charlie".to_owned(), year: "2022".to_owned() }).await?.id();
    trx.commit().await?;

    let albums = context.query_wait::<Album>("year > 2020").await?;

    let watcher = TestWatcher::changeset();
    let _guard = albums.subscribe(&watcher);

    // Should have Bravo, Charlie (sort for deterministic order - update_selection has to fetch, and entity ids do not sort by creation time)
    assert_eq!(albums.ids_sorted(), sorted![b_id, c_id]);
    assert_eq!(watcher.quiesce().await, 0); // no changes yet

    // Update the predicate to be more restrictive: year > 2021 - Should remove Bravo
    albums.update_selection_wait("year > 2021").await?;

    assert_eq!(albums.ids(), vec![c_id]); // Should now have only 1 album (Charlie)
    assert_eq!(watcher.take_one().await, vec![(b_id, ChangeKind::Remove)]);

    // Update predicate to be less restrictive: year >= "2020"
    albums.update_selection_wait("year >= 2020").await?;

    // Should now have all 3 albums
    assert_eq!(albums.ids_sorted(), sorted![a_id, b_id, c_id]);
    assert_eq!(watcher.drain_sorted(), vec![sortby_t0![(a_id, ChangeKind::Initial), (b_id, ChangeKind::Initial)]]);

    // should have no more changes
    assert_eq!(watcher.quiesce().await, 0);

    Ok(())
}

#[tokio::test]
async fn cached_selection_updates_while_disconnected() -> Result<()> {
    let server = durable_sled_setup().await?;
    let ids = create_albums(&server.context(DEFAULT_CONTEXT)?, [2020, 2021]).await?;
    let client = ephemeral_sled_setup().await?;
    let connection = LocalProcessConnection::new(&server, &client).await?;
    let ctx = client.context_async(DEFAULT_CONTEXT).await?;
    let albums = ctx.query::<Album>("true")?;
    albums.wait_durable_answered().await?;
    drop(connection);
    assert!(client.get_durable_peers().is_empty());

    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        albums.update_selection_wait("year > 2020").await?;
        assert_eq!(albums.ids(), [ids[1]]);
        albums.update_selection_wait("true").await?;
        assert_eq!(albums.ids_sorted(), sorted![ids[0], ids[1]]);

        albums.update_selection_wait("true ORDER BY year ASC LIMIT 1").await?;
        assert_eq!(albums.ids(), [ids[0]]);
        albums.update_selection_wait("year > 2020 ORDER BY year ASC LIMIT 1").await?;
        assert_eq!(albums.ids(), [ids[1]]);
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    assert!(futures_util::poll!(Box::pin(albums.wait_durable_answered())).is_pending());
    Ok(())
}

#[tokio::test]
async fn test_predicate_update_inter_node() -> Result<()> {
    // Create server (durable) and client (ephemeral) nodes
    let server = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), PermissiveAgent::new());
    server.wait_ready().await?;
    let client = Node::new(Arc::new(SledStorageEngine::new_test()?), PermissiveAgent::new());

    // Connect the nodes
    let _conn = LocalProcessConnection::new(&server, &client).await?;
    client.wait_ready().await?;

    let server_ctx = server.context(DEFAULT_CONTEXT)?;
    let client_ctx = client.context(DEFAULT_CONTEXT)?;

    // Create some test albums on the server
    let (a_id, b_id, c_id) = {
        let trx = server_ctx.begin();
        let ids = (
            trx.create(&Album { name: "Alpha".to_owned(), year: "2020".to_owned() }).await?.id(),
            trx.create(&Album { name: "Bravo".to_owned(), year: "2021".to_owned() }).await?.id(),
            trx.create(&Album { name: "Charlie".to_owned(), year: "2022".to_owned() }).await?.id(),
        );

        trx.commit().await?;
        ids
    };

    // Create LiveQuery on client with initial predicate
    let albums = client_ctx.query_wait::<Album>(nocache("year > 2020")?).await?;

    let watcher = TestWatcher::changeset();
    let _guard = albums.subscribe(&watcher);

    // Should have Bravo, Charlie (sort for deterministic order - update_selection has to fetch, and entity ids do not sort by creation time)
    assert_eq!(albums.ids_sorted(), sorted![b_id, c_id]);
    assert_eq!(watcher.quiesce().await, 0); // no changes yet

    // Update the predicate to be more restrictive: year > 2021 - Should remove Bravo
    albums.update_selection_wait("year > 2021").await?;

    assert_eq!(albums.ids(), vec![c_id]); // Should now have only 1 album (Charlie)
    assert_eq!(watcher.take_one().await, vec![(b_id, ChangeKind::Remove)]);

    // Update predicate to be less restrictive: year >= "2020"
    albums.update_selection_wait("year >= 2020").await?;

    // Should now have all 3 albums (sort for deterministic order - update_selection has to fetch, and entity ids do not sort by creation time)
    assert_eq!(albums.ids_sorted(), sorted![a_id, b_id, c_id]);
    assert_eq!(watcher.drain_sorted(), vec![sortby_t0![(a_id, ChangeKind::Initial), (b_id, ChangeKind::Initial)]]);

    // should have no more changes
    assert_eq!(watcher.quiesce().await, 0);

    Ok(())
}
