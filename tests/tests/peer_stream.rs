mod common;

use common::*;
use futures_util::{stream, StreamExt};
use std::time::Duration;
use tokio::{sync::mpsc, time::timeout};

type TestNode = Node<SledStorageEngine, PermissiveAgent>;

async fn exchange(server: &TestNode, client: &TestNode) -> anyhow::Result<()> {
    client.wait_ready().await?;
    let context = server.context(DEFAULT_CONTEXT)?;
    let tx = context.begin();
    let id = tx.create(&Album { name: "A".repeat(160 * 1024), year: "2026".into() }).await?.id();
    tx.commit().await?;
    let absent = EntityId::random();
    let (send, mut receive) = mpsc::channel(1);
    let ids = stream::once(async { id }).chain(stream::once(async { receive.recv().await.unwrap() }));
    let mut count = 0;
    client
        .get_stream(server.id, &DEFAULT_CONTEXT, ids, |result| {
            count += 1;
            match result {
                proto::GetResult::Found(state) => {
                    assert_eq!(count, 1);
                    assert_eq!(state.payload.entity_id, id);
                    // The sender cannot produce its second item or EOF before this reply.
                    send.try_send(absent).unwrap();
                }
                proto::GetResult::NotFound(entity) => assert_eq!((count, entity), (2, absent)),
                _ => panic!("unexpected denial"),
            }
            std::future::ready(Ok(()))
        })
        .await?;
    assert_eq!(count, 2);
    Ok(())
}

#[tokio::test]
async fn local_reply_unblocks_the_request_producer() -> anyhow::Result<()> {
    let server = durable_sled_setup().await?;
    let client = ephemeral_sled_setup().await?;
    let _connection = LocalProcessConnection::new(&server, &client).await?;
    timeout(Duration::from_secs(20), exchange(&server, &client)).await?
}

#[tokio::test]
async fn websocket_reply_unblocks_the_request_producer() -> anyhow::Result<()> {
    let (server, url, task) = start_test_server().await?;
    let client = ephemeral_sled_setup().await?;
    let connection = ankurah_websocket_client::WebsocketClient::new(client.clone(), &url).await?;
    connection.wait_connected().await?;
    timeout(Duration::from_secs(20), exchange(&server, &client)).await??;
    task.abort();
    Ok(())
}

mod access_policy;

#[tokio::test]
async fn restricted_stream_authorizes_each_result_before_delivery() -> anyhow::Result<()> {
    use access_policy::{Access, AccessAgent};
    use std::sync::Arc;
    let policy = AccessAgent::default();
    let server = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), policy.clone());
    server.wait_ready().await?;
    let client = Node::new(Arc::new(SledStorageEngine::new_test()?), AccessAgent::default());
    let _connection = LocalProcessConnection::new(&server, &client).await?;
    client.wait_ready().await?;
    let context = server.context(Access::Full)?;
    let tx = context.begin();
    let visible = tx.create(&Album { name: "public".into(), year: "1969".into() }).await?.id();
    let hidden = tx.create(&Album { name: "private".into(), year: "1970".into() }).await?.id();
    tx.commit().await?;
    policy.hide(hidden);
    let mut count = 0;
    let (release, wait) = tokio::sync::oneshot::channel();
    let mut release = Some(release);
    let ids = stream::iter([visible, hidden]).chain(stream::once(async { wait.await.unwrap() }));
    let read = client.get_stream(server.id, &Access::Restricted, ids, |result| {
        count += 1;
        match count {
            1 | 3 => assert!(matches!(result,proto::GetResult::Found(state) if state.payload.entity_id == visible)),
            2 => {
                assert!(matches!(result,proto::GetResult::AccessDenied(entity) if entity == hidden));
                release.take().unwrap().send(visible).unwrap();
            }
            _ => panic!("extra reply"),
        }
        std::future::ready(Ok(()))
    });
    timeout(Duration::from_secs(20), read).await??;
    assert_eq!(count, 3);
    Ok(())
}

/// Run beside the ignored headless browser test in the WASM connector.
#[tokio::test]
#[ignore = "loopback fixture for wasm-bindgen-test-runner"]
async fn browser_fixture() -> anyhow::Result<()> {
    let mut server = ankurah_websocket_server::WebsocketServer::new(durable_sled_setup().await?);
    if let Ok(result) = timeout(Duration::from_secs(45), server.run("127.0.0.1:47651")).await {
        result?;
    }
    Ok(())
}

#[tokio::test]
async fn websocket_one_large_record_and_many_smaller_records() -> anyhow::Result<()> {
    let (server, url, task) = start_test_server().await?;
    let client = ephemeral_sled_setup().await?;
    let connection = ankurah_websocket_client::WebsocketClient::new(client.clone(), &url).await?;
    connection.wait_connected().await?;
    client.wait_ready().await?;
    let context = server.context(DEFAULT_CONTEXT)?;
    let tx = context.begin();
    let mut ids = Vec::new();
    let sizes = std::iter::once(5 * 1024 * 1024).chain(std::iter::repeat_n(160 * 1024, 32));
    for size in sizes {
        ids.push(tx.create(&Record { title: "x".repeat(size), artist: ids.len().to_string() }).await?.id());
    }
    tx.commit().await?;
    let mut index = 0;
    let read = client.get_stream(server.id, &DEFAULT_CONTEXT, stream::iter(ids.iter().copied()), |result| {
        let proto::GetResult::Found(state) = result else { panic!("missing large state") };
        assert_eq!(state.payload.entity_id, ids[index]);
        let size: usize = state.payload.state.state_buffers.0.values().map(Vec::len).sum();
        assert!(size >= if index == 0 { 5 * 1024 * 1024 } else { 160 * 1024 });
        index += 1;
        std::future::ready(Ok(()))
    });
    timeout(Duration::from_secs(60), read).await??;
    assert_eq!(index, 33);
    task.abort();
    Ok(())
}

#[tokio::test]
async fn stalled_consumer_applies_backpressure_and_disconnect_cancels_it() -> anyhow::Result<()> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let server = durable_sled_setup().await?;
    let client = ephemeral_sled_setup().await?;
    let connection = LocalProcessConnection::new(&server, &client).await?;
    client.wait_ready().await?;
    let count = AtomicUsize::new(0);
    let ids = stream::repeat_with(|| {
        count.fetch_add(1, Ordering::Relaxed);
        EntityId::random()
    });
    let (entered, wait) = tokio::sync::oneshot::channel();
    let mut entered = Some(entered);
    let read = client.get_stream(server.id, &DEFAULT_CONTEXT, ids, |_| {
        entered.take().unwrap().send(()).unwrap();
        std::future::pending()
    });
    let interrupt = async {
        wait.await.unwrap();
        let id = EntityId::random();
        client
            .get_stream(server.id, &DEFAULT_CONTEXT, stream::iter([id]), |result| {
                assert_eq!(result.entity_id(), id);
                std::future::ready(Ok(()))
            })
            .await
            .unwrap();
        // One active result, one queued identity and one producer awaiting space.
        assert!(count.load(Ordering::Relaxed) <= 3);
        drop(connection);
    };
    let (outcome, ()) = timeout(Duration::from_secs(10), async { tokio::join!(read, interrupt) }).await?;
    assert!(outcome.is_err());
    Ok(())
}

/// Explicit stress run. Each entity and each checkpoint crosses the same exchange.
#[tokio::test]
#[ignore = "8192 real entities and over 16000 Ed25519 signatures in a debug build"]
async fn long_duplex_read() -> anyhow::Result<()> {
    let server = durable_sled_setup().await?;
    let client = ephemeral_sled_setup().await?;
    let connection = LocalProcessConnection::new(&server, &client).await?;
    client.wait_ready().await?;
    let context = server.context(DEFAULT_CONTEXT)?;
    let mut ids = Vec::new();
    for _ in 0..32 {
        let tx = context.begin();
        for _ in 0..256 {
            ids.push(tx.create(&Record { title: ids.len().to_string(), artist: "a".into() }).await?.id());
        }
        tx.commit().await?;
    }
    let mut index = 0;
    client
        .get_stream(server.id, &DEFAULT_CONTEXT, stream::iter(ids.iter().copied()), |result| {
            assert!(matches!(result, proto::GetResult::Found(state) if state.payload.entity_id == ids[index]));
            index += 1;
            std::future::ready(Ok(()))
        })
        .await?;
    assert_eq!(index, 8192);
    drop(connection);
    Ok(())
}

#[tokio::test]
async fn closing_a_replaced_connection_leaves_new_streams_working() -> anyhow::Result<()> {
    let server = durable_sled_setup().await?;
    let client = ephemeral_sled_setup().await?;
    let old = LocalProcessConnection::new(&server, &client).await?;
    client.wait_ready().await?;
    let current = LocalProcessConnection::new(&server, &client).await?;
    drop(old);
    let id = EntityId::random();
    let read = client.get_stream(server.id, &DEFAULT_CONTEXT, stream::iter([id]), |result| {
        assert!(matches!(result,proto::GetResult::NotFound(entity) if entity==id));
        std::future::ready(Ok(()))
    });
    timeout(Duration::from_secs(5), read).await??;
    drop(current);
    Ok(())
}
