mod common;

use ankurah::{ankql::ast::Predicate, core::node::FetchItem};
use common::*;
use futures_util::{SinkExt, TryStreamExt};
use std::time::Duration;
use tokio::time::timeout;

type TestNode = Node<SledStorageEngine, PermissiveAgent>;

fn member(entity_id: EntityId) -> proto::KnownEntity { proto::KnownEntity { entity_id, head: proto::Clock::default() } }

async fn exchange(server: &TestNode, client: &TestNode) -> anyhow::Result<()> {
    client.wait_ready().await?;
    let context = server.context(DEFAULT_CONTEXT)?;
    let tx = context.begin();
    let id = tx.create(&Album { name: "A".repeat(160 * 1024), year: "2026".into() }).await?.id();
    let second = tx.create(&Album { name: "B".into(), year: "2025".into() }).await?.id();
    let third = tx.create(&Album { name: "C".into(), year: "2024".into() }).await?.id();
    tx.commit().await?;

    // Exactly one request. The server must run the selection before the
    // first write, and send data before we produce the second head or EOF.
    let selection = Predicate::member_of(context.resolve_model_id::<Album>().await?).into();
    let mut fetch = client.request(server.id, &DEFAULT_CONTEXT, proto::Fetch { selection }).await?;
    // This later match is absent from the selection captured at request opening.
    let later = context.begin();
    later.create(&Album { name: "D".into(), year: "2023".into() }).await?;
    later.commit().await?;
    fetch.send(member(id)).await?;
    assert!(matches!(fetch.try_next().await?, Some(FetchItem::Delta(d)) if d.entity_id == id));
    fetch.send(member(second)).await?;
    assert!(matches!(fetch.try_next().await?, Some(FetchItem::Delta(d)) if d.entity_id == second));
    fetch.close().await?;
    assert!(matches!(fetch.try_next().await?, Some(FetchItem::Delta(d)) if d.entity_id == third));
    assert!(fetch.try_next().await?.is_none());

    let absent = EntityId::random();
    let mut get = client.request(server.id, &DEFAULT_CONTEXT, proto::Get).await?;
    get.send(id).await?;
    assert!(matches!(get.try_next().await?, Some(proto::GetResult::Found(state)) if state.payload.entity_id == id));
    get.send(absent).await?;
    assert!(matches!(get.try_next().await?, Some(proto::GetResult::NotFound(entity)) if entity == absent));
    get.close().await?;
    assert!(get.try_next().await?.is_none());

    let event = server.storage.dump_entity_events(id).await?.pop().unwrap().payload.id();
    let missing = proto::EventId::from_bytes([0; 32]);
    let mut events = client.request(server.id, &DEFAULT_CONTEXT, proto::GetEvents).await?;
    events.send(event.clone()).await?;
    assert!(matches!(events.try_next().await?, Some(proto::EventResult::Found(found)) if found.payload.id() == event));
    events.send(missing.clone()).await?;
    assert!(matches!(events.try_next().await?, Some(proto::EventResult::Unavailable(id)) if id == missing));
    events.close().await?;
    assert!(events.try_next().await?.is_none());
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
async fn signed_local_reply_unblocks_the_request_producer() -> anyhow::Result<()> {
    let server = durable_sled_setup().await?;
    let client = ephemeral_sled_setup().await?;
    let _connection = LocalProcessConnection::new_signed(&server, &client).await?;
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
    let requester = AccessAgent::default();
    let client = Node::new(Arc::new(SledStorageEngine::new_test()?), requester.clone());
    let _connection = LocalProcessConnection::new(&server, &client).await?;
    client.wait_ready().await?;
    let context = server.context(Access::Full)?;
    let tx = context.begin();
    let visible = tx.create(&Album { name: "public".into(), year: "1969".into() }).await?.id();
    let hidden = tx.create(&Album { name: "private".into(), year: "1970".into() }).await?.id();
    tx.commit().await?;
    policy.hide(hidden);
    timeout(Duration::from_secs(10), async {
        let selection = Predicate::member_of(context.resolve_model_id::<Album>().await?).into();
        let mut fetch = client.request(server.id, &Access::Restricted, proto::Fetch { selection }).await?;
        assert!(!fetch.requires_close());
        assert_eq!(requester.fetch_lengths(), [0]);
        assert_eq!(policy.fetch_lengths(), [0]);
        let head = server.storage.get_state(visible).await?.payload.state.head;
        fetch.send(proto::KnownEntity { entity_id: visible, head }).await?;
        assert!(matches!(fetch.try_next().await?, Some(FetchItem::NoDelta(id)) if id == visible));
        // The same member with a different head is a fresh comparison.
        fetch.send(member(visible)).await?;
        assert!(matches!(fetch.try_next().await?, Some(FetchItem::Delta(delta)) if delta.entity_id == visible));
        for entity in [hidden, EntityId::random()] {
            fetch.send(member(entity)).await?;
            assert!(matches!(fetch.try_next().await?, Some(FetchItem::NoDelta(id)) if id == entity));
        }
        fetch.close().await?;
        assert!(fetch.try_next().await?.is_none());
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    let mut get = client.request(server.id, &Access::Restricted, proto::Get).await?;
    for id in [visible, hidden, visible] {
        get.send(id).await?;
        let reply = timeout(Duration::from_secs(10), get.try_next()).await??;
        if id == hidden {
            assert!(matches!(reply, Some(proto::GetResult::AccessDenied(entity)) if entity == hidden));
        } else {
            assert!(matches!(reply, Some(proto::GetResult::Found(state)) if state.payload.entity_id == visible));
        }
    }
    get.close().await?;
    assert!(get.try_next().await?.is_none());

    // Check the state again on every event, even on the same open stream.
    let event = server.storage.dump_entity_events(visible).await?.pop().unwrap().payload.id();
    let mut events = client.request(server.id, &Access::Restricted, proto::GetEvents).await?;
    events.send(event.clone()).await?;
    assert!(matches!(events.try_next().await?, Some(proto::EventResult::Found(found)) if found.payload.id() == event));
    policy.hide(visible);
    events.send(event.clone()).await?;
    assert!(matches!(events.try_next().await?, Some(proto::EventResult::Unavailable(id)) if id == event));
    events.close().await?;
    assert!(events.try_next().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn automatic_fetch_returns_the_rejection_with_or_without_local_heads() -> anyhow::Result<()> {
    use access_policy::AccessAgent;
    use std::sync::Arc;
    let policy = AccessAgent::default();
    let server = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), policy.clone());
    server.wait_ready().await?;
    let client = Node::new(Arc::new(SledStorageEngine::new_test()?), AccessAgent::default());
    let _connection = LocalProcessConnection::new(&server, &client).await?;
    check_fetch_rejection(&server, &client, policy).await
}

#[tokio::test]
async fn websocket_delivers_fetch_rejection_before_teardown_and_can_retry() -> anyhow::Result<()> {
    for trusted in [false, true] {
        let policy = access_policy::AccessAgent::default();
        let (server, url, task) = start_test_server_with_policy(policy.clone(), trusted).await?;
        let client = Node::new(std::sync::Arc::new(SledStorageEngine::new_test()?), access_policy::AccessAgent::default());
        let builder = ankurah_websocket_client::WebsocketClient::builder(client.clone(), &url);
        let connection = if trusted { builder.trust_transport() } else { builder }.build().await?;
        connection.wait_connected().await?;
        let result = check_fetch_rejection(&server, &client, policy).await;
        task.abort();
        result?;
    }
    Ok(())
}

async fn check_fetch_rejection(
    server: &Node<SledStorageEngine, access_policy::AccessAgent>,
    client: &Node<SledStorageEngine, access_policy::AccessAgent>,
    policy: access_policy::AccessAgent,
) -> anyhow::Result<()> {
    use access_policy::Access;
    client.wait_ready().await?;
    let tx = server.context(Access::Full)?.begin();
    tx.create(&Album { name: "cached".into(), year: "1990".into() }).await?;
    tx.commit().await?;
    let context = client.context(Access::Full)?;
    context.resolve_model_id::<Album>().await?;
    for _ in 0..2 {
        policy.deny_fetch(true);
        let result = timeout(Duration::from_secs(5), context.fetch::<Album>("name = 'cached'")).await?;
        let error = result.err().expect("Fetch must be refused");
        assert!(error.to_string().contains("fetch refused"), "{error}");
        policy.deny_fetch(false);
        assert_eq!(context.fetch::<Album>("name = 'cached'").await?.len(), 1);
    }
    Ok(())
}

#[tokio::test]
async fn complete_list_policy_gets_all_members_only_after_close() -> anyhow::Result<()> {
    use access_policy::{Access, AccessAgent};
    use std::sync::Arc;
    let checker = AccessAgent::whole_list();
    let signer = AccessAgent::default();
    let server = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), checker.clone());
    server.wait_ready().await?;
    let client = Node::new(Arc::new(SledStorageEngine::new_test()?), signer.clone());
    let _connection = LocalProcessConnection::new(&server, &client).await?;
    client.wait_ready().await?;
    let mut fetch = client.request(server.id, &Access::Restricted, proto::Fetch { selection: Predicate::False.into() }).await?;
    assert!(fetch.requires_close());
    for _ in 0..3 {
        fetch.send(member(EntityId::random())).await?;
    }
    assert!(signer.fetch_lengths().is_empty());
    assert!(checker.fetch_lengths().is_empty());
    fetch.close().await?;
    assert!(fetch.try_next().await?.is_none());
    assert_eq!(signer.fetch_lengths(), [3]);
    assert_eq!(checker.fetch_lengths(), [3]);
    Ok(())
}

/// Run beside the ignored headless browser test in the WASM connector.
#[tokio::test]
#[ignore = "loopback fixture for wasm-bindgen-test-runner"]
async fn browser_fixture() -> anyhow::Result<()> {
    let node = durable_sled_setup().await?;
    let context = node.context(DEFAULT_CONTEXT)?;
    let tx = context.begin();
    tx.create(&Album { name: "browser fixture".into(), year: "2026".into() }).await?;
    tx.commit().await?;
    let mut server = ankurah_websocket_server::WebsocketServer::new(node).trust_transport();
    if let Ok(result) = timeout(Duration::from_secs(45), server.run("127.0.0.1:47651")).await {
        result?;
    }
    Ok(())
}

#[tokio::test]
async fn websocket_one_large_record_and_many_smaller_records() -> anyhow::Result<()> {
    let (server, url, task) = start_test_server_with_transport_trust(true).await?;
    let client = ephemeral_sled_setup().await?;
    let connection = ankurah_websocket_client::WebsocketClient::builder(client.clone(), &url).trust_transport().build().await?;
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
    let mut get = client.request(server.id, &DEFAULT_CONTEXT, proto::Get).await?;
    for (index, &id) in ids.iter().enumerate() {
        get.send(id).await?;
        let Some(proto::GetResult::Found(state)) = timeout(Duration::from_secs(30), get.try_next()).await?? else {
            panic!("missing large state")
        };
        assert_eq!(state.payload.entity_id, id);
        let size: usize = state.payload.state.state_buffers.0.values().map(Vec::len).sum();
        assert!(size >= if index == 0 { 5 * 1024 * 1024 } else { 160 * 1024 });
    }
    get.close().await?;
    assert!(get.try_next().await?.is_none());

    // The first reply exceeds the WebSocket credit window. Keep driving
    // both halves while the server waits for credit.
    timeout(Duration::from_secs(30), async {
        let get = client.request(server.id, &DEFAULT_CONTEXT, proto::Get).await?;
        let mut replies = get.with_inputs(futures_util::stream::iter(ids[..3].iter().copied()));
        for &id in &ids[..3] {
            assert!(matches!(replies.try_next().await?, Some(proto::GetResult::Found(state)) if state.payload.entity_id == id));
        }
        assert!(replies.try_next().await?.is_none());
        Ok::<_, anyhow::Error>(())
    })
    .await??;

    // A client applying a prefix may discover a missing ancestor. Leave the
    // 5 MiB result unread while a separate GetEvents exchange makes progress.
    timeout(Duration::from_secs(30), async {
        let event = server.storage.dump_entity_events(ids[1]).await?.pop().unwrap().payload.id();
        let selection = Predicate::member_of(context.resolve_model_id::<Record>().await?).into();
        let mut fetch = client.request(server.id, &DEFAULT_CONTEXT, proto::Fetch { selection }).await?;
        fetch.send(member(ids[1])).await?;
        fetch.send(member(ids[0])).await?;
        assert!(matches!(fetch.try_next().await?, Some(FetchItem::Delta(d)) if d.entity_id == ids[1]));
        let mut events = client.request(server.id, &DEFAULT_CONTEXT, proto::GetEvents).await?;
        events.send(event.clone()).await?;
        events.close().await?;
        assert!(matches!(events.try_next().await?, Some(proto::EventResult::Found(found)) if found.payload.id() == event));
        assert!(events.try_next().await?.is_none());
        assert!(matches!(fetch.try_next().await?, Some(FetchItem::Delta(d)) if d.entity_id == ids[0]));
        Ok::<_, anyhow::Error>(())
    })
    .await??;

    // Repeat on a single Fetch. Backpressure from the large first reply
    // must not block the caller from simultaneously driving the reader.
    timeout(Duration::from_secs(60), async {
        let selection = Predicate::member_of(context.resolve_model_id::<Record>().await?).into();
        let (mut writer, mut reader) = client.request(server.id, &DEFAULT_CONTEXT, proto::Fetch { selection }).await?.split();
        let (release, wait) = tokio::sync::oneshot::channel();
        let send = async {
            writer.send(member(ids[0])).await?;
            // The first item must cross the socket before the next write.
            wait.await?;
            for &id in &ids[1..] {
                writer.send(member(id)).await?;
            }
            writer.close().await?;
            Ok::<_, anyhow::Error>(())
        };
        let receive = async {
            let mut release = Some(release);
            for &id in &ids {
                let Some(FetchItem::Delta(delta)) = reader.try_next().await? else { panic!("missing Fetch delta") };
                assert_eq!(delta.entity_id, id);
                if let Some(gate) = release.take() {
                    assert!(bincode::serialized_size(&delta)? >= 5 * 1024 * 1024);
                    gate.send(()).unwrap();
                }
            }
            assert!(reader.try_next().await?.is_none());
            Ok::<_, anyhow::Error>(())
        };
        tokio::try_join!(send, receive)?;
        Ok::<_, anyhow::Error>(())
    })
    .await??;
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
    let (mut writer, mut reader) = client.request(server.id, &DEFAULT_CONTEXT, proto::Get).await?.split();
    let send = async {
        loop {
            if let Err(error) = writer.send(EntityId::random()).await {
                break error;
            }
            count.fetch_add(1, Ordering::Relaxed);
        }
    };
    let interrupt = async {
        assert!(reader.try_next().await.unwrap().is_some());
        let mut other = client.request(server.id, &DEFAULT_CONTEXT, proto::Get).await.unwrap();
        let id = EntityId::random();
        other.send(id).await.unwrap();
        assert_eq!(other.try_next().await.unwrap().unwrap().entity_id(), id);
        other.close().await.unwrap();
        assert!(other.try_next().await.unwrap().is_none());
        assert!(count.load(Ordering::Relaxed) <= 64 * 1024 / std::mem::size_of::<(proto::RequestId, EntityId)>() + 2);
        drop(connection);
    };
    let _ = timeout(Duration::from_secs(10), async { tokio::join!(send, interrupt) }).await?;
    Ok(())
}

/// Explicit stress run. All entities cross the same exchange.
#[tokio::test]
#[ignore = "8192 real entities in a debug build"]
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
    let (mut send_ids, mut states) = client.request(server.id, &DEFAULT_CONTEXT, proto::Get).await?.split();
    let produce = async {
        for &id in &ids {
            send_ids.send(id).await?;
        }
        send_ids.close().await
    };
    let consume = async {
        for &id in &ids {
            assert!(matches!(states.try_next().await?, Some(proto::GetResult::Found(state)) if state.payload.entity_id == id));
        }
        assert!(states.try_next().await?.is_none());
        Ok::<_, ankurah::error::RequestError>(())
    };
    tokio::try_join!(produce, consume)?;
    let selection = Predicate::member_of(context.resolve_model_id::<Record>().await?).into();
    let (mut writer, mut reader) = client.request(server.id, &DEFAULT_CONTEXT, proto::Fetch { selection }).await?.split();
    let send = async {
        for &id in &ids {
            writer.send(member(id)).await?;
        }
        writer.close().await
    };
    let receive = async {
        for &id in &ids {
            assert!(matches!(reader.try_next().await?, Some(FetchItem::Delta(delta)) if delta.entity_id == id));
        }
        assert!(reader.try_next().await?.is_none());
        Ok::<_, ankurah::error::RequestError>(())
    };
    tokio::try_join!(send, receive)?;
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
    let mut get = client.request(server.id, &DEFAULT_CONTEXT, proto::Get).await?;
    get.send(id).await?;
    get.close().await?;
    assert!(matches!(timeout(Duration::from_secs(5), get.try_next()).await??, Some(proto::GetResult::NotFound(entity)) if entity == id));
    assert!(get.try_next().await?.is_none());
    drop(current);
    Ok(())
}

#[tokio::test]
async fn dropping_either_fetch_half_fails_its_partner() -> anyhow::Result<()> {
    let server = durable_sled_setup().await?;
    let client = ephemeral_sled_setup().await?;
    let _connection = LocalProcessConnection::new(&server, &client).await?;
    client.wait_ready().await?;
    timeout(Duration::from_secs(10), async {
        let open = || client.request(server.id, &DEFAULT_CONTEXT, proto::Fetch { selection: Predicate::False.into() });
        let (writer, mut reader) = open().await?.split();
        drop(writer);
        assert!(reader.try_next().await.is_err());
        let (mut writer, reader) = open().await?.split();
        drop(reader);
        assert!(writer.send(member(EntityId::random())).await.is_err());
        // Cleanup after a failed write must return an error, never panic.
        assert!(writer.close().await.is_err());
        assert!(writer.send(member(EntityId::random())).await.is_err());
        // Abandoning one request leaves the connection usable.
        let mut fetch = open().await?;
        fetch.send(member(EntityId::random())).await?;
        assert!(matches!(fetch.try_next().await?, Some(FetchItem::NoDelta(_))));
        fetch.close().await?;
        assert!(fetch.try_next().await?.is_none());
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

#[tokio::test]
async fn fetch_rejects_a_changed_selected_head_even_after_a_verified_prefix() -> anyhow::Result<()> {
    use ankurah::error::RequestError;
    let server = durable_sled_setup().await?;
    let client = ephemeral_sled_setup().await?;
    let _connection = LocalProcessConnection::new(&server, &client).await?;
    client.wait_ready().await?;
    let context = server.context(DEFAULT_CONTEXT)?;
    let tx = context.begin();
    let first = tx.create(&Album { name: "first".into(), year: "2025".into() }).await?.id();
    let second = tx.create(&Album { name: "second".into(), year: "2026".into() }).await?.id();
    tx.commit().await?;
    for explicit in [false, true] {
        let selection = Predicate::member_of(context.resolve_model_id::<Album>().await?).into();
        let mut fetch = client.request(server.id, &DEFAULT_CONTEXT, proto::Fetch { selection }).await?;
        fetch.send(member(first)).await?;
        assert!(matches!(fetch.try_next().await?, Some(FetchItem::Delta(d)) if d.entity_id == first));
        let tx = context.begin();
        context.get::<Album>(second).await?.edit(&tx)?.year()?.replace(if explicit { "2028" } else { "2027" })?;
        tx.commit().await?;
        if explicit {
            fetch.send(member(second)).await?;
            assert!(matches!(fetch.try_next().await?, Some(FetchItem::NoDelta(id)) if id == second));
        }
        fetch.close().await?;
        assert!(matches!(fetch.try_next().await, Err(RequestError::SelectionChanged)));
    }
    Ok(())
}

#[tokio::test]
async fn overlapping_queries_observe_one_notification_per_live_commit_in_order() -> anyhow::Result<()> {
    let (server, url, task) = start_test_server().await?;
    let client = ephemeral_sled_setup().await?;
    let connection = ankurah_websocket_client::WebsocketClient::new(client.clone(), &url).await?;
    connection.wait_connected().await?;
    client.wait_ready().await?;
    let remote = client.context(DEFAULT_CONTEXT)?;
    let local = server.context(DEFAULT_CONTEXT)?;
    let a = TestWatcher::changeset();
    let b = TestWatcher::changeset();
    let _first = remote.query_wait::<Record>("artist = 'live'").await?.subscribe(&a);
    let _second = remote.query_wait::<Record>("artist != 'other'").await?.subscribe(&b);
    let mut batches = Vec::new();
    for count in [3, 1, 2] {
        let tx = local.begin();
        let mut ids = Vec::new();
        for i in 0..count {
            let item = tx.create(&Record { title: format!("{i}{}", "x".repeat(160 * 1024)), artist: "live".into() }).await?;
            ids.push((item.id(), ChangeKind::Add));
        }
        tx.commit().await?;
        ids.sort_by_key(|(id, _)| *id);
        batches.push(ids);
    }
    for expected in batches {
        for watcher in [&a, &b] {
            let mut changes = timeout(Duration::from_secs(20), watcher.take_one()).await?;
            changes.sort_by_key(|(id, _)| *id);
            assert_eq!(changes, expected);
        }
    }
    assert!(a.drain().is_empty() && b.drain().is_empty());
    task.abort();
    Ok(())
}

#[tokio::test]
async fn live_push_progresses_while_an_initial_subscription_is_backpressured() -> anyhow::Result<()> {
    let server = durable_sled_setup().await?;
    let client = ephemeral_sled_setup().await?;
    let _connection = LocalProcessConnection::new(&server, &client).await?;
    client.wait_ready().await?;
    let local = server.context(DEFAULT_CONTEXT)?;
    let remote = client.context(DEFAULT_CONTEXT)?;
    let tx = local.begin();
    for i in 0..3 {
        tx.create(&Record { title: format!("{i}{}", "x".repeat(160 * 1024)), artist: "before".into() }).await?;
    }
    tx.commit().await?;
    let watcher = TestWatcher::changeset();
    let _subscription = remote.query_wait::<Record>("artist = 'after'").await?.subscribe(&watcher);

    // One row is larger than the local transport window. Reading just the
    // first leaves the server installed and blocked on its finite reply.
    let selection = Predicate::member_of(local.resolve_model_id::<Record>().await?).into();
    let request = proto::SubscribeQuery { query_id: proto::QueryId::new(), selection, version: 1 };
    let mut baseline = client.request(server.id, &DEFAULT_CONTEXT, request).await?;
    baseline.close().await?;
    let first = baseline.try_next().await?.unwrap();
    let tx = local.begin();
    local.get::<Record>(first.entity_id).await?.edit(&tx)?.artist()?.set(&"after".to_owned())?;
    tx.commit().await?;
    let latest = server.storage.get_state(first.entity_id).await?.payload.state.head;
    assert_eq!(timeout(Duration::from_secs(10), watcher.take_one()).await?, vec![(first.entity_id, ChangeKind::Add)]);
    assert_eq!(client.storage.get_state(first.entity_id).await?.payload.state.head, latest);
    assert_eq!(baseline.try_collect::<Vec<_>>().await?.len(), 2);
    assert_eq!(client.storage.get_state(first.entity_id).await?.payload.state.head, latest);
    Ok(())
}

#[tokio::test]
async fn cancelling_a_superseded_reply_cannot_remove_its_replacement() -> anyhow::Result<()> {
    let server = durable_sled_setup().await?;
    let client = ephemeral_sled_setup().await?;
    let _connection = LocalProcessConnection::new(&server, &client).await?;
    client.wait_ready().await?;
    let local = server.context(DEFAULT_CONTEXT)?;
    let tx = local.begin();
    for i in 0..3 {
        tx.create(&Record { title: "x".repeat(160 * 1024), artist: i.to_string() }).await?;
    }
    tx.commit().await?;
    let query_id = proto::QueryId::new();
    let selection = Predicate::member_of(local.resolve_model_id::<Record>().await?).into();
    let mut old = client.request(server.id, &DEFAULT_CONTEXT, proto::SubscribeQuery { query_id, selection, version: 1 }).await?;
    old.close().await?;
    assert!(old.try_next().await?.is_some());
    let empty = |version| proto::SubscribeQuery { query_id, selection: Predicate::False.into(), version };
    let mut current = client.request(server.id, &DEFAULT_CONTEXT, empty(2)).await?;
    current.close().await?;
    assert!(timeout(Duration::from_secs(5), current.try_next()).await??.is_none());
    drop(old);
    let mut stale = client.request(server.id, &DEFAULT_CONTEXT, empty(1)).await?;
    stale.close().await?;
    assert!(
        matches!(stale.try_next().await,Err(ankurah::error::RequestError::ServerError(reason)) if reason.contains("stale subscription version"))
    );
    Ok(())
}

#[tokio::test]
async fn live_policy_rechecks_the_snapshot_and_withholds_restricted_events() -> anyhow::Result<()> {
    use access_policy::{Access, AccessAgent};
    use std::sync::Arc;
    let policy = AccessAgent::state_only();
    let server = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), policy.clone());
    server.wait_ready().await?;
    let client = Node::new(Arc::new(SledStorageEngine::new_test()?), AccessAgent::default());
    let _connection = LocalProcessConnection::new(&server, &client).await?;
    client.wait_ready().await?;
    let local = server.context(Access::Full)?;
    let remote = client.context(Access::Restricted)?;
    let watcher = TestWatcher::changeset();
    let _query = remote.query_wait::<Album>("year = '2027'").await?.subscribe(&watcher);
    let tx = local.begin();
    let hidden = tx.create(&Album { name: "revoked".into(), year: "2027".into() }).await?.id();
    policy.revoke_after_read(hidden);
    tx.commit().await?;

    // This second publication is a barrier on the same ordered stream.
    let tx = local.begin();
    let id = tx.create(&Album { name: "public state".into(), year: "2027".into() }).await?.id();
    tx.commit().await?;
    assert_eq!(timeout(Duration::from_secs(5), watcher.take_one()).await?, vec![(id, ChangeKind::Add)]);
    assert_eq!(server.storage.get_state(id).await?.payload, client.storage.get_state(id).await?.payload);
    assert!(matches!(client.storage.get_state(hidden).await, Err(ankurah::error::RetrievalError::EntityNotFound(_))));
    assert!(!server.storage.dump_entity_events(id).await?.is_empty());
    assert!(client.storage.dump_entity_events(id).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn a_ready_run_of_fetch_inputs_flushes_when_the_producer_waits_for_its_reply() -> anyhow::Result<()> {
    let server = durable_sled_setup().await?;
    let client = ephemeral_sled_setup().await?;
    let _connection = LocalProcessConnection::new(&server, &client).await?;
    client.wait_ready().await?;
    let fetch = client.request(server.id, &DEFAULT_CONTEXT, proto::Fetch { selection: Predicate::False.into() }).await?;
    let ids: Vec<_> = (0..67).map(|_| EntityId::random()).collect();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let first = futures_util::stream::iter(ids.iter().copied().map(member));
    let last = EntityId::random();
    let tail = futures_util::stream::once(async {
        rx.await.unwrap();
        member(last)
    });
    use futures_util::StreamExt;
    timeout(Duration::from_secs(10), async {
        let mut replies = fetch.with_inputs(first.chain(tail));
        for expected in &ids {
            assert!(matches!(replies.try_next().await?,Some(FetchItem::NoDelta(id)) if id==*expected));
        }
        tx.send(()).unwrap();
        assert!(matches!(replies.try_next().await?,Some(FetchItem::NoDelta(id)) if id==last));
        assert!(replies.try_next().await?.is_none());
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    Ok(())
}
