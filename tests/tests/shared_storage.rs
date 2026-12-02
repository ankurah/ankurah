//! Two nodes may hold independent residents while sharing one canonical store.
mod common;

use common::*;
use std::sync::Arc;
use tokio::sync::mpsc;

#[tokio::test]
async fn a_second_subscriber_observes_updates_already_committed_to_shared_storage() -> anyhow::Result<()> {
    // Set up a durable storage context and create an initial record.
    let durable = durable_sled_setup().await?;
    let context = durable.context_async(DEFAULT_CONTEXT).await?;
    let transaction = context.begin();
    let id = transaction.create(&Record { title: "initial".into(), artist: "artist".into() }).await?.id();
    transaction.commit().await?;

    // now set up a shared storage engine and two ephemeral nodes that will use it (similar to multiple browser tabs using indexeddb)
    let shared = Arc::new(SledStorageEngine::new_test()?);
    let first = Node::new(shared.clone(), PermissiveAgent::new());
    let _first_connection = LocalProcessConnection::new(&first, &durable).await?;
    let first_context = first.context_async(DEFAULT_CONTEXT).await?;
    let first_query = first_context.query_wait::<RecordView>(nocache("true")?).await?;

    let second = Node::new(shared.clone(), PermissiveAgent::new());
    // TODO: Make GatedConnection more terse and ergonomic; remove this channel plumbing.
    let (arrival_sender, mut arrivals) = mpsc::unbounded_channel();
    let (ack_sender, mut acknowledgments) = mpsc::unbounded_channel();
    let (_second_connection, gate) = GatedConnection::new_with_observer(
        &durable,
        &second,
        move |message| {
            if let proto::NodeMessage::Update(update) = message {
                let held = matches!(&update.body, proto::NodeUpdateBody::SubscriptionUpdate { items }
                    if items.iter().any(|item| item.entity_id == id));
                if held {
                    let _ = arrival_sender.send(update.id.clone());
                    return true;
                }
            }
            false
        },
        move |message| {
            if let proto::NodeMessage::UpdateAck(ack) = message {
                let result = match &ack.body {
                    proto::NodeUpdateAckBody::Success => Ok(()),
                    proto::NodeUpdateAckBody::Error(error) => Err(error.clone()),
                };
                let _ = ack_sender.send((ack.id.clone(), result));
            }
        },
    )
    .await;
    let second_context = second.context_async(DEFAULT_CONTEXT).await?;
    let second_query = second_context.query_wait::<RecordView>(nocache("true")?).await?;
    assert_eq!(second_query.peek().len(), 1);

    let (first_sender, mut first_changes) = mpsc::unbounded_channel();
    let _first_watch = first_query.subscribe(move |change: ChangeSet<RecordView>| {
        for change in change.changes {
            let _ = first_sender.send(change.entity().title().unwrap());
        }
    });
    let (second_sender, mut second_changes) = mpsc::unbounded_channel();
    let _second_watch = second_query.subscribe(move |change: ChangeSet<RecordView>| {
        for change in change.changes {
            let _ = second_sender.send(change.entity().title().unwrap());
        }
    });

    for title in ["one", "two", "three"] {
        let transaction = context.begin();
        transaction.get::<Record>(&id).await?.title()?.set(&title.to_owned())?;
        transaction.commit().await?;

        assert_eq!(first_changes.recv().await.as_deref(), Some(title));
        let update_id = arrivals.recv().await.expect("update delivery stopped");
        assert_eq!(first_query.peek()[0].title()?, title);
        let stored_head = shared.get_state(id).await?.payload.state.head;
        assert_eq!(stored_head, first_query.peek()[0].entity().head(), "the first node has committed to shared storage");

        assert_ne!(second_query.peek()[0].title()?, title, "the second node has not heard this change");
        assert!(second_changes.try_recv().is_err());

        gate.release_held(&second).await;
        let acknowledged = loop {
            let (ack_id, result) = acknowledgments.recv().await.expect("connection closed before acknowledging the update");
            if ack_id == update_id {
                break result;
            }
        };
        assert_eq!(acknowledged, Ok(()), "the second node must accept the update already committed to shared storage");

        assert_eq!(second_changes.recv().await.as_deref(), Some(title));
        let second_view = second_query.peek()[0].clone();
        assert_eq!(second_view.title()?, title);
        assert_eq!(second_view.entity().head(), stored_head);
        assert!(second_changes.try_recv().is_err(), "one committed change must not produce duplicate notifications");
    }
    Ok(())
}

/// A node behind shared storage commits its own edit. Storage refuses the write, since it holds an update this
/// node has not heard. The node's resident takes in that update first, and its query hears it; then the edit is
/// stored beside the update, and the query hears the edit.
#[tokio::test]
async fn a_node_behind_shared_storage_commits_its_own_edit() -> anyhow::Result<()> {
    use tokio::time::{timeout, Duration};
    let wait = Duration::from_secs(10);
    let durable = durable_sled_setup().await?;
    let context = durable.context_async(DEFAULT_CONTEXT).await?;
    let transaction = context.begin();
    let id = transaction.create(&Record { title: "initial".into(), artist: "artist".into() }).await?.id();
    transaction.commit().await?;

    // Two ephemeral nodes share one storage engine, as two browser tabs share one IndexedDB store.
    let shared = Arc::new(SledStorageEngine::new_test()?);
    let first = Node::new(shared.clone(), PermissiveAgent::new());
    let _first_connection = LocalProcessConnection::new(&first, &durable).await?;
    let first_context = first.context_async(DEFAULT_CONTEXT).await?;
    let first_query = first_context.query_wait::<RecordView>(nocache("true")?).await?;
    let (first_sender, mut first_changes) = mpsc::unbounded_channel();
    let _first_watch = first_query.subscribe(move |change: ChangeSet<RecordView>| {
        for change in change.changes {
            let _ = first_sender.send(change.entity().title().unwrap());
        }
    });

    // The second node's updates for this record are held, so its resident stays behind.
    let second = Node::new(shared.clone(), PermissiveAgent::new());
    let (arrival_sender, mut arrivals) = mpsc::unbounded_channel();
    let (_second_connection, _gate) = GatedConnection::new(&durable, &second, move |message| {
        let held = matches!(message, proto::NodeMessage::Update(update)
            if matches!(&update.body, proto::NodeUpdateBody::SubscriptionUpdate { items } if items.iter().any(|item| item.entity_id == id)));
        if held {
            let _ = arrival_sender.send(());
        }
        held
    })
    .await;
    let second_context = second.context_async(DEFAULT_CONTEXT).await?;
    let second_query = second_context.query_wait::<RecordView>(nocache("true")?).await?;

    let transaction = context.begin();
    transaction.get::<Record>(&id).await?.title()?.set(&"theirs".to_owned())?;
    transaction.commit().await?;
    assert_eq!(timeout(wait, first_changes.recv()).await?.as_deref(), Some("theirs"));
    timeout(wait, arrivals.recv()).await?.expect("update delivery stopped");
    assert_eq!(shared.get_state(id).await?.payload.state.head, first_query.peek()[0].entity().head(), "the first node stored the update");
    assert_eq!(second_query.peek()[0].title()?, "initial", "the second node has not heard it");

    let (second_sender, mut second_changes) = mpsc::unbounded_channel();
    let _second_watch = second_query.subscribe(move |change: ChangeSet<RecordView>| {
        for change in change.changes {
            let _ = second_sender.send((change.entity().title().unwrap(), change.entity().artist().unwrap()));
        }
    });

    // Editing the resident it holds asks no peer, so the second node is still behind when it commits.
    let transaction = second_context.begin();
    transaction.edit::<Record>(second_query.peek()[0].entity())?.artist()?.set(&"mine".to_owned())?;
    transaction.commit().await?;

    assert_eq!(
        timeout(wait, second_changes.recv()).await?,
        Some(("theirs".to_owned(), "artist".to_owned())),
        "the query hears what storage held"
    );
    assert_eq!(
        timeout(wait, second_changes.recv()).await?,
        Some(("theirs".to_owned(), "mine".to_owned())),
        "then the query hears its own edit"
    );
    let record = second_query.peek()[0].clone();
    assert_eq!(record.artist()?, "mine");
    assert_eq!(record.title()?, "theirs");
    assert_eq!(record.entity().head(), shared.get_state(id).await?.payload.state.head);
    Ok(())
}
