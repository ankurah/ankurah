use super::*;
use record::Identity;

#[test]
fn snapshot_buffers_use_the_existing_bincode_layout_and_reject_invalid_lengths() -> Result<()> {
    for buffers in
        [proto::StateBuffers::default(), proto::StateBuffers([("first".into(), vec![]), ("β".into(), (0..=255).collect())].into())]
    {
        let expected = encode(&buffers)?;
        let state = proto::State { state_buffers: buffers, ..Default::default() };
        let snapshot = || {
            record::Snapshot::from_state(
                EntityId::random(),
                proto::StateFragment { state: state.clone(), attestations: Default::default() },
            )
        };
        assert_eq!(snapshot()?.buffers, expected);
        assert_eq!(snapshot()?.state()?.state, state);
        let mut invalid = snapshot()?;
        invalid.buffers.push(1);
        assert!(invalid.state().is_err());
        let mut invalid = snapshot()?;
        invalid.buffers.pop();
        assert!(invalid.state().is_err());
        let mut invalid = snapshot()?;
        invalid.buffers = [1u64, 0, u64::MAX].into_iter().flat_map(u64::to_le_bytes).collect();
        assert!(invalid.state().is_err());
    }
    Ok(())
}

#[tokio::test]
async fn snapshot_bytes_move_into_and_out_of_the_property_set() -> Result<()> {
    use ankurah_stream::{
        types::{PropertyError, PropertyWriter, StructProperty},
        BaseComponent, Value,
    };
    use record::Snapshot;
    #[derive(Default)]
    struct Capture(Option<Vec<u8>>);
    impl PropertyWriter for Capture {
        fn write(&mut self, field: &StructProperty, value: Option<Value>) -> Result<(), PropertyError> {
            if field.field == "buffers" {
                let Some(Value::Binary(bytes)) = value else { panic!("expected snapshot bytes") };
                self.0 = Some(bytes);
            }
            Ok(())
        }
    }

    let bytes = vec![42; 160 * 1024];
    let original = bytes.as_ptr();
    let snapshot = |buffers| Snapshot { entity: EntityId::random(), buffers, memberships: vec![], head: vec![], attestations: vec![] };
    let mut capture = Capture::default();
    snapshot(bytes).into_properties(&mut capture)?;
    let bytes = capture.0.unwrap();
    assert_eq!(bytes.as_ptr(), original);

    let writer = Writer::new(Vec::new());
    writer.set_id(StreamId::random()).await?;
    writer.insert(snapshot(bytes)).await?;
    let stream = writer.finish().await?;
    let mut reader = ListReader::unsigned(stream.as_slice(), limits());
    let view = reader.next().await?.unwrap();
    let received = view
        .properties()
        .values()
        .find_map(|v| match v {
            Value::Binary(bytes) if !bytes.is_empty() => Some(bytes.as_ptr()),
            _ => None,
        })
        .unwrap();
    let owned: Snapshot = view.into_components()?;
    assert_eq!(owned.buffers.as_ptr(), received);
    assert_eq!(owned.buffers, vec![42; 160 * 1024]);
    assert!(reader.next().await?.is_none());
    Ok(())
}

#[test]
fn numbered_streams_bind_both_registrations_keys_direction_and_number() {
    let a = SigningKey::from_bytes(&[1; 32]).verifying_key();
    let b = SigningKey::from_bytes(&[2; 32]).verifying_key();
    let other = SigningKey::from_bytes(&[3; 32]).verifying_key();
    let local = StreamId::random();
    let remote = StreamId::random();
    let incoming = Registration { local, remote, number: 1 };
    let outgoing = Registration { local: remote, remote: local, number: 1 };
    let id = incoming.stream_id(true, &a, &b);
    assert_eq!(id, outgoing.stream_id(false, &b, &a));
    assert_ne!(id, incoming.stream_id(false, &a, &b));
    assert_ne!(id, incoming.stream_id(true, &a, &other));
    assert_ne!(id, incoming.stream_id(true, &other, &b));
    for different in [
        Registration { local: StreamId::random(), ..incoming },
        Registration { remote: StreamId::random(), ..incoming },
        Registration { number: 3, ..incoming },
    ] {
        assert_ne!(id, different.stream_id(true, &a, &b));
    }
}

async fn sample(schedule: SigningSchedule) -> (StreamId, VerifyingKey, Vec<u8>) {
    let key = SigningKey::from_bytes(&[7; 32]);
    let id = StreamId::random();
    let writer = Writer::signed(Vec::new(), &key, schedule);
    writer.set_id(id).await.unwrap();
    writer.insert(Identity { entity: EntityId::random() }).await.unwrap();
    (id, key.verifying_key(), writer.finish().await.unwrap())
}

#[tokio::test]
async fn prefix_requires_expected_key_challenge_and_checkpoint() {
    let (id, key, mut data) = sample(SigningSchedule::EACH).await;
    let other = SigningKey::from_bytes(&[2; 32]).verifying_key();
    assert!(ListReader::signed(&data[..], id, &other, limits()).next().await.is_err());
    assert!(ListReader::signed(&data[..], StreamId::random(), &key, limits()).next().await.is_err());
    let mut reader = ListReader::signed(&data[..], id, &key, limits());
    reader.next().await.unwrap().unwrap().get::<Identity>().unwrap();
    let end = reader.bytes_read() as usize;
    assert!(reader.next().await.unwrap().is_none());
    // Flip a signature byte before the consumer can receive the first record.
    data[end - 1] ^= 1;
    let mut reader = ListReader::signed(&data[..], id, &key, limits());
    assert!(reader.next().await.is_err());
    assert!(reader.next().await.is_err());
    let (id, key, data) = sample(SigningSchedule::OnFinish).await;
    assert!(ListReader::signed(&data[..], id, &key, limits()).next().await.is_err());
}

#[tokio::test]
async fn truncation_after_release_is_not_success() {
    let (id, key, data) = sample(SigningSchedule::EACH).await;
    let mut reader = ListReader::signed(&data[..], id, &key, limits());
    assert!(reader.next().await.unwrap().is_some());
    let end = reader.bytes_read() as usize;
    for len in [end, data.len() - 6, data.len() - 1] {
        let mut reader = ListReader::signed(&data[..len], id, &key, limits());
        assert!(reader.next().await.unwrap().is_some());
        assert!(reader.next().await.is_err());
    }
    let mut extra = data;
    extra.push(0);
    let mut incoming = Incoming { reader: ListReader::signed(Box::new(futures::io::Cursor::new(extra)), id, &key, limits()) };
    incoming.required().await.unwrap();
    assert!(incoming.finish().await.is_err());
}

#[tokio::test]
async fn a_partial_checkpoint_survives_cancelling_the_read() {
    use tokio::io::AsyncWriteExt as _;
    use tokio_util::compat::TokioAsyncReadCompatExt;
    let (id, key, data) = sample(SigningSchedule::EACH).await;
    let mut reference = ListReader::signed(&data[..], id, &key, limits());
    reference.next().await.unwrap().unwrap();
    let cut = reference.bytes_read() as usize - 1;
    let (mut sink, source) = tokio::io::duplex(data.len());
    sink.write_all(&data[..cut]).await.unwrap();
    let mut reader = ListReader::signed(source.compat(), id, &key, limits());
    assert!(futures::poll!(Box::pin(reader.next())).is_pending());
    sink.write_all(&data[cut..]).await.unwrap();
    reader.next().await.unwrap().unwrap().get::<Identity>().unwrap();
    assert!(reader.next().await.unwrap().is_none());
}

#[tokio::test]
async fn even_a_valid_signer_cannot_skip_a_slot_or_use_a_named_graph() {
    let key = SigningKey::from_bytes(&[7; 32]);
    for named in [false, true] {
        let id = StreamId::random();
        let writer = Writer::signed(Vec::new(), &key, SigningSchedule::EACH);
        writer.set_id(id).await.unwrap();
        let item = Identity { entity: EntityId::random() };
        if named {
            writer.insert((EntityId::random(), item)).await.unwrap();
        } else {
            let _reserved = writer.reserve().await.unwrap();
            writer.insert(item).await.unwrap();
        }
        let data = writer.finish().await.unwrap();
        assert!(ListReader::signed(&data[..], id, &key.verifying_key(), limits()).next().await.is_err());
    }
}

/// A long-lived exchange may carry more than the default collection budget.
/// A 32 KiB pipe forces the writer and reader to make progress together.
#[tokio::test]
#[ignore = "transfers more than 256 MiB through a bounded pipe"]
async fn incremental_records_can_exceed_the_collection_budget() {
    use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};
    let (sink, source) = tokio::io::duplex(32 * 1024);
    let key = SigningKey::from_bytes(&[7; 32]);
    let id = StreamId::random();
    let writer = Writer::signed(sink.compat_write(), &key, SigningSchedule::EACH).with_limits(limits()).unwrap();
    let mut reader = ListReader::signed(source.compat(), id, &key.verifying_key(), limits());
    let count = 257;
    let size = 1024 * 1024;
    let send = async {
        writer.set_id(id).await.unwrap();
        for _ in 0..count {
            writer.insert(record::Failure { message: "x".repeat(size) }).await.unwrap();
        }
        writer.finish().await.unwrap();
    };
    let receive = async {
        for _ in 0..count {
            let record: record::Failure = reader.next().await.unwrap().unwrap().get().unwrap();
            assert_eq!(record.message.len(), size);
        }
        assert!(reader.next().await.unwrap().is_none());
        assert!(reader.bytes_read() > Limits::default().total_bytes);
    };
    futures::join!(send, receive);
}

#[tokio::test]
async fn member_must_name_the_open_fetch_in_both_modes() -> anyhow::Result<()> {
    for signed in [false, true] {
        use record::{FetchMember, Request, Selection};
        let key = SigningKey::from_bytes(&[8; 32]);
        let id = StreamId::random();
        let writer = if signed { Writer::signed(Vec::new(), &key, SigningSchedule::EACH) } else { Writer::new(Vec::new()) };
        writer.set_id(id).await?;
        let from = EntityId::random();
        let to = EntityId::random();
        let header = Request {
            from,
            to,
            id: encode(&proto::RequestId::new())?,
            auth: encode(&Vec::<proto::AuthData>::new())?,
            method: "fetch".into(),
        };
        let query = Selection::from_selection(ankql::ast::Predicate::True.into())?;
        writer.insert_entry_point((header, query)).await?;
        writer
            .insert(FetchMember { fetch: EntityId::random().into(), entity: EntityId::random(), head: encode(&proto::Clock::default())? })
            .await?;
        let data = writer.finish().await.unwrap();
        let source: Source = Box::new(futures::io::Cursor::new(data));
        let reader =
            if signed { ListReader::signed(source, id, &key.verifying_key(), limits()) } else { ListReader::unsigned(source, limits()) };
        let mut incoming = Incoming { reader };
        let Some(Call::Fetch(start)) = incoming.call(from, to).await? else { panic!("expected Fetch") };
        let err = start.member(&mut incoming).await.unwrap_err();
        assert!(err.to_string().contains("does not refer to this fetch"));
    }
    Ok(())
}

#[tokio::test]
async fn unsigned_transport_requires_a_complete_ending_and_clean_half_close() -> anyhow::Result<()> {
    let writer = Writer::new(Vec::new());
    writer.set_id(StreamId::random()).await?;
    writer.insert(Identity { entity: EntityId::random() }).await?;
    let complete = writer.finish().await.unwrap();
    let mut extra = complete.clone();
    extra.push(1);
    for bytes in [&complete[..complete.len() - 1], &extra, &complete] {
        let reader = ListReader::unsigned(Box::new(futures::io::Cursor::new(bytes.to_vec())) as Source, limits());
        let mut incoming = Incoming { reader };
        incoming.required().await?.get::<Identity>()?;
        assert_eq!(incoming.finish().await.is_ok(), bytes.len() == complete.len());
    }
    Ok(())
}

#[tokio::test]
async fn live_receipt_and_next_update_do_not_wait_for_stream_eof() -> anyhow::Result<()> {
    use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};
    let (one, two) = tokio::io::duplex(8192);
    let wrap = |end| {
        let (read, write) = tokio::io::split(end);
        PeerStream::new(read.compat(), write.compat_write())
    };
    let a = SigningKey::from_bytes(&[1; 32]);
    let b = SigningKey::from_bytes(&[2; 32]);
    let (av, bv) = (a.verifying_key(), b.verifying_key());
    let ((mut receipts, out), (mut incoming, reply)) = futures::try_join!(wrap(one).bind(&a, &bv), wrap(two).bind(&b, &av))?;
    let (from, to) = (EntityId::random(), EntityId::random());
    let mut output = out.start().await?;
    let mut reply = reply.start().await?;
    let mut expected = Vec::new();
    for i in 0..2 {
        let id = proto::UpdateId::new();
        let mut writer = output.open_update(from, to, &id).await?;
        let mut start = if i == 0 {
            let Some(Call::Update(start)) = incoming.call(from, to).await? else { panic!("expected update") };
            start
        } else {
            incoming.next_update(from, to).await?.unwrap()
        };
        assert_eq!(start.id, id);
        let entity_id = EntityId::random();
        let query = proto::QueryId::new();
        writer
            .send(proto::SubscriptionUpdateItem {
                entity_id,
                content: proto::UpdateContent::EventOnly(vec![]),
                predicate_relevance: vec![(query, proto::MembershipChange::Add)],
            })
            .await?;
        let member = start.member(&mut incoming).await?.unwrap();
        assert_eq!(member.entity_id, entity_id);
        assert_eq!(member.predicate_relevance[0].0, query);
        assert!(futures::poll!(Box::pin(start.member(&mut incoming))).is_pending());
        output = writer.finish().await?;
        assert!(start.member(&mut incoming).await?.is_none());
        reply.update_receipt(to, from, &id, None).await?;
        expected.push(id);
    }
    // The writer sent both logical updates before reading either receipt.
    for id in expected {
        assert_eq!(receipts.next_receipt(to, from).await?, Some((id, None)));
    }
    output.finish().await?;
    incoming.finish().await?;
    reply.finish().await?;
    receipts.finish().await?;
    Ok(())
}

#[tokio::test]
async fn signed_stream_end_cannot_complete_a_partial_or_misbound_update() -> anyhow::Result<()> {
    use record::{Update, UpdateEnd, UpdateMember};
    for wrong_end in [false, true] {
        let key = SigningKey::from_bytes(&[8; 32]);
        let id = StreamId::random();
        let writer = Writer::signed(Vec::new(), &key, SigningSchedule::EACH);
        writer.set_id(id).await?;
        let (from, to) = (EntityId::random(), EntityId::random());
        let root = writer.insert(Update { from, to, id: encode(&proto::UpdateId::new())? }).await?.r();
        writer.insert(UpdateMember { update: root, entity: from, count: 0, relevance: encode(&Vec::<u8>::new())? }).await?;
        if wrong_end {
            writer.insert(UpdateEnd { update: EntityId::random().into() }).await?;
        }
        let data = writer.finish().await.unwrap();
        let mut input =
            Incoming { reader: ListReader::signed(Box::new(futures::io::Cursor::new(data)), id, &key.verifying_key(), limits()) };
        let Some(Call::Update(mut start)) = input.call(from, to).await? else { panic!("expected update") };
        assert!(start.member(&mut input).await?.is_some());
        assert!(start.member(&mut input).await.is_err());
    }
    Ok(())
}

#[tokio::test]
async fn checkpoint_windows_verify_before_release_and_account_for_each_write() -> anyhow::Result<()> {
    let signing = SigningKey::from_bytes(&[9; 32]);
    let key = signing.verifying_key();
    let id = StreamId::random();
    let window = CheckpointWindow::new(3, 4096);
    let writer = Writer::signed(Vec::new(), &signing, SigningSchedule::EACH);
    writer.set_id(id).await?;
    let entities = [EntityId::random(), EntityId::random(), EntityId::random(), EntityId::random()];
    for entity in entities {
        writer.insert_deferred(Identity { entity }, window).await?;
    }
    writer.flush_checkpoint().await?;
    writer.flush_checkpoint().await?;
    let mut data = writer.finish().await.unwrap();
    let mut reader = ListReader::signed(&data[..], id, &key, limits()).with_window(window);
    let mut boundary = 0;
    for (i, entity) in entities.into_iter().enumerate() {
        let previous = reader.bytes_read();
        assert_eq!(reader.next().await?.unwrap().get::<Identity>()?.entity, entity);
        assert!(reader.bytes_read() > previous);
        assert_eq!(reader.has_ready(), i < 2);
        if i == 0 {
            // The next header alone must suffice to reject a second write
            // under the strict default. No read of its payload is allowed.
            let end = reader.bytes_read() as usize + 5;
            let mut strict = ListReader::signed(&data[..end], id, &key, limits());
            assert!(matches!(strict.next().await, Err(ankurah_stream::Error::Limit("checkpoint window"))));
        }
        if i == 2 {
            boundary = reader.bytes_read() as usize;
        }
    }
    assert!(reader.next().await?.is_none());
    assert_eq!(reader.bytes_read() as usize, data.len());
    // Strict mode, the write count and the byte threshold are independent.
    assert!(ListReader::signed(&data[..], id, &key, limits()).next().await.is_err());
    for small in [CheckpointWindow::new(2, 4096), CheckpointWindow::new(3, 1)] {
        assert!(ListReader::signed(&data[..], id, &key, limits()).with_window(small).next().await.is_err());
    }
    let mut truncated = ListReader::signed(&data[..boundary - 1], id, &key, limits()).with_window(window);
    assert!(truncated.next().await.is_err());
    assert!(!truncated.has_ready());
    data[boundary - 1] ^= 1;
    let mut corrupt = ListReader::signed(&data[..], id, &key, limits()).with_window(window);
    assert!(corrupt.next().await.is_err());
    assert!(corrupt.next().await.is_err());
    Ok(())
}

#[tokio::test]
async fn crossing_the_byte_window_flushes_before_the_next_input() -> anyhow::Result<()> {
    use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};
    let (sink, source) = tokio::io::duplex(1024);
    let key = SigningKey::from_bytes(&[8; 32]);
    let id = StreamId::random();
    let window = CheckpointWindow::new(16, 4096);
    let writer = Writer::signed(sink.compat_write(), &key, SigningSchedule::EACH);
    let mut reader = ListReader::signed(source.compat(), id, &key.verifying_key(), limits()).with_window(window);
    let send = async {
        writer.set_id(id).await.unwrap();
        for len in [128, 8192] {
            writer.insert_deferred(record::Failure { message: "x".repeat(len) }, window).await.unwrap();
        }
    };
    let receive = async {
        for len in [128, 8192] {
            assert_eq!(reader.next().await.unwrap().unwrap().get::<record::Failure>().unwrap().message.len(), len);
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), async { futures::join!(send, receive) }).await?;
    let (finished, end) = futures::join!(writer.finish(), reader.next());
    finished.unwrap();
    assert!(end?.is_none());
    Ok(())
}
