use super::*;
use record::Identity;

async fn sample(schedule: SigningSchedule) -> (StreamId, VerifyingKey, Vec<u8>) {
    let key = SigningKey::from_bytes(&[7; 32]);
    let id = StreamId::random();
    let writer = Writer::new(Vec::new(), &key, schedule);
    writer.set_id(id).await.unwrap();
    writer.insert(Identity { entity: EntityId::random() }).await.unwrap();
    (id, key.verifying_key(), writer.finish().await.unwrap())
}

#[tokio::test]
async fn prefix_requires_expected_key_challenge_and_checkpoint() {
    let (id, key, mut data) = sample(SigningSchedule::EACH).await;
    let other = SigningKey::from_bytes(&[2; 32]).verifying_key();
    assert!(SignedList::new(&data[..], id, &other, limits()).next().await.is_err());
    assert!(SignedList::new(&data[..], StreamId::random(), &key, limits()).next().await.is_err());
    let mut reader = SignedList::new(&data[..], id, &key, limits());
    reader.next().await.unwrap().unwrap().get::<Identity>().unwrap();
    let end = reader.bytes_read() as usize;
    assert!(reader.next().await.unwrap().is_none());
    // Flip a signature byte before the consumer can receive the first record.
    data[end - 1] ^= 1;
    let mut reader = SignedList::new(&data[..], id, &key, limits());
    assert!(reader.next().await.is_err());
    assert!(reader.next().await.is_err());
    let (id, key, data) = sample(SigningSchedule::OnFinish).await;
    assert!(SignedList::new(&data[..], id, &key, limits()).next().await.is_err());
}

#[tokio::test]
async fn truncation_after_release_is_not_success() {
    let (id, key, data) = sample(SigningSchedule::EACH).await;
    let mut reader = SignedList::new(&data[..], id, &key, limits());
    assert!(reader.next().await.unwrap().is_some());
    let end = reader.bytes_read() as usize;
    for len in [end, data.len() - 6, data.len() - 1] {
        let mut reader = SignedList::new(&data[..len], id, &key, limits());
        assert!(reader.next().await.unwrap().is_some());
        assert!(reader.next().await.is_err());
    }
    let mut extra = data;
    extra.push(0);
    let mut incoming = Incoming { reader: SignedList::new(Box::new(futures::io::Cursor::new(extra)), id, &key, limits()) };
    incoming.required().await.unwrap();
    assert!(incoming.finish().await.is_err());
}

#[tokio::test]
async fn a_partial_checkpoint_survives_cancelling_the_read() {
    use tokio::io::AsyncWriteExt as _;
    use tokio_util::compat::TokioAsyncReadCompatExt;
    let (id, key, data) = sample(SigningSchedule::EACH).await;
    let mut reference = SignedList::new(&data[..], id, &key, limits());
    reference.next().await.unwrap().unwrap();
    let cut = reference.bytes_read() as usize - 1;
    let (mut sink, source) = tokio::io::duplex(data.len());
    sink.write_all(&data[..cut]).await.unwrap();
    let mut reader = SignedList::new(source.compat(), id, &key, limits());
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
        let writer = Writer::new(Vec::new(), &key, SigningSchedule::EACH);
        writer.set_id(id).await.unwrap();
        let item = Identity { entity: EntityId::random() };
        if named {
            writer.insert((EntityId::random(), item)).await.unwrap();
        } else {
            let _reserved = writer.reserve().await.unwrap();
            writer.insert(item).await.unwrap();
        }
        let data = writer.finish().await.unwrap();
        assert!(SignedList::new(&data[..], id, &key.verifying_key(), limits()).next().await.is_err());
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
    let writer = Writer::new(sink.compat_write(), &key, SigningSchedule::EACH).with_limits(limits()).unwrap();
    let mut reader = SignedList::new(source.compat(), id, &key.verifying_key(), limits());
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
