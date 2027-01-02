mod support;
use ankurah_stream::{Error, Limits, ListReader, Reader, SigningSchedule, StreamId, Writer};
use support::*;

fn writes(data: &[u8]) -> Vec<u8> { frames(data).into_iter().map(|r| data[r.start]).filter(|t| matches!(t, 2 | 3)).collect() }

#[tokio::test]
async fn repeat_requires_the_same_fields_and_reference_encoding() -> Result<(), Box<dyn std::error::Error>> {
    let writer = Writer::new(Vec::new());
    writer.set_id(StreamId::random()).await?;
    let first = writer.insert(Text("a".into())).await?;
    writer.insert(Text("b".repeat(128))).await?;
    writer.insert(Link(first.r())).await?;
    writer.insert(Link(first.r())).await?;
    writer.insert(Link(id(44).into())).await?;
    writer.insert(Link(id(45).into())).await?;
    writer.insert(OptionalLink(None)).await?;
    writer.insert(OptionalLink(Some(first.r()))).await?;
    writer.insert(OptionalLink(None)).await?;
    let bytes = writer.finish().await?;
    assert_eq!(writes(&bytes), [2, 3, 2, 3, 2, 3, 2, 2, 2]);
    let mut reader = ListReader::unsigned(bytes.as_slice(), Limits::default());
    for expected in ["a".to_owned(), "b".repeat(128)] {
        assert_eq!(reader.next().await?.unwrap().get::<Text>()?.0, expected);
    }
    for expected in [first.r::<Text>(), first.r(), id(44).into(), id(45).into()] {
        assert_eq!(reader.next().await?.unwrap().get::<Link>()?.0, expected);
    }
    for expected in [None, Some(first.r::<Text>()), None] {
        assert_eq!(reader.next().await?.unwrap().get::<OptionalLink>()?.0, expected);
    }
    assert!(reader.next().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn compact_lengths_and_layout_state_are_checked_before_publication() -> Result<(), Box<dyn std::error::Error>> {
    let writer = Writer::new(Vec::new());
    writer.set_id(StreamId::random()).await?;
    writer.insert(Text("first".into())).await?;
    writer.insert(Text("xy".into())).await?;
    let bytes = writer.finish().await?;
    let records = frames(&bytes);
    let first = records.iter().find(|r| bytes[r.start] == 2).unwrap();
    let second = records.iter().find(|r| bytes[r.start] == 3).unwrap();
    assert_eq!(&bytes[second.start + 11..second.end], b"\x02xy");
    // A repeat cannot introduce its own layout.
    let mut missing = bytes.clone();
    missing[first.start] = 3;
    let mut reader = ListReader::unsigned(missing.as_slice(), Limits::default());
    assert!(matches!(reader.next().await, Err(Error::Invalid("missing repeat layout"))));
    // Same size, but each mutation makes the new record invalid.
    for invalid in [[1, b'x', b'y'], [3, b'x', b'y'], [0x81, 0, b'y'], [2, 0xff, b'y']] {
        let mut malformed = bytes.clone();
        malformed[second.start + 11..second.end].copy_from_slice(&invalid);
        let mut reader = ListReader::unsigned(malformed.as_slice(), Limits::default());
        assert_eq!(reader.next().await?.unwrap().get::<Text>()?.0, "first");
        assert!(reader.next().await.is_err());
        assert!(matches!(reader.next().await, Err(Error::Failed)));
    }
    Ok(())
}

#[tokio::test]
async fn a_rejected_write_keeps_the_previous_layout_and_signatures_cover_repeats() -> Result<(), Box<dyn std::error::Error>> {
    let signer = key(7);
    let id = StreamId::random();
    let writer =
        Writer::signed(Vec::new(), &signer, SigningSchedule::EACH).with_limits(Limits { frame_bytes: 160, ..Default::default() })?;
    writer.set_id(id).await?;
    writer.insert(Text("first".into())).await?;
    assert!(matches!(writer.insert(Blob(vec![3; 500])).await, Err(Error::Limit(_))));
    writer.insert(Text("second".into())).await?;
    let mut data = writer.finish().await?;
    assert_eq!(writes(&data), [2, 3]);
    let repeat = frames(&data).into_iter().find(|r| data[r.start] == 3).unwrap();
    data[repeat.end - 1] ^= 1;
    let mut reader = ListReader::signed(data.as_slice(), id, &signer.verifying_key(), Limits::default());
    assert_eq!(reader.next().await?.unwrap().get::<Text>()?.0, "first");
    assert!(matches!(reader.next().await, Err(Error::InvalidSignature)));
    Ok(())
}

#[tokio::test]
async fn a_shared_value_is_sent_once_and_all_copies_are_bounded() -> Result<(), Box<dyn std::error::Error>> {
    let writer = Writer::new(Vec::new());
    let payload = "v".repeat(128);
    writer.insert_entry_point((Text("old".into()), Label("middle".into()), Title(payload.clone()))).await?;
    let bytes = writer.finish().await?;
    assert_eq!(bytes.windows(payload.len()).filter(|w| *w == payload.as_bytes()).count(), 1);
    let write = frames(&bytes).into_iter().find(|r| bytes[r.start] == 2).unwrap();
    let expanded = write.len() - 5 + 2 * (payload.len() + 1);
    let limits = Limits { frame_bytes: expanded - 1, ..Default::default() };
    let reader = Reader::unsigned(bytes.as_slice()).with_limits(limits)?;
    assert!(matches!(reader.events().next().await, Err(Error::Limit("frame bytes"))));
    let (graph, _) = Reader::unsigned(bytes.as_slice()).with_limits(Limits { frame_bytes: expanded, ..limits })?.read_all().await?;
    let (Text(a), Label(b), Title(c)) = graph.entry_point()?.get::<(Text, Label, Title)>()?;
    assert_eq!(a, payload);
    assert_eq!(b, payload);
    assert_eq!(c, payload);
    Ok(())
}

#[tokio::test]
async fn an_alias_needs_an_earlier_value_and_a_tuple_clears_the_layout() -> Result<(), Box<dyn std::error::Error>> {
    let writer = Writer::new(Vec::new());
    writer.set_id(StreamId::random()).await?;
    writer.insert(Text("before".into())).await?;
    writer.insert((Text("a".into()), Label("b".into()))).await?;
    writer.insert(Text("after".into())).await?;
    let bytes = writer.finish().await?;
    let records: Vec<_> = frames(&bytes).into_iter().filter(|r| bytes[r.start] == 2).collect();
    assert_eq!(records.len(), 3);

    let mut missing = bytes.clone();
    // Frame header + target + entry flag + count + component header + field index.
    let length = records[1].start + 5 + 5 + 1 + 1 + 3 + 1;
    assert_eq!(missing[length], 2);
    missing[length] = 0;
    let mut reader = ListReader::unsigned(missing.as_slice(), Limits::default());
    assert!(reader.next().await?.is_some());
    assert!(matches!(reader.next().await, Err(Error::Invalid("missing shared value"))));

    let mut stale = bytes;
    stale[records[2].start] = 3;
    let mut reader = ListReader::unsigned(stale.as_slice(), Limits::default());
    assert!(reader.next().await?.is_some());
    assert!(reader.next().await?.is_some());
    assert!(matches!(reader.next().await, Err(Error::Invalid("missing repeat layout"))));
    Ok(())
}

#[tokio::test]
async fn a_fixed_width_repeat_cannot_omit_its_value() -> Result<(), Box<dyn std::error::Error>> {
    let writer = Writer::new(Vec::new());
    writer.set_id(StreamId::random()).await?;
    writer.insert(Flag(true)).await?;
    writer.insert(Flag(false)).await?;
    let mut bytes = writer.finish().await?;
    let repeat = frames(&bytes).into_iter().find(|r| bytes[r.start] == 3).unwrap();
    assert_eq!(repeat.len(), 12);
    bytes[repeat.start + 4] -= 1;
    bytes.remove(repeat.end - 1);
    let mut reader = ListReader::unsigned(bytes.as_slice(), Limits::default());
    assert!(reader.next().await?.is_some());
    assert!(reader.next().await.is_err());
    Ok(())
}
