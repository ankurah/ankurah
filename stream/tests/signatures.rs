mod support;
use ankurah_stream::{Error, Event, Limits, Reader, SigningSchedule, StreamId, Writer};
use futures::{executor::block_on, io::Cursor};
use support::*;

async fn example() -> Vec<u8> {
    let stream = Writer::in_memory(&key(2));
    stream.insert_entry_point(Text("entry".into())).await.unwrap();
    stream.sign_with(&key(1)).await.unwrap();
    stream.insert(Text("later".into())).await.unwrap();
    stream.finish().await.unwrap()
}
#[test]
fn required_signer_releases_only_covered_events_in_wire_order() {
    block_on(async {
        let bytes = example().await;
        let reader = Reader::new(bytes.as_slice()).with_required_signer(&key(1).verifying_key()).unwrap();
        assert!(matches!(reader.events().next().await.unwrap(), Some(Event::Write { entry_point: true, .. })));
        assert!(matches!(reader.events().next().await.unwrap(), Some(Event::Signature(s)) if !s.boundary().finality));
        assert!(matches!(reader.events().next().await, Err(Error::MissingSignature)));
        assert!(!reader.is_complete());
        assert!(matches!(reader.events().next().await, Err(Error::Failed)));

        // The second signer covers both inserts at the end, even before the terminator arrives.
        let reader = Reader::new(&bytes[..bytes.len() - 5]).with_required_signer(&key(2).verifying_key()).unwrap();
        assert!(matches!(reader.events().next().await.unwrap(), Some(Event::Write { entry_point: true, .. })));
        assert!(matches!(reader.events().next().await.unwrap(), Some(Event::Signature(s)) if !s.boundary().finality));
        assert!(matches!(reader.events().next().await.unwrap(), Some(Event::Write { entry_point: false, .. })));
        assert!(matches!(reader.events().next().await.unwrap(), Some(Event::Signature(s)) if s.boundary().finality));
        assert!(matches!(reader.events().next().await, Err(Error::Incomplete)));
    });
}

#[test]
fn a_checkpoint_can_cover_all_data_even_if_a_different_key_finishes() {
    block_on(async {
        let writer = Writer::in_memory(&key(2));
        writer.insert_entry_point(Text("entry".into())).await.unwrap();
        writer.sign_with(&key(1)).await.unwrap();
        let bytes = writer.finish().await.unwrap();
        let reader = Reader::new(bytes.as_slice()).with_required_signer(&key(1).verifying_key()).unwrap();
        let (graph, _) = reader.read_all().await.unwrap();
        let (Text(name),) = graph.entry_point().unwrap().get::<(Text,)>().unwrap();
        assert_eq!(name, "entry");
        let reader = Reader::new(bytes.as_slice()).with_required_signer(&key(3).verifying_key()).unwrap();
        assert!(matches!(reader.events().next().await, Err(Error::MissingSignature)));
    });
}

#[test]
fn canceled_or_invalid_checkpoint_cannot_release_buffered_data() {
    block_on(async {
        let mut bytes = example().await;
        let checkpoint = frames(&bytes).into_iter().find(|r| bytes[r.start] == 128).unwrap();
        let mut source = Source::new(bytes.clone());
        source.pending_after = Some(checkpoint.start);
        let reader = Reader::new(source).with_required_signer(&key(1).verifying_key()).unwrap();
        assert!(poll(std::pin::pin!(reader.events().next())).is_pending());
        assert!(matches!(reader.events().next().await.unwrap(), Some(Event::Write { entry_point: true, .. })));
        assert!(matches!(reader.events().next().await.unwrap(), Some(Event::Signature(_))));

        bytes[checkpoint.end - 1] ^= 1;
        let reader = Reader::new(bytes.as_slice()).with_required_signer(&key(1).verifying_key()).unwrap();
        assert!(matches!(reader.events().next().await, Err(Error::InvalidSignature)));
        assert!(matches!(reader.events().next().await, Err(Error::Failed)));
    });
}

#[test]
#[should_panic(expected = "signing interval must be positive")]
fn zero_signing_interval_is_invalid() { Writer::new(Vec::new(), &key(1), SigningSchedule::Every(0)); }

#[test]
fn scheduled_checkpoints_count_successful_updates_since_the_last_signature() {
    block_on(async {
        let sink = Sink::new();
        let probe = sink.0.clone();
        let writer = Writer::new(sink, &key(1), SigningSchedule::Every(2));
        writer.set_id(StreamId::random()).await.unwrap();
        let entity = writer.insert(Text("first".into())).await.unwrap();
        assert_eq!(probe.lock().unwrap().flushes, 0);
        writer.sign_now().await.unwrap();
        assert!(entity.add_components((Text("again".into()), Text("twice".into()))).await.is_err());
        entity.add_components(Link(entity.r())).await.unwrap();
        assert_eq!(probe.lock().unwrap().flushes, 1);
        writer.set_entry_point(&entity).await.unwrap();
        assert_eq!(probe.lock().unwrap().flushes, 2);
        let sink = writer.finish().await.unwrap();
        let bytes = sink.0.lock().unwrap().bytes.clone();
        let (graph, _) = Reader::new(bytes.as_slice()).read_all().await.unwrap();
        assert_eq!(graph.signatures().len(), 3);
        assert!(graph.signatures()[2].boundary().finality);
    });
}

#[test]
fn scheduled_signature_limits_are_checked_before_writing_the_update() {
    block_on(async {
        let sink = Sink::new();
        let probe = sink.0.clone();
        let limits = Limits { frame_bytes: 145, ..Limits::default() };
        let writer = Writer::new(sink, &key(1), SigningSchedule::Every(1)).with_limits(limits).unwrap();
        assert!(matches!(writer.insert_entry_point(()).await, Err(Error::Limit("frame bytes"))));
        assert!(probe.lock().unwrap().bytes.is_empty());
    });
}

#[test]
fn optional_id_is_first_and_covered_by_every_signature() {
    block_on(async {
        let id = StreamId::random();
        let stream = Writer::in_memory(&key(2));
        stream.set_id(id).await.unwrap();
        assert!(matches!(stream.set_id(id).await, Err(Error::Invalid(_))));
        stream.sign_with(&key(1)).await.unwrap();
        stream.insert_entry_point(()).await.unwrap();
        let mut bytes = stream.finish().await.unwrap();
        let first = frames(&bytes)[0].clone();
        assert_eq!(first.len(), 33);
        assert_eq!(&bytes[first.start + 5..first.end], id.to_bytes());
        let reader = Reader::new(Source::new(bytes.clone()));
        assert!(matches!(reader.events().next().await.unwrap(), Some(Event::StreamId(found)) if found == id));
        assert!(matches!(reader.events().next().await.unwrap(), Some(Event::Signature(sig)) if sig.boundary().records == 1));
        while reader.events().next().await.unwrap().is_some() {}

        let mut duplicate = bytes.clone();
        duplicate.splice(first.end..first.end, bytes[first.clone()].iter().copied());
        assert!(matches!(Reader::new(duplicate.as_slice()).read_all().await, Err(Error::Invalid("stream ID must be first"))));
        bytes[first.end - 1] ^= 1;
        let reader = Reader::new(bytes.as_slice());
        reader.events().next().await.unwrap();
        assert!(matches!(reader.events().next().await, Err(Error::InvalidSignature)));
        bytes[first.start + 4] = 27;
        assert!(matches!(Reader::new(bytes.as_slice()).events().next().await, Err(Error::Invalid("stream ID width"))));
    });
}

#[test]
fn id_cannot_follow_even_an_empty_checkpoint() {
    block_on(async {
        let stream = Writer::in_memory(&key(2));
        stream.sign_with(&key(1)).await.unwrap();
        assert!(matches!(stream.set_id(StreamId::random()).await, Err(Error::Invalid(_))));
        stream.insert_entry_point(()).await.unwrap();
        let mut bytes = stream.finish().await.unwrap();
        let first = frames(&bytes)[0].clone();
        assert_eq!(bytes[first.start], 128);
        let mut late = vec![6, 0, 0, 0, 28];
        late.extend_from_slice(&StreamId::random().to_bytes());
        bytes.splice(first.end..first.end, late);
        assert!(matches!(Reader::new(bytes.as_slice()).read_all().await, Err(Error::Invalid("stream ID must be first"))));
    });
}

#[test]
fn signer_coverage_remains_at_its_own_boundary() {
    block_on(async {
        let bytes = example().await;
        let (graph, _) = Reader::new(Source::new(bytes)).read_all().await.unwrap();
        let signatures = graph.signatures();
        assert_eq!(signatures.len(), 2);
        assert!(!signatures[0].boundary().finality);
        assert!(signatures[1].boundary().finality);
        assert!(signatures[0].boundary().records < signatures[1].boundary().records);
        assert!(matches!(graph.require_final_signature(&key(1).verifying_key().to_bytes()), Err(Error::MissingFinalSignature)));
        graph.require_final_signature(&key(2).verifying_key().to_bytes()).unwrap();
    });
}
#[test]
fn final_signers_are_independent_and_policy_counts_actual_endorsements() {
    block_on(async {
        let a = key(1);
        let b = key(2);
        let stream = Writer::in_memory(&a);
        stream.insert_entry_point(Text("entry".into())).await.unwrap();
        let bytes = stream.finish_with_signers(&[&b]).await.unwrap();
        let (graph, _) = Reader::new(Cursor::new(bytes.clone())).read_all().await.unwrap();
        graph.require_final_signature(&a.verifying_key().to_bytes()).unwrap();
        graph.require_final_signature(&b.verifying_key().to_bytes()).unwrap();
        assert_eq!(graph.signatures()[0].boundary(), graph.signatures()[1].boundary());
        let signature = frames(&bytes).into_iter().find(|r| bytes[r.start] == 128).unwrap();
        let mut removed = bytes.clone();
        removed.drain(signature);
        let (graph, _) = Reader::new(Cursor::new(removed)).read_all().await.unwrap();
        assert!(graph.require_final_signature(&a.verifying_key().to_bytes()).is_err());
        graph.require_final_signature(&b.verifying_key().to_bytes()).unwrap();
        let mut duplicate = bytes.clone();
        let signatures: Vec<_> = frames(&bytes).into_iter().filter(|r| bytes[r.start] == 128).collect();
        duplicate.splice(signatures[1].clone(), bytes[signatures[0].clone()].to_vec());
        assert!(Reader::new(Cursor::new(duplicate)).read_all().await.is_err());
    });
}
#[test]
fn checkpoints_are_available_incrementally_but_never_complete_a_prefix() {
    block_on(async {
        let bytes = example().await;
        let prefix = frames(&bytes).into_iter().find(|r| bytes[r.start] == 128).unwrap().end;
        let reader = Reader::new(Cursor::new(bytes[..prefix].to_vec()));
        assert!(matches!(reader.events().next().await.unwrap(), Some(Event::Write { .. })));
        match reader.events().next().await.unwrap() {
            Some(Event::Signature(signature)) => assert!(!signature.boundary().finality),
            _ => panic!("checkpoint missing"),
        }
        assert!(!reader.is_complete());
        assert!(matches!(reader.events().next().await, Err(Error::Incomplete)));
        assert!(matches!(reader.events().next().await, Err(Error::Failed)));
    });
}
#[test]
fn every_truncation_is_incomplete_and_terminator_is_required() {
    block_on(async {
        let bytes = example().await;
        for end in 0..bytes.len() {
            assert!(Reader::new(Cursor::new(bytes[..end].to_vec())).read_all().await.is_err(), "accepted truncation at {end}");
        }
        let reader = Reader::new(Cursor::new(bytes[..bytes.len() - 5].to_vec()));
        let mut final_seen = false;
        loop {
            match reader.events().next().await {
                Ok(Some(Event::Signature(signature))) => {
                    final_seen |= signature.boundary().finality;
                }
                Ok(Some(Event::Complete(_))) | Ok(None) => panic!("missing terminator completed"),
                Ok(Some(_)) => {}
                Err(Error::Incomplete) => break,
                Err(other) => panic!("unexpected failure {other}"),
            }
        }
        assert!(final_seen);
        assert!(!reader.is_complete());
    });
}
#[test]
fn exact_content_dictionary_framing_and_signature_claims_are_authenticated() {
    block_on(async {
        let bytes = example().await;
        let records = frames(&bytes);
        let dictionary = records.iter().find(|r| bytes[r.start] == 1).unwrap();
        let insertion = records.iter().find(|r| bytes[r.start] == 2).unwrap();
        let signature = records.iter().rev().find(|r| bytes[r.start] == 128).unwrap();
        // Dictionary content, scalar bytes, signer key, finality, count, length,
        // digest, and signature bytes all participate in verification.
        let offsets = [
            dictionary.start + 5,
            insertion.end - 1,
            signature.start + 6,
            signature.start + 38,
            signature.start + 39,
            signature.start + 47,
            signature.start + 55,
            signature.end - 1,
        ];
        for offset in offsets {
            let mut altered = bytes.clone();
            altered[offset] ^= 1;
            assert!(Reader::new(Cursor::new(altered)).read_all().await.is_err(), "accepted tamper at {offset}");
        }
        let mut version = bytes.clone();
        version[7] = 2;
        assert!(Reader::new(Cursor::new(version)).read_all().await.is_err());
    });
}
#[test]
fn content_cannot_follow_the_ending_and_reserved_tags_are_not_ignored() {
    block_on(async {
        let bytes = example().await;
        let records = frames(&bytes);
        let ending = records.iter().find(|r| bytes[r.start] == 4).unwrap();
        let insertion = records.iter().find(|r| bytes[r.start] == 2).unwrap();
        let mut extended = bytes.clone();
        extended.splice(ending.end..ending.end, bytes[insertion.clone()].to_vec());
        assert!(Reader::new(Cursor::new(extended)).read_all().await.is_err());
        let mut unknown = bytes.clone();
        unknown[8] = 64;
        assert!(Reader::new(Cursor::new(unknown)).read_all().await.is_err());
        let mut nonempty_terminator = bytes.clone();
        let end = nonempty_terminator.len();
        nonempty_terminator[end - 1] = 1;
        nonempty_terminator.push(0);
        assert!(Reader::new(Cursor::new(nonempty_terminator)).read_all().await.is_err());
    });
}
#[test]
fn untrusted_frame_lengths_and_total_work_have_independent_limits() {
    block_on(async {
        let bytes = example().await;
        let mut huge = bytes[..13].to_vec();
        huge[9..13].copy_from_slice(&u32::MAX.to_be_bytes());
        assert!(matches!(Reader::new(Cursor::new(huge)).read_all().await, Err(Error::Limit("frame bytes"))));
        for limits in [
            Limits { total_bytes: 20, ..Limits::default() },
            Limits { definitions: 1, ..Limits::default() },
            Limits { entities: 1, ..Limits::default() },
            Limits { components: 1, ..Limits::default() },
            Limits { properties: 1, ..Limits::default() },
            Limits { signatures: 1, ..Limits::default() },
        ] {
            assert!(matches!(Reader::new(Cursor::new(bytes.clone())).with_limits(limits).unwrap().read_all().await, Err(Error::Limit(_))));
        }
    });
}
#[test]
fn duplicate_checkpoints_and_duplicate_final_signers_are_rejected() {
    block_on(async {
        let stream = Writer::in_memory(&key(1));
        stream.insert_entry_point(()).await.unwrap();
        stream.sign_now().await.unwrap();
        assert!(matches!(stream.sign_now().await, Err(Error::Invalid(_))));
        let failed = stream.finish_with_signers(&[&key(1)]).await.unwrap_err();
        assert!(matches!(failed.error, Error::Invalid("duplicate final signer")));
        assert!(!failed.sink.is_empty());
    });
}

#[test]
fn header_only_checkpoint_and_interleaved_signers_keep_exact_coverage() {
    block_on(async {
        let stream = Writer::in_memory(&key(2));
        stream.sign_with(&key(1)).await.unwrap();
        let entity = stream.insert_entry_point(Text("first".into())).await.unwrap();
        stream.sign_now().await.unwrap();
        entity.add_components((Flag(true),)).await.unwrap();
        stream.sign_with(&key(1)).await.unwrap();
        let bytes = stream.finish().await.unwrap();
        let (graph, _) = Reader::new(Cursor::new(bytes)).read_all().await.unwrap();
        assert_eq!(graph.signatures().len(), 4);
        assert_eq!(graph.signatures()[0].boundary().records, 0);
        assert_eq!(graph.signatures()[0].boundary().bytes, 8);
        assert!(graph.signatures().windows(2).all(|pair| pair[0].boundary().records < pair[1].boundary().records));
    });
}

#[test]
fn version_one_bytes_match_independently_constructed_sha256_and_openssl_signature() {
    block_on(async {
        // Independently assembled framing + Python hashlib SHA-256 + OpenSSL 3
        // Ed25519, using the fixed test seed [1; 32]. This pins the protocol rather
        // than merely round-tripping our encoder through our own decoder.
        let hex = concat!(
            "414e4b454e560001020000000a0000000000010000000004000000180000000000000001000000000000000000000000",
            "000000008000000092018a88e3dd7409f195fd52db2d3cba5d72ca6709bf1d94121bf3748801b40f6f5c010000000000",
            "000002000000000000003411ab487bb51f397c4fb89b36ece9e5bf03cecad2f47c36ddc76543f18abc583c7eb50918b6",
            "bcd4c733860e33db015b9fcbadda1dea16b0dffb3b59c0204b09162bae099330ae54b4f7d7337508ba21a678b76f337d",
            "69b637e2d844ec65a5cc0eff00000000",
        );
        let expected: Vec<u8> = (0..hex.len()).step_by(2).map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap()).collect();
        let (graph, _) = Reader::new(Cursor::new(expected.clone())).read_all().await.unwrap();
        graph.require_final_signature(&key(1).verifying_key().to_bytes()).unwrap();
        let stream = Writer::in_memory(&key(1));
        stream.insert_entry_point(()).await.unwrap();
        assert_eq!(stream.finish().await.unwrap(), expected);
    });
}

#[tokio::test]
async fn signature_budget_always_leaves_room_to_finish() -> Result<(), Box<dyn std::error::Error>> {
    let limits = Limits { signatures: 2, ..Limits::default() };
    let writer = Writer::new(Vec::new(), &key(1), SigningSchedule::Every(1)).with_limits(limits)?;
    let entry = writer.insert_entry_point(Text("accepted".into())).await?;
    assert!(matches!(entry.add_components(Text("over budget".into())).await, Err(Error::Limit("signatures"))));
    assert!(matches!(writer.sign_with(&key(2)).await, Err(Error::Limit("signatures"))));
    let bytes = writer.finish().await?;
    let (graph, _) = Reader::new(bytes.as_slice()).with_limits(limits)?.read_all().await?;
    assert_eq!(graph.signatures().len(), 2);
    let (Text(value),) = graph.entry_point()?.get::<(Text,)>()?;
    assert_eq!(value, "accepted");
    Ok(())
}

#[tokio::test]
async fn exact_byte_budget_accepts_the_trailer_and_rejects_even_one_extra_write() -> Result<(), Box<dyn std::error::Error>> {
    let writer = Writer::in_memory(&key(1));
    writer.insert_entry_point(()).await?;
    let expected = writer.finish().await?;
    let limits = Limits { total_bytes: expected.len() as u64, ..Limits::default() };
    let writer = Writer::in_memory(&key(1)).with_limits(limits)?;
    writer.insert_entry_point(()).await?;
    assert!(matches!(writer.insert(()).await, Err(Error::Limit("total bytes"))));
    assert!(matches!(writer.sign_now().await, Err(Error::Limit("total bytes"))));
    assert_eq!(writer.finish().await?, expected);
    Ok(())
}
