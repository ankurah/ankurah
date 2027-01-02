mod support;
use ankurah_stream::{Error, Limits, Reader, SigningSchedule, Writer};
use futures::{executor::block_on, io::Cursor};
use support::*;

#[test]
fn insert_observes_backpressure_and_emits_before_finish() {
    let sink = Sink::new();
    let probe = sink.0.clone();
    probe.lock().unwrap().pending_after = Some(8);
    let stream = Writer::signed(sink, &key(1), SigningSchedule::OnFinish);
    let mut insert = Box::pin(stream.insert_entry_point(Text("entry".into())));
    assert!(poll(insert.as_mut()).is_pending());
    assert_eq!(probe.lock().unwrap().bytes.len(), 8);
    probe.lock().unwrap().pending_after = None;
    let entity = block_on(insert).unwrap();
    assert!(probe.lock().unwrap().bytes.len() > 8);
    let returned = block_on(stream.finish()).unwrap();
    assert_eq!(returned.0.lock().unwrap().flushes, 1);
    assert_eq!(returned.0.lock().unwrap().closes, 0);
    assert!(matches!(block_on(entity.add_components(())), Err(Error::Closed)));
}
#[test]
fn short_writes_and_short_reads_preserve_exact_transcript() {
    block_on(async {
        let sink = Sink::new();
        sink.0.lock().unwrap().chunk = 1;
        let stream = Writer::signed(sink, &key(1), SigningSchedule::OnFinish);
        stream.insert_entry_point(Blob(vec![7; 10000])).await.unwrap();
        let sink = stream.finish().await.unwrap();
        let bytes = sink.0.lock().unwrap().bytes.clone();
        let (graph, _) = Reader::new(Source::new(bytes)).read_all().await.unwrap();
        assert_eq!(graph.entry_point().unwrap().get::<(Blob,)>().unwrap().0 .0.len(), 10000);
    });
}
#[test]
fn canceled_partial_insert_poison_is_observed_by_finish_and_surviving_handles() {
    let sink = Sink::new();
    let probe = sink.0.clone();
    let stream = Writer::signed(sink, &key(1), SigningSchedule::OnFinish);
    let entity = block_on(stream.insert_entry_point(Text("first".into()))).unwrap();
    {
        let mut p = probe.lock().unwrap();
        p.pending_after = Some(p.bytes.len() + 2);
    }
    let mut add = Box::pin(entity.add_components((Flag(true),)));
    assert!(poll(add.as_mut()).is_pending());
    drop(add);
    assert!(matches!(block_on(entity.add_components(())), Err(Error::Failed)));
    let failure = block_on(stream.finish()).unwrap_err();
    assert!(matches!(failure.error, Error::Failed));
    let bytes = failure.sink.0.lock().unwrap().bytes.clone();
    assert!(block_on(Reader::new(Cursor::new(bytes)).read_all()).is_err());
}
#[test]
fn unpolled_insert_and_canceled_lock_waiter_do_not_poison_accepted_operation() {
    let sink = Sink::new();
    let probe = sink.0.clone();
    probe.lock().unwrap().pending_after = Some(9);
    let stream = Writer::signed(sink, &key(1), SigningSchedule::OnFinish);
    drop(stream.insert(Text("never polled".into())));
    let mut first = Box::pin(stream.insert_entry_point(Text("accepted".into())));
    assert!(poll(first.as_mut()).is_pending());
    let mut waiter = Box::pin(stream.insert(Text("waiting".into())));
    assert!(poll(waiter.as_mut()).is_pending());
    drop(waiter);
    probe.lock().unwrap().pending_after = None;
    block_on(first).unwrap();
    block_on(stream.finish()).unwrap();
}
#[test]
fn write_failure_preserves_sink_and_permanently_poisoned_state() {
    block_on(async {
        let sink = Sink::new();
        let probe = sink.0.clone();
        probe.lock().unwrap().fail_after = Some(10);
        let stream = Writer::signed(sink, &key(1), SigningSchedule::OnFinish);
        assert!(matches!(stream.insert_entry_point(Text("partial".into())).await, Err(Error::Io(_))));
        let failure = stream.finish().await.unwrap_err();
        assert!(matches!(failure.error, Error::Failed));
        assert_eq!(failure.sink.0.lock().unwrap().bytes.len(), 10);
    });
}
#[test]
fn flush_failure_returns_sink_even_when_remote_bytes_are_already_complete() {
    block_on(async {
        let sink = Sink::new();
        let probe = sink.0.clone();
        probe.lock().unwrap().fail_flush = true;
        let stream = Writer::signed(sink, &key(1), SigningSchedule::OnFinish);
        let handle = stream.insert_entry_point(()).await.unwrap();
        let failure = stream.finish().await.unwrap_err();
        assert!(matches!(failure.error, Error::Io(_)));
        assert!(matches!(handle.add_components(()).await, Err(Error::Failed)));
        let bytes = failure.sink.0.lock().unwrap().bytes.clone();
        // A local flush failure cannot recall a fully delivered signed stream.
        Reader::new(Cursor::new(bytes)).read_all().await.unwrap();
        assert_eq!(failure.sink.0.lock().unwrap().closes, 0);
    });
}
#[test]
fn finish_seals_synchronously_and_unpolled_cancellation_drops_its_sink() {
    let sink = Sink::new();
    let probe = sink.0.clone();
    let stream = Writer::signed(sink, &key(1), SigningSchedule::OnFinish);
    let handle = block_on(stream.insert_entry_point(())).unwrap();
    let finish = stream.finish();
    assert!(matches!(block_on(handle.add_components(())), Err(Error::Closed)));
    drop(finish);
    assert!(matches!(block_on(handle.add_components(())), Err(Error::Failed)));
    assert_eq!(probe.lock().unwrap().drops, 1);
}
#[test]
fn canceled_finish_during_trailer_or_flush_never_recovers_locally() {
    for during_flush in [false, true] {
        let sink = Sink::new();
        let probe = sink.0.clone();
        let stream = Writer::signed(sink, &key(1), SigningSchedule::OnFinish);
        let handle = block_on(stream.insert_entry_point(())).unwrap();
        {
            let mut p = probe.lock().unwrap();
            if during_flush {
                p.pending_flush = true;
            } else {
                p.pending_after = Some(p.bytes.len() + 3);
            }
        }
        let mut finish = Box::pin(stream.finish());
        assert!(poll(finish.as_mut()).is_pending());
        drop(finish);
        assert!(matches!(block_on(handle.add_components(())), Err(Error::Failed)));
        assert_eq!(probe.lock().unwrap().drops, 1);
        let complete = block_on(Reader::new(Cursor::new(probe.lock().unwrap().bytes.clone())).read_all()).is_ok();
        assert_eq!(complete, during_flush);
    }
}
#[test]
fn dropping_writer_closes_retained_handles() {
    for pending in [false, true] {
        let sink = Sink::new();
        let probe = sink.0.clone();
        let stream = Writer::signed(sink, &key(1), SigningSchedule::OnFinish);
        let handle = block_on(stream.insert_entry_point(())).unwrap();
        let mut update = Box::pin(handle.add_components(()));
        if pending {
            probe.lock().unwrap().pending_after = Some(0);
            assert!(poll(update.as_mut()).is_pending());
        }
        drop(stream);
        assert_eq!(probe.lock().unwrap().drops, usize::from(!pending));
        drop(update);
        assert_eq!(probe.lock().unwrap().drops, 1);
        assert!(matches!(block_on(handle.add_components(())), Err(Error::Closed)));
    }
}
#[test]
fn canceled_reads_resume_at_every_header_and_payload_boundary() {
    let bytes = block_on(async {
        let writer = Writer::in_memory(&key(1));
        writer.insert_entry_point(Text("before".into())).await.unwrap();
        writer.finish().await.unwrap()
    });
    let signature = frames(&bytes).into_iter().find(|r| bytes[r.start] == 128).unwrap();
    for split in (1..signature.start).chain([signature.start + 2, signature.end - 1]) {
        let mut source = Source::new(bytes.clone());
        source.pending_after = Some(split);
        let reader = Reader::new(source)
            .with_required_signer(&key(1).verifying_key())
            .unwrap()
            .with_limits(Limits { signatures: 1, total_bytes: bytes.len() as u64, ..Limits::default() })
            .unwrap();
        let other = reader.clone();
        assert!(poll(std::pin::pin!(reader.events().next())).is_pending(), "split {split}");
        block_on(async {
            assert!(matches!(other.events().next().await.unwrap(), Some(ankurah_stream::Event::Write { .. })));
            assert!(matches!(reader.events().next().await.unwrap(), Some(ankurah_stream::Event::Signature(_))));
            assert!(matches!(other.events().next().await.unwrap(), Some(ankurah_stream::Event::Complete(_))));
            assert!(reader.events().next().await.unwrap().is_none());
        });
    }
}
#[test]
fn operation_and_whole_stream_limits_fail_before_emission() {
    block_on(async {
        let sink = Sink::new();
        let probe = sink.0.clone();
        let stream = Writer::signed(sink, &key(1), SigningSchedule::OnFinish)
            .with_limits(Limits { frame_bytes: 160, total_bytes: 1000, ..Limits::default() })
            .unwrap();
        assert!(matches!(stream.insert_entry_point(Blob(vec![0; 1024])).await, Err(Error::Limit(_))));
        assert!(probe.lock().unwrap().bytes.is_empty());
        stream.insert_entry_point(Text("small".into())).await.unwrap();
        stream.finish().await.unwrap();
    });
}
#[test]
fn completion_failure_before_output_returns_original_resource() {
    let stream = Writer::in_memory(&key(1)).with_limits(Limits { signatures: 0, ..Limits::default() }).unwrap();
    let failure = block_on(stream.finish()).unwrap_err();
    assert!(matches!(failure.error, Error::Limit("signatures")));
    assert!(failure.sink.is_empty());
}

#[test]
fn borrowed_sink_returns_its_borrow_while_handles_remain_alive() {
    block_on(async {
        let mut buffer = Vec::new();
        let stream = Writer::signed(&mut buffer, &key(1), SigningSchedule::OnFinish);
        let handle = stream.insert_entry_point(()).await.unwrap();
        let returned = stream.finish().await.unwrap();
        returned.push(17);
        assert!(matches!(handle.add_components(()).await, Err(Error::Closed)));
        assert_eq!(returned.last(), Some(&17));
    });
}

#[test]
fn canceled_finish_releases_its_sink_after_an_inflight_add_unlocks() {
    for complete_add in [false, true] {
        for poll_finish in [false, true] {
            let sink = Sink::new();
            let probe = sink.0.clone();
            let stream = Writer::signed(sink, &key(1), SigningSchedule::OnFinish);
            let entity = block_on(stream.insert_entry_point(())).unwrap();
            {
                let mut state = probe.lock().unwrap();
                state.pending_after = Some(state.bytes.len() + 2);
            }
            let mut add = Box::pin(entity.add_components((Text("pending".into()),)));
            assert!(poll(add.as_mut()).is_pending());
            let mut finish = Box::pin(stream.finish());
            if poll_finish {
                assert!(poll(finish.as_mut()).is_pending());
            }
            drop(finish);
            assert_eq!(probe.lock().unwrap().drops, 0, "the accepted write still owns the sink");
            if complete_add {
                probe.lock().unwrap().pending_after = None;
                block_on(add).unwrap();
            } else {
                drop(add);
            }
            assert_eq!(probe.lock().unwrap().drops, 1, "surviving entity handles must not retain a canceled sink");
            assert!(matches!(block_on(entity.add_components(())), Err(Error::Failed)));
        }
    }
}

#[test]
fn exhausted_write_budget_rejects_the_next_header_before_reading_its_body() {
    block_on(async {
        let writer = Writer::in_memory(&key(1));
        writer.insert(()).await.unwrap();
        writer.insert(()).await.unwrap();
        let bytes = writer.finish().await.unwrap();
        let second = frames(&bytes).into_iter().filter(|r| bytes[r.start] == 2).nth(1).unwrap();
        let reader = Reader::new(&bytes[..second.start + 5]).with_limits(Limits { entities: 1, ..Limits::default() }).unwrap();
        assert!(matches!(reader.read_all().await, Err(Error::Limit("entities"))));
    });
}
