mod support;
use ankurah_stream::{CheckpointWindow, Error, Limits, ListReader, Reader, StreamId, Writer};
use futures::executor::block_on;
use support::*;

#[test]
fn each_unsigned_write_is_visible_before_finish_without_a_checkpoint() {
    block_on(async {
        let sink = Sink::new();
        let probe = sink.0.clone();
        let writer = Writer::new(sink);
        let id = StreamId::random();
        writer.set_id(id).await.unwrap();
        let entry = writer.insert_entry_point(Text("first".into())).await.unwrap();
        let reference = entry.r::<Text>();
        writer.insert_deferred(Link(reference), CheckpointWindow::new(32, 65536)).await.unwrap();
        let prefix = probe.lock().unwrap().bytes.clone();
        assert_eq!(probe.lock().unwrap().flushes, 1);
        writer.flush_checkpoint().await.unwrap();
        assert_eq!(probe.lock().unwrap().flushes, 2);
        assert!(frames(&prefix).iter().all(|frame| prefix[frame.start] != 128));
        let mut list = ListReader::unsigned(&prefix[..], Limits::default());
        let first = list.next().await.unwrap().unwrap();
        assert_eq!(list.entry_point(), Some(first.identity()));
        assert_eq!(first.get::<Text>().unwrap().0, "first");
        assert_eq!(list.next().await.unwrap().unwrap().get::<Link>().unwrap().0, reference);
        assert_eq!(list.bytes_read(), prefix.len() as u64);
        assert!(matches!(list.next().await, Err(Error::Incomplete)));
        assert!(matches!(list.next().await, Err(Error::Failed)));
        writer.finish().await.unwrap();
        let data = probe.lock().unwrap().bytes.clone();
        assert_eq!(data.len(), prefix.len() + 34);
        let mut source = Source::new(data.clone());
        source.pending_after = Some(prefix.len() - 1);
        let mut list = ListReader::unsigned(source, Limits::default());
        list.next().await.unwrap().unwrap();
        assert!(poll(Box::pin(list.next()).as_mut()).is_pending());
        assert_eq!(list.next().await.unwrap().unwrap().get::<Link>().unwrap().0, reference);
        assert!(list.next().await.unwrap().is_none());
        assert_eq!(list.bytes_read(), data.len() as u64);
        let (graph, rest) = Reader::unsigned(&data[..]).read_all().await.unwrap();
        assert!(rest.is_empty() && graph.completion().is_some() && graph.signatures().is_empty());
        assert!(graph.require_final_signature(&key(1).verifying_key().to_bytes()).is_err());
    });
}

#[test]
fn profile_mismatch_fails_before_publication_and_unsigned_rejects_signatures() {
    block_on(async {
        let signer = key(2);
        let id = StreamId::random();
        let writer = Writer::new(Vec::new());
        writer.set_id(id).await.unwrap();
        writer.insert(Text("item".into())).await.unwrap();
        assert!(writer.sign_now().await.is_err());
        assert!(writer.sign_with(&signer).await.is_err());
        let data = writer.finish().await.unwrap();
        assert!(Reader::new(&data[..]).events().next().await.is_err());
        assert!(ListReader::signed(&data[..], id, &signer.verifying_key(), Limits::default()).next().await.is_err());
        assert!(Reader::unsigned(&data[..]).with_required_signer(&signer.verifying_key()).is_err());
        assert!(Writer::new(Vec::new()).finish_with_signers(&[&signer]).await.is_err());

        let writer = Writer::in_memory(&signer);
        writer.set_id(id).await.unwrap();
        writer.insert(Text("item".into())).await.unwrap();
        let mut signed = writer.finish().await.unwrap();
        assert!(Reader::unsigned(&signed[..]).events().next().await.is_err());
        assert!(ListReader::unsigned(&signed[..], Limits::default()).next().await.is_err());
        signed[..8].copy_from_slice(&data[..8]);
        assert!(Reader::unsigned(&signed[..]).read_all().await.is_err());
        let mut list = ListReader::unsigned(&signed[..], Limits::default());
        assert!(list.next().await.unwrap().is_some());
        assert!(list.next().await.is_err());
    });
}

#[test]
fn frame_limit_includes_the_target_and_entry_flag_before_any_output() {
    block_on(async {
        let sink = Sink::new();
        let probe = sink.0.clone();
        let limits = Limits { frame_bytes: 64, ..Limits::default() };
        let writer = Writer::new(sink).with_limits(limits).unwrap();
        // Anonymous target and entry flag (6), component and field metadata (21), string tag (1).
        let too_big = writer.insert_entry_point(Text("x".repeat(37))).await;
        assert!(matches!(too_big, Err(Error::Limit("frame bytes"))));
        assert!(probe.lock().unwrap().bytes.is_empty());
        writer.insert_entry_point(Text("x".repeat(36))).await.unwrap();
        writer.finish().await.unwrap();
        let bytes = probe.lock().unwrap().bytes.clone();
        let reader = Reader::unsigned(&bytes[..]).with_limits(limits).unwrap();
        let (graph, rest) = reader.read_all().await.unwrap();
        assert!(rest.is_empty());
        assert_eq!(graph.entry_point().unwrap().get::<Text>().unwrap().0, "x".repeat(36));
    });
}

#[test]
fn unsigned_completion_requires_exact_counters_and_a_terminator() {
    block_on(async {
        let limits = Limits { frame_bytes: 24, signatures: 0, total_bytes: 42, ..Limits::default() };
        let mut data = Writer::new(Vec::new()).with_limits(limits).unwrap().finish().await.unwrap();
        assert_eq!(data.len(), 42);
        assert!(Reader::unsigned(&data[..]).with_limits(limits).unwrap().read_all().await.is_ok());
        for cut in 0..data.len() {
            assert!(Reader::unsigned(&data[..cut]).read_all().await.is_err(), "cut at {cut}");
        }
        data[13] ^= 1;
        assert!(Reader::unsigned(&data[..]).read_all().await.is_err());
        data.drain(8..37);
        assert!(Reader::unsigned(&data[..]).read_all().await.is_err());
        let short = Limits { total_bytes: 41, ..limits };
        assert!(Writer::new(Vec::new()).with_limits(short).unwrap().finish().await.is_err());
    });
}

#[test]
fn a_cancelled_large_read_resumes_and_the_next_small_write_still_decodes() {
    block_on(async {
        let id = StreamId::random();
        let writer = Writer::new(Vec::new());
        writer.set_id(id).await.unwrap();
        writer.insert(Blob(vec![42; 512 * 1024])).await.unwrap();
        writer.insert(Blob(vec![7])).await.unwrap();
        let mut source = Source::new(writer.finish().await.unwrap());
        source.chunk = 16 * 1024;
        source.pending_after = Some(300 * 1024);
        let mut list = ListReader::unsigned(source, Limits::default());
        assert!(poll(Box::pin(list.next()).as_mut()).is_pending());
        assert_eq!(list.next().await.unwrap().unwrap().get::<Blob>().unwrap().0, vec![42; 512 * 1024]);
        assert_eq!(list.next().await.unwrap().unwrap().get::<Blob>().unwrap().0, vec![7]);
        assert!(list.next().await.unwrap().is_none());
    });
}

#[test]
fn cancelled_unsigned_flush_poisoning_prevents_successful_finish() {
    block_on(async {
        let sink = Sink::new();
        sink.0.lock().unwrap().pending_flush = true;
        let writer = Writer::new(sink);
        assert!(poll(Box::pin(writer.insert(Text("cut".into()))).as_mut()).is_pending());
        assert!(matches!(writer.finish().await.unwrap_err().error, Error::Failed));
    });
}
