//! Ordered virtual byte streams over one WebSocket. Credit counts consumed
//! bytes, independently of stream records or WebSocket frame boundaries.
//! A stalled reader exhausts its own window without blocking peer dispatch.
use ankurah_core::connector::{ConnectionId, PeerStream, PeerStreams, SendError, StreamId};
use futures::io::{AsyncRead, AsyncWrite};
use std::{
    collections::{HashMap, VecDeque},
    io::{self, ErrorKind, Result},
    pin::Pin,
    sync::{Arc, Mutex},
    task::{ready, Context, Poll, Waker},
};

const PREFIX: &[u8] = b"AKS";
const HEADER: usize = 12; // magic, opcode, big-endian stream ID
const FRAME: usize = 64 * 1024;
// Cover a 1 MiB snapshot plus its framing with room for the next write.
// Windows are limits, not up-front allocations.
const WINDOW: usize = 2 * 1024 * 1024;
const CREDIT_BYTES: usize = FRAME;
// Per registration, across both initiators. Reserve room for the first
// frame on OPEN and charge larger buffers as they actually grow. Untrusted
// idle opens therefore cannot spawn tasks without spending any budget.
const RECEIVE_BUDGET: usize = 256 * 1024 * 1024;
const OPEN: u8 = 0;
const DATA: u8 = 1;
const CREDIT: u8 = 2;
const FIN: u8 = 3;
const RESET: u8 = 4;
const HELLO: u8 = 5;
const HELLO_TRUSTED: u8 = 6;

/// Local policy, fixed for the registration. A peer can always require
/// signing. It cannot disable our requirement by changing its own HELLO.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StreamPolicy {
    #[default]
    RequireSignatures,
    TrustTransport,
}

/// Send this offer immediately after the server Presence, before the
/// client is known. Move it into the mux once the client is admitted.
pub struct ServerHello {
    policy: StreamPolicy,
    challenge: StreamId,
}

impl ServerHello {
    pub fn new(policy: StreamPolicy) -> Self { Self { policy, challenge: StreamId::random() } }

    pub fn frame(&self) -> Vec<u8> { frame(self.policy.opcode(), 0, &self.challenge.to_bytes()) }

    pub fn into_mux(self, send: impl Fn(Vec<u8>) -> Result<()> + Send + Sync + 'static) -> Mux {
        Mux::build(false, self.policy, Some(self.challenge), send)
    }
}

impl StreamPolicy {
    fn opcode(self) -> u8 {
        match self {
            Self::RequireSignatures => HELLO,
            Self::TrustTransport => HELLO_TRUSTED,
        }
    }
}

#[derive(Default)]
struct State {
    input: VecDeque<u8>,
    // Bytes already read locally but not yet returned to the sender.
    consumed: usize,
    // Outgoing bytes for which we have not yet received credit.
    outstanding: usize,
    remote_finished: bool,
    reader: Option<Waker>,
    writer: Option<Waker>,
    halves: u8,
}
impl State {
    fn charge(&self) -> usize { self.input.capacity().max(FRAME) }
}

impl Drop for State {
    fn drop(&mut self) {
        if let Some(w) = self.reader.take() {
            w.wake()
        }
        if let Some(w) = self.writer.take() {
            w.wake()
        }
    }
}

struct Table {
    next: u64,
    expected: u64,
    streams: HashMap<u64, State>,
    reserved: usize,
    closed: bool,
    advertised: bool,
    unsigned: bool,
    challenge: Option<futures::channel::oneshot::Sender<StreamId>>,
    remote: Option<StreamId>,
}

impl Table {
    fn room(&self) -> bool { self.reserved <= RECEIVE_BUDGET - FRAME }

    fn remove(&mut self, id: u64) -> Option<State> {
        let state = self.streams.remove(&id)?;
        self.reserved -= state.charge();
        Some(state)
    }
}

#[derive(Clone)]
pub struct Mux {
    shutdown: Arc<Mutex<Option<futures::channel::oneshot::Sender<()>>>>,
    stopped: futures::future::Shared<futures::channel::oneshot::Receiver<()>>,
    id: ConnectionId,
    local: StreamId,
    policy: StreamPolicy,
    ready: futures::future::Shared<futures::channel::oneshot::Receiver<StreamId>>,
    table: Arc<Mutex<Table>>,
    send: Arc<dyn Fn(Vec<u8>) -> Result<()> + Send + Sync>,
}

fn invalid() -> io::Error { ErrorKind::InvalidData.into() }
fn closed() -> io::Error { ErrorKind::ConnectionReset.into() }

fn frame(op: u8, id: u64, payload: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(HEADER + payload.len());
    frame.extend_from_slice(PREFIX);
    frame.push(op);
    frame.extend_from_slice(&id.to_be_bytes());
    frame.extend_from_slice(payload);
    frame
}

impl Mux {
    /// The emitter must enqueue in order and never re-enter the mux.
    pub fn new(client: bool, send: impl Fn(Vec<u8>) -> Result<()> + Send + Sync + 'static) -> Self {
        Self::with_policy(client, StreamPolicy::default(), send)
    }

    /// Configure before the first HELLO. The emitter has the same ordering
    /// and non-reentrancy requirements as [Self::new].
    pub fn with_policy(client: bool, policy: StreamPolicy, send: impl Fn(Vec<u8>) -> Result<()> + Send + Sync + 'static) -> Self {
        Self::build(client, policy, None, send)
    }

    fn build(
        client: bool,
        policy: StreamPolicy,
        advertised: Option<StreamId>,
        send: impl Fn(Vec<u8>) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        let (challenge, ready) = futures::channel::oneshot::channel();
        let table = Table {
            advertised: advertised.is_some(),
            unsigned: false,
            challenge: Some(challenge),
            remote: None,
            next: u64::from(client),
            expected: u64::from(!client),
            streams: HashMap::new(),
            reserved: 0,
            closed: false,
        };
        use futures::FutureExt;
        let (shutdown, stopped) = futures::channel::oneshot::channel();
        Self {
            shutdown: Arc::new(Mutex::new(Some(shutdown))),
            stopped: stopped.shared(),
            id: ConnectionId::new(),
            local: advertised.unwrap_or_else(StreamId::random),
            policy,
            ready: ready.shared(),
            table: Arc::new(Mutex::new(table)),
            send: Arc::new(send),
        }
    }

    pub fn stopped(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let stopped = self.stopped.clone();
        async move {
            let _ = stopped.await;
        }
    }

    pub fn close(&self) {
        if let Some(tx) = self.shutdown.lock().unwrap().take() {
            let _ = tx.send(());
        }
        let mut table = self.table.lock().unwrap();
        table.closed = true;
        table.reserved = 0;
        let streams = std::mem::take(&mut table.streams);
        let pending = table.challenge.take();
        drop(table);
        drop(pending);
        drop(streams);
    }

    fn emit(&self, op: u8, id: u64, payload: &[u8]) -> Result<()> { (self.send)(frame(op, id, payload)) }

    // Clients and peers without an early offer advertise at first use.
    fn advertise(&self, table: &mut Table) -> Result<()> {
        if table.closed {
            return Err(closed());
        }
        if !table.advertised {
            self.emit(self.policy.opcode(), 0, &self.local.to_bytes())?;
            table.advertised = true;
        }
        Ok(())
    }

    fn attach(&self, table: &mut Table, id: u64, remote: StreamId) -> PeerStream {
        let (reader, writer) = self.halves(table, id);
        let stream = PeerStream::new(reader, writer);
        if table.unsigned {
            stream.trust_transport()
        } else {
            stream.numbered(self.local, remote, id)
        }
    }

    fn halves(&self, table: &mut Table, id: u64) -> (Half, Writer) {
        debug_assert!(table.room() && !table.streams.contains_key(&id));
        table.reserved += FRAME;
        table.streams.entry(id).or_default().halves = 2;
        let half = || Half { mux: self.clone(), id, finished: false };
        (half(), Writer { half: half(), buffer: Vec::new() })
    }

    pub fn is_frame(bytes: &[u8]) -> bool { bytes.starts_with(PREFIX) }

    /// Called only after registration. The caller dispatches a newly opened
    /// stream in its own task. A framing error ends the connection.
    pub fn receive(&self, bytes: &[u8]) -> Result<Option<PeerStream>> {
        if bytes.len() < HEADER || !Self::is_frame(bytes) {
            return Err(invalid());
        }
        let op = bytes[3];
        let id = u64::from_be_bytes(bytes[4..HEADER].try_into().unwrap());
        let payload = &bytes[HEADER..];
        if matches!(op, HELLO | HELLO_TRUSTED) {
            let remote = StreamId::from_bytes(payload.try_into().map_err(|_| invalid())?);
            let mut table = self.table.lock().unwrap();
            if id != 0 || remote == self.local || table.remote.is_some() {
                return Err(invalid());
            }
            self.advertise(&mut table)?;
            let sender = table.challenge.take().ok_or_else(closed)?;
            table.unsigned = self.policy == StreamPolicy::TrustTransport && op == HELLO_TRUSTED;
            table.remote = Some(remote);
            drop(table);
            sender.send(remote).map_err(|_| closed())?;
            return Ok(None);
        }
        if op > RESET || (op == DATA) == payload.is_empty() || payload.len() > FRAME {
            return Err(invalid());
        }
        let mut table = self.table.lock().unwrap();
        if table.closed {
            return Err(closed());
        }
        if op == OPEN {
            let remote = table.remote.ok_or_else(invalid)?;
            if id != table.expected {
                return Err(invalid());
            }
            table.expected = id.checked_add(2).ok_or_else(invalid)?;
            if !table.room() {
                self.emit(RESET, id, &[])?;
                return Ok(None);
            }
            return Ok(Some(self.attach(&mut table, id, remote)));
        }
        let Table { streams, reserved, .. } = &mut *table;
        let Some(state) = streams.get_mut(&id) else {
            // Late data or credits can cross a local RESET.
            let next = if id % 2 == table.next % 2 { table.next } else { table.expected };
            return if id < next { Ok(None) } else { Err(invalid()) };
        };
        let wake = match op {
            DATA if !state.remote_finished && state.input.len() + state.consumed + payload.len() <= WINDOW => {
                let old = state.charge();
                state.input.extend(payload);
                *reserved += state.charge() - old;
                if *reserved > RECEIVE_BUDGET {
                    let removed = table.remove(id);
                    let reset = self.emit(RESET, id, &[]);
                    drop(table);
                    drop(removed);
                    return reset.map(|_| None);
                }
                state.reader.take()
            }
            CREDIT if state.outstanding >= CREDIT_BYTES => {
                state.outstanding -= CREDIT_BYTES;
                state.writer.take()
            }
            FIN if !state.remote_finished => {
                state.remote_finished = true;
                state.reader.take()
            }
            RESET => {
                let removed = table.remove(id);
                drop(table);
                drop(removed);
                return Ok(None);
            }
            _ => return Err(invalid()),
        };
        drop(table);
        if let Some(w) = wake {
            w.wake();
        }
        Ok(None)
    }
}

#[async_trait::async_trait]
impl PeerStreams for Mux {
    fn abort(&self) { self.close(); }
    fn connection_id(&self) -> ConnectionId { self.id }
    async fn open(&self) -> std::result::Result<PeerStream, SendError> {
        self.advertise(&mut self.table.lock().unwrap()).map_err(|_| SendError::ConnectionClosed)?;
        let remote = self.ready.clone().await.map_err(|_| SendError::ConnectionClosed)?;
        let mut table = self.table.lock().unwrap();
        if table.closed {
            return Err(SendError::ConnectionClosed);
        }
        if !table.room() {
            return Err(SendError::Other(Arc::new(io::Error::other("WebSocket receive budget exhausted").into())));
        }
        let id = table.next;
        let next = id.checked_add(2).ok_or(SendError::ConnectionClosed)?;
        self.emit(OPEN, id, &[]).map_err(|_| SendError::ConnectionClosed)?;
        table.next = next;
        Ok(self.attach(&mut table, id, remote))
    }
}

struct Half {
    mux: Mux,
    id: u64,
    finished: bool,
}
impl Drop for Half {
    fn drop(&mut self) {
        let mut table = self.mux.table.lock().unwrap();
        let Some(state) = table.streams.get_mut(&self.id) else { return };
        state.halves -= 1;
        if !self.finished {
            let _ = self.mux.emit(RESET, self.id, &[]);
        } else if state.halves != 0 {
            return;
        }
        let removed = table.remove(self.id);
        drop(table);
        drop(removed);
    }
}

impl AsyncRead for Half {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<Result<usize>> {
        let this = self.get_mut();
        if buf.is_empty() || this.finished {
            return Poll::Ready(Ok(0));
        }
        let mut table = this.mux.table.lock().unwrap();
        let Table { streams, reserved, .. } = &mut *table;
        let state = streams.get_mut(&this.id).ok_or_else(closed)?;
        if state.input.is_empty() {
            if state.remote_finished {
                this.finished = true;
                return Poll::Ready(Ok(0));
            }
            state.reader = Some(cx.waker().clone());
            return Poll::Pending;
        }
        let n = io::Read::read(&mut state.input, buf)?;
        if state.input.is_empty() && state.input.capacity() > FRAME {
            *reserved -= state.charge() - FRAME;
            state.input = VecDeque::new();
        }
        state.consumed += n;
        while state.consumed >= CREDIT_BYTES {
            state.consumed -= CREDIT_BYTES;
            this.mux.emit(CREDIT, this.id, &[])?;
        }
        Poll::Ready(Ok(n))
    }
}

struct Writer {
    half: Half,
    buffer: Vec<u8>,
}

impl AsyncWrite for Writer {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<Result<usize>> {
        if self.half.finished {
            return Poll::Ready(Err(closed()));
        }
        if self.buffer.len() == FRAME {
            ready!(self.as_mut().poll_flush(cx))?;
        }
        let n = (FRAME - self.buffer.len()).min(buf.len());
        self.buffer.extend_from_slice(&buf[..n]);
        Poll::Ready(Ok(n))
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        let this = self.get_mut();
        if this.buffer.is_empty() {
            return Poll::Ready(Ok(()));
        }
        let mut table = this.half.mux.table.lock().unwrap();
        let state = table.streams.get_mut(&this.half.id).ok_or_else(closed)?;
        if state.outstanding + this.buffer.len() > WINDOW {
            state.writer = Some(cx.waker().clone());
            return Poll::Pending;
        }
        this.half.mux.emit(DATA, this.half.id, &this.buffer)?;
        state.outstanding += this.buffer.len();
        this.buffer.clear();
        Poll::Ready(Ok(()))
    }
    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        ready!(self.as_mut().poll_flush(cx))?;
        if !self.half.finished {
            let table = self.half.mux.table.lock().unwrap();
            if table.closed || !table.streams.contains_key(&self.half.id) {
                return Poll::Ready(Err(closed()));
            }
            self.half.mux.emit(FIN, self.half.id, &[])?;
            drop(table);
            self.half.finished = true;
        }
        Poll::Ready(Ok(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::{
        executor::block_on,
        io::{AsyncReadExt, AsyncWriteExt},
    };
    use std::sync::mpsc;

    fn frame(op: u8, id: u64, data: &[u8]) -> Vec<u8> {
        let mut frame = PREFIX.to_vec();
        frame.push(op);
        frame.extend_from_slice(&id.to_be_bytes());
        frame.extend_from_slice(data);
        frame
    }

    #[test]
    fn server_offer_removes_the_open_wait_without_admitting_a_stream_early() {
        use StreamPolicy::{RequireSignatures, TrustTransport};
        for client_policy in [RequireSignatures, TrustTransport] {
            for server_policy in [RequireSignatures, TrustTransport] {
                block_on(async {
                    let (tx, from_client) = mpsc::channel();
                    let client = Mux::with_policy(true, client_policy, move |bytes| tx.send(bytes).map_err(|_| closed()));
                    let offer = ServerHello::new(server_policy);
                    let hello = offer.frame();
                    client.receive(&hello).unwrap();
                    let (tx, from_server) = mpsc::channel();
                    let server = offer.into_mux(move |bytes| tx.send(bytes).map_err(|_| closed()));
                    assert!(server.receive(&hello).is_err());
                    assert!(server.receive(&frame(OPEN, 1, &[])).is_err());
                    let mut opening = client.open();
                    let std::task::Poll::Ready(Ok(_outgoing)) = futures::poll!(&mut opening) else {
                        panic!("open waited for another hello")
                    };
                    server.receive(&from_client.try_recv().unwrap()).unwrap();
                    assert!(from_server.try_recv().is_err());
                    let _incoming = server.receive(&from_client.try_recv().unwrap()).unwrap().unwrap();
                    let unsigned = client_policy == TrustTransport && server_policy == TrustTransport;
                    for mux in [&server, &client] {
                        assert_eq!(mux.table.lock().unwrap().unsigned, unsigned);
                        assert!(mux.receive(&hello).is_err());
                    }
                });
            }
        }
    }

    #[test]
    fn unsigned_streams_require_both_ends_to_trust_the_transport() {
        use StreamPolicy::{RequireSignatures, TrustTransport};
        for client_policy in [RequireSignatures, TrustTransport] {
            for server_policy in [RequireSignatures, TrustTransport] {
                block_on(async {
                    let (tx, from_client) = mpsc::channel();
                    let client = Mux::with_policy(true, client_policy, move |bytes| tx.send(bytes).map_err(|_| closed()));
                    let (tx, from_server) = mpsc::channel();
                    let server = Mux::with_policy(false, server_policy, move |bytes| tx.send(bytes).map_err(|_| closed()));
                    let mut opening = client.open();
                    assert!(futures::poll!(&mut opening).is_pending());
                    let hello = from_client.try_recv().unwrap();
                    server.receive(&hello).unwrap();
                    client.receive(&from_server.try_recv().unwrap()).unwrap();
                    let _outgoing = opening.await.unwrap();
                    let _incoming = server.receive(&from_client.try_recv().unwrap()).unwrap().unwrap();
                    let expected = client_policy == TrustTransport && server_policy == TrustTransport;
                    for mux in [&server, &client] {
                        assert_eq!(mux.table.lock().unwrap().unsigned, expected);
                        // No second offer can change the mode on the registration.
                        assert!(mux.receive(&frame(HELLO_TRUSTED, 0, &StreamId::random().to_bytes())).is_err());
                        assert_eq!(mux.table.lock().unwrap().unsigned, expected);
                    }
                });
            }
        }
    }

    #[test]
    fn registration_budget_resets_only_excess_work_and_recovers_on_release() {
        block_on(async {
            let (tx, rx) = mpsc::channel();
            let mux = Mux::new(false, move |data| tx.send(data).map_err(|_| closed()));
            mux.receive(&frame(HELLO, 0, &StreamId::random().to_bytes())).unwrap();
            rx.try_recv().unwrap();
            // Simulate the rest of the connection occupying all but two frames.
            mux.table.lock().unwrap().reserved = RECEIVE_BUDGET - 2 * FRAME;
            let first = mux.receive(&frame(OPEN, 1, &[])).unwrap().unwrap();
            let second = mux.receive(&frame(OPEN, 3, &[])).unwrap().unwrap();
            assert!(mux.open().await.is_err());
            assert!(mux.receive(&frame(OPEN, 5, &[])).unwrap().is_none());
            assert_eq!(rx.try_recv().unwrap(), frame(RESET, 5, &[]));
            mux.receive(&frame(DATA, 1, &vec![0; FRAME])).unwrap();
            mux.receive(&frame(DATA, 1, b"x")).unwrap();
            assert_eq!(rx.try_recv().unwrap(), frame(RESET, 1, &[]));
            mux.receive(&frame(DATA, 3, b"live")).unwrap();
            let third = mux.receive(&frame(OPEN, 7, &[])).unwrap().unwrap();
            drop((first, second, third));
            assert_eq!(mux.table.lock().unwrap().reserved, RECEIVE_BUDGET - 2 * FRAME);
        });
    }

    #[test]
    fn closing_during_registration_wakes_openers() {
        block_on(async {
            let mux = Mux::new(true, |_| Ok(()));
            let mut opening = mux.open();
            assert!(futures::poll!(&mut opening).is_pending());
            mux.close();
            assert!(opening.await.is_err());
        });
    }

    #[test]
    fn simultaneous_opens_share_one_challenge_pair() {
        block_on(async {
            let (tx, from_client) = mpsc::channel();
            let client = Mux::new(true, move |bytes| tx.send(bytes).map_err(|_| closed()));
            let (tx, from_server) = mpsc::channel();
            let server = Mux::new(false, move |bytes| tx.send(bytes).map_err(|_| closed()));
            let mut a = client.open();
            let mut b = server.open();
            assert!(futures::poll!(&mut a).is_pending());
            assert!(futures::poll!(&mut b).is_pending());
            server.receive(&from_client.try_recv().unwrap()).unwrap();
            client.receive(&from_server.try_recv().unwrap()).unwrap();
            let _a = a.await.unwrap();
            let _b = b.await.unwrap();
            let _c = client.open().await.unwrap();
            assert_eq!(from_client.try_recv().unwrap(), frame(OPEN, 1, &[]));
            assert_eq!(from_server.try_recv().unwrap(), frame(OPEN, 0, &[]));
            assert_eq!(from_client.try_recv().unwrap(), frame(OPEN, 3, &[]));
            assert!(from_client.try_recv().is_err() && from_server.try_recv().is_err());
        });
    }

    #[test]
    fn malformed_frames_and_credit_violations_fail_closed() {
        let mux = Mux::new(false, |_| Ok(()));
        assert!(mux.receive(PREFIX).is_err());
        assert!(mux.receive(&frame(OPEN, 1, &[])).is_err());
        assert!(mux.receive(&frame(HELLO, 0, &mux.local.to_bytes())).is_err());
        assert!(mux.receive(&frame(HELLO, 0, b"short")).is_err());
        let hello = frame(HELLO, 0, &StreamId::random().to_bytes());
        mux.receive(&hello).unwrap();
        assert!(mux.receive(&hello).is_err());
        assert!(mux.receive(&frame(OPEN, 0, &[])).is_err());
        let _stream = mux.receive(&frame(OPEN, 1, &[])).unwrap().unwrap();
        assert!(mux.receive(&frame(OPEN, 1, &[])).is_err());
        assert!(mux.receive(&frame(DATA, 1, &[0; FRAME + 1])).is_err());
        assert!(mux.receive(&frame(CREDIT, 1, &[])).is_err());
        mux.receive(&frame(DATA, 1, b"first")).unwrap();
        mux.receive(&frame(DATA, 1, b"second")).unwrap();
        mux.receive(&frame(FIN, 1, &[])).unwrap();
        assert!(mux.receive(&frame(FIN, 1, &[])).is_err());
        assert!(mux.receive(&frame(DATA, 1, b"late")).is_err());
        assert!(mux.receive(&frame(RESET, 1, b"invalid")).is_err());
    }

    #[test]
    fn reset_after_flush_prevents_a_late_fin() {
        block_on(async {
            let (tx, rx) = mpsc::channel();
            let mux = Mux::new(true, move |data| tx.send(data).map_err(|_| closed()));
            let (_reader, mut writer) = mux.halves(&mut mux.table.lock().unwrap(), 1);
            writer.write_all(b"end").await.unwrap();
            writer.flush().await.unwrap();
            assert_eq!(rx.recv().unwrap(), frame(DATA, 1, b"end"));
            mux.receive(&frame(RESET, 1, &[])).unwrap();
            assert!(writer.close().await.is_err());
            assert!(rx.try_recv().is_err());
        });
    }

    #[test]
    fn pipelined_writes_spend_bytes_and_only_consumption_reopens_the_window() {
        block_on(async {
            let (tx, rx) = mpsc::channel();
            let mux = Mux::new(true, move |data| tx.send(data).map_err(|_| closed()));
            let (mut reader, mut writer) = mux.halves(&mut mux.table.lock().unwrap(), 1);
            // Loop data back through our receive path. Two short flushes
            // consume the same amount of credit as one full-sized frame.
            for i in 0..(WINDOW / (FRAME / 2)) {
                writer.write_all(&vec![i as u8; FRAME / 2]).await.unwrap();
                writer.flush().await.unwrap();
                mux.receive(&rx.recv().unwrap()).unwrap();
            }
            writer.write_all(b"next").await.unwrap();
            assert!(futures::poll!(writer.flush()).is_pending());
            assert!(mux.receive(&frame(DATA, 1, b"x")).is_err());
            // A parent lookup behind these bytes would be blocked too.
            // On a sibling exchange the answer can cross in both directions
            // even with no progress on the full window.
            let (mut sibling, mut other) = mux.halves(&mut mux.table.lock().unwrap(), 3);
            other.write_all(b"parent").await.unwrap();
            assert!(matches!(futures::poll!(other.flush()), Poll::Ready(Ok(()))));
            mux.receive(&rx.try_recv().unwrap()).unwrap();
            let mut answer = [0; 6];
            sibling.read_exact(&mut answer).await.unwrap();
            assert_eq!(&answer, b"parent");
            assert!(futures::poll!(writer.flush()).is_pending());
            drop(other);
            drop(sibling);
            assert_eq!(rx.try_recv().unwrap(), frame(RESET, 3, &[]));

            let mut data = vec![0; CREDIT_BYTES];
            reader.read_exact(&mut data[1..]).await.unwrap();
            assert!(rx.try_recv().is_err());
            assert!(mux.receive(&frame(DATA, 1, b"x")).is_err());
            reader.read_exact(&mut data[..1]).await.unwrap();
            assert_eq!(data[0], 1);
            assert!(data[1..1 + FRAME / 2].iter().all(|&b| b == 0));
            assert!(data[1 + FRAME / 2..].iter().all(|&b| b == 1));
            let credit = rx.recv().unwrap();
            assert_eq!(credit, frame(CREDIT, 1, &[]));
            mux.receive(&credit).unwrap();
            writer.flush().await.unwrap();
            assert_eq!(rx.recv().unwrap(), frame(DATA, 1, b"next"));
            writer.write_all(&vec![2; FRAME]).await.unwrap();
            assert!(futures::poll!(writer.flush()).is_pending());
            mux.receive(&frame(RESET, 1, &[])).unwrap();
            assert!(writer.flush().await.is_err());
            assert!(reader.read(&mut [0]).await.is_err());
            assert!(mux.table.lock().unwrap().streams.is_empty());
        });
    }

    #[test]
    fn a_small_flush_cannot_earn_an_entire_credit() {
        block_on(async {
            let mux = Mux::new(true, |_| Ok(()));
            let (_reader, mut writer) = mux.halves(&mut mux.table.lock().unwrap(), 1);
            writer.write_all(b"small").await.unwrap();
            writer.flush().await.unwrap();
            assert!(mux.receive(&frame(CREDIT, 1, &[])).is_err());
        });
    }

    #[test]
    fn abandoning_one_stream_does_not_reset_its_sibling() {
        block_on(async {
            let (tx, rx) = mpsc::channel();
            let mux = Mux::new(true, move |data| tx.send(data).map_err(|_| closed()));
            mux.receive(&frame(HELLO, 0, &StreamId::random().to_bytes())).unwrap();
            assert_eq!(rx.recv().unwrap(), frame(HELLO, 0, &mux.local.to_bytes()));
            let first = mux.open().await.unwrap();
            let second = mux.open().await.unwrap();
            assert_eq!(rx.recv().unwrap(), frame(OPEN, 1, &[]));
            assert_eq!(rx.recv().unwrap(), frame(OPEN, 3, &[]));
            drop(first);
            assert_eq!(rx.recv().unwrap(), frame(RESET, 1, &[]));
            assert!(rx.try_recv().is_err());
            mux.receive(&frame(DATA, 1, b"late")).unwrap();
            mux.receive(&frame(DATA, 3, b"live")).unwrap();
            assert_eq!(mux.table.lock().unwrap().streams.len(), 1);
            mux.close();
            assert!(mux.open().await.is_err());
            drop(second);
            assert!(rx.try_recv().is_err());
        });
    }
}
