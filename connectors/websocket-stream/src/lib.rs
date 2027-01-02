//! Ordered virtual byte streams over one WebSocket. Each DATA message spends
//! one credit. Only consuming the last byte returns it. Neither endpoint
//! has to enqueue an entire entity, or block dispatch on a slow reader.
use ankurah_core::connector::{ConnectionId, PeerStream, PeerStreams, SendError};
use futures::io::{AsyncRead, AsyncWrite};
use std::{
    collections::HashMap,
    io::{self, ErrorKind, Result},
    pin::Pin,
    sync::{Arc, Mutex},
    task::{ready, Context, Poll, Waker},
};

const PREFIX: &[u8] = b"AKS";
const HEADER: usize = 12; // magic, opcode, big-endian stream ID
const FRAME: usize = 64 * 1024;
const OPEN: u8 = 0;
const DATA: u8 = 1;
const CREDIT: u8 = 2;
const FIN: u8 = 3;
const RESET: u8 = 4;

#[derive(Default)]
struct State {
    input: Vec<u8>,
    offset: usize,
    outstanding: bool,
    remote_finished: bool,
    reader: Option<Waker>,
    writer: Option<Waker>,
    halves: u8,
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
    closed: bool,
}

#[derive(Clone)]
pub struct Mux {
    id: ConnectionId,
    table: Arc<Mutex<Table>>,
    send: Arc<dyn Fn(Vec<u8>) -> Result<()> + Send + Sync>,
}

fn invalid() -> io::Error { ErrorKind::InvalidData.into() }
fn closed() -> io::Error { ErrorKind::ConnectionReset.into() }

impl Mux {
    /// The emitter must enqueue in order and never re-enter the mux.
    pub fn new(client: bool, send: impl Fn(Vec<u8>) -> Result<()> + Send + Sync + 'static) -> Self {
        let table = Table { next: u64::from(client), expected: u64::from(!client), streams: HashMap::new(), closed: false };
        Self { id: ConnectionId::new(), table: Arc::new(Mutex::new(table)), send: Arc::new(send) }
    }

    pub fn close(&self) {
        let mut table = self.table.lock().unwrap();
        table.closed = true;
        let streams = std::mem::take(&mut table.streams);
        drop(table);
        drop(streams);
    }

    fn emit(&self, op: u8, id: u64, payload: &[u8]) -> Result<()> {
        let mut frame = Vec::with_capacity(HEADER + payload.len());
        frame.extend_from_slice(PREFIX);
        frame.push(op);
        frame.extend_from_slice(&id.to_be_bytes());
        frame.extend_from_slice(payload);
        (self.send)(frame)
    }

    fn attach(&self, table: &mut Table, id: u64) -> PeerStream {
        let (reader, writer) = self.halves(table, id);
        PeerStream::new(reader, writer)
    }

    fn halves(&self, table: &mut Table, id: u64) -> (Half, Writer) {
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
        if op > RESET || (op == DATA) == payload.is_empty() || payload.len() > FRAME {
            return Err(invalid());
        }
        let mut table = self.table.lock().unwrap();
        if table.closed {
            return Err(closed());
        }
        if op == OPEN {
            if id != table.expected {
                return Err(invalid());
            }
            table.expected = id.checked_add(2).ok_or_else(invalid)?;
            return Ok(Some(self.attach(&mut table, id)));
        }
        let Some(state) = table.streams.get_mut(&id) else {
            // Late data or credits can cross a local RESET.
            let next = if id % 2 == table.next % 2 { table.next } else { table.expected };
            return if id < next { Ok(None) } else { Err(invalid()) };
        };
        let wake = match op {
            DATA if !state.remote_finished && state.input.is_empty() => {
                state.input.extend_from_slice(payload);
                state.reader.take()
            }
            CREDIT if state.outstanding => {
                state.outstanding = false;
                state.writer.take()
            }
            FIN if !state.remote_finished => {
                state.remote_finished = true;
                state.reader.take()
            }
            RESET => {
                let removed = table.streams.remove(&id);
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
    fn connection_id(&self) -> ConnectionId { self.id }
    async fn open(&self) -> std::result::Result<PeerStream, SendError> {
        let mut table = self.table.lock().unwrap();
        if table.closed {
            return Err(SendError::ConnectionClosed);
        }
        let id = table.next;
        self.emit(OPEN, id, &[]).map_err(|_| SendError::ConnectionClosed)?;
        table.next = id.checked_add(2).ok_or(SendError::ConnectionClosed)?;
        Ok(self.attach(&mut table, id))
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
        let removed = table.streams.remove(&self.id);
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
        let state = table.streams.get_mut(&this.id).ok_or_else(closed)?;
        if state.input.is_empty() {
            if state.remote_finished {
                this.finished = true;
                return Poll::Ready(Ok(0));
            }
            state.reader = Some(cx.waker().clone());
            return Poll::Pending;
        }
        let n = (state.input.len() - state.offset).min(buf.len());
        buf[..n].copy_from_slice(&state.input[state.offset..state.offset + n]);
        state.offset += n;
        if state.offset == state.input.len() {
            state.offset = 0;
            state.input.clear();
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
        if state.outstanding {
            state.writer = Some(cx.waker().clone());
            return Poll::Pending;
        }
        this.half.mux.emit(DATA, this.half.id, &this.buffer)?;
        this.buffer.clear();
        state.outstanding = true;
        Poll::Ready(Ok(()))
    }
    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        ready!(self.as_mut().poll_flush(cx))?;
        if !self.half.finished {
            self.half.mux.emit(FIN, self.half.id, &[])?;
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
    fn malformed_frames_and_credit_violations_fail_closed() {
        let mux = Mux::new(false, |_| Ok(()));
        assert!(mux.receive(PREFIX).is_err());
        assert!(mux.receive(&frame(OPEN, 0, &[])).is_err());
        let _stream = mux.receive(&frame(OPEN, 1, &[])).unwrap().unwrap();
        assert!(mux.receive(&frame(OPEN, 1, &[])).is_err());
        assert!(mux.receive(&frame(DATA, 1, &[0; FRAME + 1])).is_err());
        assert!(mux.receive(&frame(CREDIT, 1, &[])).is_err());
        mux.receive(&frame(DATA, 1, b"first")).unwrap();
        assert!(mux.receive(&frame(DATA, 1, b"second")).is_err());
        mux.receive(&frame(FIN, 1, &[])).unwrap();
        assert!(mux.receive(&frame(FIN, 1, &[])).is_err());
        assert!(mux.receive(&frame(RESET, 1, b"invalid")).is_err());
    }

    #[test]
    fn a_stalled_reader_holds_one_frame_and_reset_wakes_the_writer() {
        block_on(async {
            let (tx, rx) = mpsc::channel();
            let mux = Mux::new(true, move |data| tx.send(data).map_err(|_| closed()));
            let (mut reader, mut writer) = mux.halves(&mut mux.table.lock().unwrap(), 1);
            writer.write_all(&[1; FRAME]).await.unwrap();
            writer.flush().await.unwrap();
            assert_eq!(rx.recv().unwrap().len(), FRAME + HEADER);
            writer.write_all(&[2; FRAME]).await.unwrap();
            assert!(futures::poll!(writer.flush()).is_pending());
            assert!(rx.try_recv().is_err());
            mux.receive(&frame(DATA, 1, b"AB")).unwrap();
            reader.read_exact(&mut [0]).await.unwrap();
            assert!(rx.try_recv().is_err());
            reader.read_exact(&mut [0]).await.unwrap();
            assert_eq!(rx.recv().unwrap(), frame(CREDIT, 1, &[]));
            mux.receive(&frame(RESET, 1, &[])).unwrap();
            assert!(writer.flush().await.is_err());
            assert!(reader.read(&mut [0]).await.is_err());
            assert!(mux.table.lock().unwrap().streams.is_empty());
        });
    }

    #[test]
    fn abandoning_one_stream_does_not_reset_its_sibling() {
        block_on(async {
            let (tx, rx) = mpsc::channel();
            let mux = Mux::new(true, move |data| tx.send(data).map_err(|_| closed()));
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
