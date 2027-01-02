//! A request and its reply travel on opposite halves of a dedicated byte stream.
//! Connectors supply ordered bytes, independent half-close and cancellation.
//! Only the node supplies the signing key and the peer's admitted public key.
mod fetch;
pub use fetch::SelectionChanged;
mod record;
mod request;
mod response;
mod update;
pub use update::{UpdateStart, UpdateWriter};

use ankurah_proto::{self as proto, EntityId};
use ankurah_stream::{CheckpointWindow, EntityView, Limits, ListReader, SigningSchedule, Writer};
pub use ankurah_stream::{SigningKey, StreamId, VerifyingKey};
use anyhow::{ensure, Result};
use bincode::Options;
use futures::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use serde::{de::DeserializeOwned, Serialize};

// Keep at most one short run of small records awaiting verification. A write
// crossing the byte threshold closes the checkpoint, even for a single entity.
const WINDOW: CheckpointWindow = CheckpointWindow::new(32, 64 * 1024);

type Source = Box<dyn AsyncRead + Unpin + Send>;
type Sink = Box<dyn AsyncWrite + Unpin + Send>;

/// A single exchange. Dropping it before both directions finish abandons it.
pub struct PeerStream {
    read: Source,
    write: Sink,
    binding: Binding,
}

enum Binding {
    Challenge,
    Numbered(Registration),
    Transport,
}

struct Registration {
    local: StreamId,
    remote: StreamId,
    number: u64,
}

impl Registration {
    // Both sides use the same ordering for each direction. The nonce chosen
    // by the receiver is independent of the sender and fresh per registration.
    fn stream_id(&self, receiving: bool, local: &VerifyingKey, peer: &VerifyingKey) -> StreamId {
        use sha2::{Digest, Sha256};
        let (receiver, sender, rx, tx) =
            if receiving { (self.local, self.remote, local, peer) } else { (self.remote, self.local, peer, local) };
        let digest = Sha256::new()
            .chain_update(b"ankurah-peer/numbered-stream/v1\0")
            .chain_update(receiver.to_bytes())
            .chain_update(sender.to_bytes())
            .chain_update(rx.as_bytes())
            .chain_update(tx.as_bytes())
            .chain_update(self.number.to_be_bytes())
            .finalize();
        StreamId::from_bytes(digest[..StreamId::BYTE_LEN].try_into().unwrap())
    }
}

impl PeerStream {
    pub fn new(read: impl AsyncRead + Unpin + Send + 'static, write: impl AsyncWrite + Unpin + Send + 'static) -> Self {
        Self { read: Box::new(read), write: Box::new(write), binding: Binding::Challenge }
    }

    /// Bind to a numbered transport instead of exchanging challenges on each
    /// open. The connector must generate a fresh local nonce per registration,
    /// reject duplicate or reflected challenges and enforce unique stream
    /// numbers across both peers' opens, including cancelled exchanges.
    pub fn numbered(mut self, local: StreamId, remote: StreamId, number: u64) -> Self {
        self.binding = Binding::Numbered(Registration { local, remote, number });
        self
    }

    /// Rely on a locally trusted transport for integrity, ordering and
    /// isolation between exchanges. Both ends must select this profile.
    pub fn trust_transport(mut self) -> Self {
        self.binding = Binding::Transport;
        self
    }

    /// The connector selects the mode before any bytes are read. Trusted
    /// streams skip the key exchange and signatures. Signed streams bind
    /// each direction to the receiver's challenge or registration.
    pub async fn bind(mut self, key: &SigningKey, peer: &VerifyingKey) -> Result<(Incoming, Outgoing)> {
        let (incoming, outgoing) = match self.binding {
            Binding::Transport => {
                let reader = ListReader::unsigned(self.read, limits());
                let writer = Writer::new(self.write).with_limits(limits())?;
                return Ok((Incoming { reader }, Outgoing { writer, id: StreamId::random() }));
            }
            Binding::Numbered(binding) => {
                ensure!(binding.local != binding.remote, "reflected stream registration");
                let own = key.verifying_key();
                (binding.stream_id(true, &own, peer), binding.stream_id(false, &own, peer))
            }
            Binding::Challenge => {
                let incoming = StreamId::random();
                let mut outgoing = [0; StreamId::BYTE_LEN];
                futures::try_join!(self.read.read_exact(&mut outgoing), async {
                    self.write.write_all(&incoming.to_bytes()).await?;
                    self.write.flush().await
                })?;
                (incoming, StreamId::from_bytes(outgoing))
            }
        };
        let reader = ListReader::signed(self.read, incoming, peer, limits()).with_window(WINDOW);
        let writer = Writer::signed(self.write, key, SigningSchedule::EACH).with_limits(limits())?;
        Ok((Incoming { reader }, Outgoing { writer, id: outgoing }))
    }
}

// Bound each record and the dictionary. ListReader holds one bounded group.
// Cumulative counts are limited by the wire's slot space and machine counters.
fn limits() -> Limits {
    Limits {
        definitions: 128,
        entities: u32::MAX as usize - 1,
        signatures: usize::MAX,
        components: usize::MAX,
        properties: usize::MAX,
        total_bytes: u64::MAX,
        ..Limits::default()
    }
}

pub struct Outgoing {
    writer: Writer<Sink>,
    id: StreamId,
}

pub struct Incoming {
    reader: ListReader<Source>,
}

impl Outgoing {
    /// Start in the sending task, independently of the receive task.
    pub async fn start(self) -> Result<Records> {
        self.writer.set_id(self.id).await?;
        Ok(Records(self.writer))
    }
}

pub struct Records(Writer<Sink>);

impl Records {
    /// Flush deferred records before waiting on input, signing them on signed streams.
    pub async fn flush(&mut self) -> Result<()> {
        self.0.flush_checkpoint().await?;
        Ok(())
    }

    /// Finish the stream, then half-close the underlying transport.
    pub async fn finish(mut self) -> Result<()> {
        self.flush().await?;
        self.0.finish().await.map_err(|failure| failure.error)?.close().await?;
        Ok(())
    }
}

// Apply the normal Stream byte budget to materialized operations only.
// An open series of independent reads has no aggregate allocation.
pub const COLLECT_BYTES: u64 = 256 * 1024 * 1024;

impl Incoming {
    /// More records are already buffered from the current signed checkpoint.
    pub fn has_ready(&self) -> bool { self.reader.has_ready() }

    async fn collected(&mut self, start: u64) -> Result<Option<EntityView>> {
        let item = self.reader.next().await?;
        ensure!(self.reader.bytes_read() - start <= COLLECT_BYTES, "collected operation exceeds byte limit");
        Ok(item)
    }

    async fn required(&mut self) -> Result<EntityView> { self.reader.next().await?.ok_or_else(|| anyhow::anyhow!("missing peer record")) }

    /// Require the complete ending, terminator and the connector's end of stream.
    pub async fn finish(mut self) -> Result<()> {
        ensure!(self.reader.next().await?.is_none(), "extra peer record");
        ensure!(self.reader.into_inner().read(&mut [0]).await? == 0, "bytes after peer stream");
        Ok(())
    }
}

fn encode<T: Serialize + ?Sized>(field: &T) -> Result<Vec<u8>> { Ok(bincode::serialize(field)?) }
fn decode<T: DeserializeOwned>(field: &[u8]) -> Result<T> {
    Ok(bincode::DefaultOptions::new().with_fixint_encoding().with_limit(field.len() as u64).reject_trailing_bytes().deserialize(field)?)
}
pub use fetch::{FetchInput, FetchItem, FetchStart};
pub use request::{Call, Member};
pub use response::{LookupReply, Replies};

#[cfg(test)]
mod tests;
