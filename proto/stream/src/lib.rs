//! A request and its reply travel on opposite halves of a dedicated byte stream.
//! Connectors supply ordered bytes, independent half-close and cancellation.
//! Only the node supplies the signing key and the peer's admitted public key.
mod record;
mod request;
mod response;

use ankurah_proto::{self as proto, EntityId};
use ankurah_stream::{EntityView, Limits, SignedList, SigningSchedule, StreamId, Writer};
pub use ankurah_stream::{SigningKey, VerifyingKey};
use anyhow::{ensure, Result};
use bincode::Options;
use futures::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use serde::{de::DeserializeOwned, Serialize};

type Source = Box<dyn AsyncRead + Unpin + Send>;
type Sink = Box<dyn AsyncWrite + Unpin + Send>;

/// A single exchange. Dropping it before both directions finish abandons it.
pub struct PeerStream {
    read: Source,
    write: Sink,
}

impl PeerStream {
    pub fn new(read: impl AsyncRead + Unpin + Send + 'static, write: impl AsyncWrite + Unpin + Send + 'static) -> Self {
        Self { read: Box::new(read), write: Box::new(write) }
    }

    /// Each receiver chooses the fresh ID the other side must sign. Exchange
    /// challenges concurrently even on a pipe smaller than the challenge.
    pub async fn bind(mut self, key: &SigningKey, peer: &VerifyingKey) -> Result<(Incoming, Outgoing)> {
        let incoming = StreamId::random();
        let mut outgoing = [0; StreamId::BYTE_LEN];
        futures::try_join!(self.read.read_exact(&mut outgoing), async {
            self.write.write_all(&incoming.to_bytes()).await?;
            self.write.flush().await
        })?;
        let reader = SignedList::new(self.read, incoming, peer, limits());
        let writer = Writer::new(self.write, key, SigningSchedule::EACH).with_limits(limits())?;
        Ok((Incoming { reader }, Outgoing { writer, id: StreamId::from_bytes(outgoing) }))
    }
}

// Bound each record and the dictionary. SignedList holds one pending write.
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
    reader: SignedList<Source>,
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
    /// Sign the ending, then half-close the underlying transport.
    pub async fn finish(self) -> Result<()> {
        self.0.finish().await.map_err(|failure| failure.error)?.close().await?;
        Ok(())
    }
}

// Apply the normal Stream byte budget to materialized operations only.
// An open series of independent reads has no aggregate allocation.
const COLLECT_BYTES: u64 = 256 * 1024 * 1024;

impl Incoming {
    async fn collected(&mut self, start: u64) -> Result<Option<EntityView>> {
        let item = self.reader.next().await?;
        ensure!(self.reader.bytes_read() - start <= COLLECT_BYTES, "collected operation exceeds byte limit");
        Ok(item)
    }

    async fn required(&mut self) -> Result<EntityView> { self.reader.next().await?.ok_or_else(|| anyhow::anyhow!("missing peer record")) }

    /// Require both the signed terminator and the connector's end of stream.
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
pub use request::Call;

#[cfg(test)]
mod tests;
