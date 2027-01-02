//! Length-prefixed bincode messages on an iroh stream.

use ankurah_proto as proto;
use futures_util::{SinkExt, StreamExt};
use iroh::endpoint::{RecvStream, SendStream};
use std::io;
use tokio_util::{
    bytes::Bytes,
    codec::{FramedRead, FramedWrite, LengthDelimitedCodec},
};

use crate::ConnectionError;

/// The largest frame sent to or received from a registered peer, matching the WebSocket connectors' 64 MiB limit.
pub(crate) const MAX_FRAME_LENGTH: usize = 64 * 1024 * 1024;

/// A framed stream that can be split for independent reading and writing.
pub(crate) struct Frames {
    pub(super) writer: FrameWriter,
    pub(super) reader: FrameReader,
}

impl Frames {
    pub(super) fn new(send: SendStream, receive: RecvStream, max_frame_length: usize) -> Self {
        Self {
            writer: FrameWriter(FramedWrite::new(send, codec(max_frame_length))),
            reader: FrameReader(FramedRead::new(receive, codec(max_frame_length))),
        }
    }

    pub(super) fn set_max_frame_length(&mut self, max_frame_length: usize) {
        self.reader.0.decoder_mut().set_max_frame_length(max_frame_length);
        self.writer.0.encoder_mut().set_max_frame_length(max_frame_length);
    }

    /// Splits the stream for independent reading and writing.
    pub(crate) fn split(self) -> (FrameWriter, FrameReader) {
        (self.writer, self.reader)
    }
}

/// The writing half of a connection's stream.
/// Dropping it finishes the stream, which tells the peer that the node will send no more messages.
pub(crate) struct FrameWriter(FramedWrite<SendStream, LengthDelimitedCodec>);

impl FrameWriter {
    /// Writes one encoded message.
    pub(crate) async fn send(&mut self, data: Vec<u8>) -> Result<(), ConnectionError> {
        Ok(self.0.send(Bytes::from(data)).await?)
    }

    pub(super) fn finish(&mut self) -> Result<(), ConnectionError> {
        Ok(self.0.get_mut().finish().map_err(io::Error::from)?)
    }

    /// Waits until the peer acknowledges or stops the stream.
    pub(super) async fn stopped(&mut self) -> Result<(), ConnectionError> {
        self.0.get_mut().stopped().await.map_err(io::Error::from)?;
        Ok(())
    }
}

/// The reading half of a connection's stream.
pub(crate) struct FrameReader(FramedRead<RecvStream, LengthDelimitedCodec>);

impl FrameReader {
    pub(super) async fn receive_bytes(&mut self) -> Option<Result<tokio_util::bytes::BytesMut, ConnectionError>> {
        self.0.next().await.map(|r| r.map_err(ConnectionError::from))
    }

    /// Receives the peer's next message, or `None` when the peer finishes its side of the stream.
    pub(crate) async fn receive(&mut self) -> Option<Result<proto::Message, ConnectionError>> {
        self.receive_bytes()
            .await
            .map(|frame| Ok(bincode::deserialize(&frame?)?))
    }
}

pub(super) fn codec(max_frame_length: usize) -> LengthDelimitedCodec {
    LengthDelimitedCodec::builder()
        .max_frame_length(max_frame_length)
        .new_codec()
}
