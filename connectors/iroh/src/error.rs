use ankurah_core::connector::PeerConnectionError;
use std::{error::Error, fmt, sync::Arc};
use thiserror::Error;

/// An error that prevented or ended a peer connection.
///
/// Wrapped iroh, I/O, and bincode errors are available through [`Error::source`]. `Peer` displays the Ankurah error
/// directly. Causes that cannot be cloned are shared through `Arc` so the connection-state signal can carry them.
#[derive(Debug, Clone, Error)]
#[non_exhaustive]
pub enum ConnectionError {
    /// An Ankurah error: the node refused the peer, the peer refused the node, or the node halted.
    #[error(transparent)]
    Peer(#[from] PeerConnectionError),
    /// iroh could not establish the connection.
    #[error("could not connect")]
    Connect(#[source] Arc<iroh::endpoint::ConnectError>),
    /// iroh reported a closed or lost connection.
    #[error("the connection closed")]
    Connection(#[source] iroh::endpoint::ConnectionError),
    /// Reading or writing the connection's stream failed.
    #[error("reading or writing the stream failed")]
    Stream(#[source] Arc<std::io::Error>),
    /// Encoding a message or decoding a frame as a message failed.
    #[error("could not encode or decode a message")]
    Codec(#[source] Arc<bincode::ErrorKind>),
    /// A handshake step exceeded the timeout.
    #[error("handshake timed out")]
    HandshakeTimeout,
    /// The stream ended before the peer sent its Presence.
    #[error("stream closed before the peer sent its Presence")]
    ClosedBeforePresence,
    /// The peer sent a peer message before its Presence.
    /// Only a registered peer may send messages to the node.
    #[error("peer sent a message before its Presence")]
    MessageBeforePresence,
    /// The peer sent a second Presence after it was registered.
    #[error("peer sent a second Presence")]
    DuplicatePresence,
    #[error("invalid peer control message")]
    InvalidControl,
    /// The connection stopped because an outgoing message exceeded the remaining queue budget.
    #[error("the outgoing queue for the peer is full")]
    OutgoingQueueFull,
}

impl From<std::io::Error> for ConnectionError {
    fn from(error: std::io::Error) -> Self {
        Self::Stream(Arc::new(error))
    }
}

impl From<bincode::Error> for ConnectionError {
    fn from(error: bincode::Error) -> Self {
        Self::Codec(Arc::new(*error))
    }
}

impl From<iroh::endpoint::ConnectError> for ConnectionError {
    fn from(error: iroh::endpoint::ConnectError) -> Self {
        Self::Connect(Arc::new(error))
    }
}

impl From<iroh::endpoint::ConnectionError> for ConnectionError {
    fn from(error: iroh::endpoint::ConnectionError) -> Self {
        Self::Connection(error)
    }
}

/// Includes the error's cause chain in log messages.
pub(crate) struct WithCauses<'a>(pub(crate) &'a (dyn Error + 'static));

impl fmt::Display for WithCauses<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)?;
        let mut shown = self.0.to_string();
        let mut cause = self.0.source();
        while let Some(error) = cause {
            // Transparent errors can repeat their cause's message.
            let message = error.to_string();
            if message != shown {
                write!(f, ": {message}")?;
                shown = message;
            }
            cause = error.source();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transparent_cause_is_displayed_once() {
        // iroh's connect error shows the message of the connection error it holds as its own.
        let timed_out = iroh::endpoint::ConnectError::from(iroh::endpoint::ConnectionError::TimedOut);
        let error = ConnectionError::from(timed_out);

        assert_eq!(WithCauses(&error).to_string(), "could not connect: timed out");
    }
}
