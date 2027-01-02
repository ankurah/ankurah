use std::sync::Arc;
use tokio::sync::SetOnce;

/// Why the connector stopped a connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StopReason {
    /// A newer connection registered the same peer, replacing this connection's sender.
    Replaced,
    /// The node queued more for the peer than the outgoing byte budget holds.
    OutgoingQueueFull,
}

/// Stops a connection and preserves its first stop reason.
///
/// The registry uses its `Arc` identity to distinguish connections to the same peer.
pub(crate) struct ConnectionControl {
    pub(super) id: ankurah_core::connector::ConnectionId,
    stop: SetOnce<StopReason>,
}

impl ConnectionControl {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            id: Default::default(),
            stop: SetOnce::new(),
        })
    }

    /// Asks the connection to end for `reason`.
    pub(crate) fn stop_connection(&self, reason: StopReason) {
        // Preserve the first stop reason.
        let _ = self.stop.set(reason);
    }

    /// Waits until the connection is asked to end and returns why.
    pub(crate) async fn stopped(&self) -> StopReason {
        *self.stop.wait().await
    }

    /// Why the connection was asked to end, if it was.
    #[cfg(test)]
    pub(crate) fn stop_reason(&self) -> Option<StopReason> {
        self.stop.get().copied()
    }
}
