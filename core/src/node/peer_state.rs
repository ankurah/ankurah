use crate::{
    connector::{PeerSender, SendError},
    error::RequestError,
    internal::prelude::*,
    peer_subscription::SubscriptionHandler,
    session::ContextData,
    util::safemap::SafeMap,
};
use std::sync::Arc;
use tokio::sync::oneshot;

pub struct PeerState<CD: ContextData> {
    pub(super) sender: Box<dyn PeerSender>,
    pub(super) connection: Option<crate::connector::ConnectionId>,
    pub(super) streaming_fetch: bool,
    pub(super) stream_key: [u8; 32],
    pub(super) closed: tokio::sync::watch::Sender<bool>,
    pub(super) subscription_handler: SubscriptionHandler<CD>,
    pub(super) pending_requests: SafeMap<proto::RequestId, oneshot::Sender<Result<proto::NodeResponseBody, RequestError>>>,
    pub(super) updates: Option<super::peer_stream::Updates>,
    pub(super) receiving: Arc<tokio::sync::Mutex<()>>,
}

impl<CD: ContextData> PeerState<CD> {
    pub(super) fn new(sender: Box<dyn PeerSender>, presence: proto::Presence, subscription_handler: SubscriptionHandler<CD>) -> Self {
        Self {
            connection: sender.streams().map(|streams| streams.connection_id()),
            sender,
            streaming_fetch: presence.streaming_fetch,
            stream_key: presence.stream_key,
            closed: tokio::sync::watch::channel(false).0,
            subscription_handler,
            pending_requests: SafeMap::new(),
            updates: None,
            receiving: Arc::new(tokio::sync::Mutex::new(())),
        }
    }

    pub fn send_message(&self, message: proto::NodeMessage) -> Result<(), SendError> { self.sender.send_message(message) }
}
