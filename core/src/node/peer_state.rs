use crate::{
    connector::{PeerSender, SendError},
    error::RequestError,
    internal::prelude::*,
    peer_subscription::SubscriptionHandler,
    session::ContextData,
    util::safemap::SafeMap,
};
use tokio::sync::oneshot;

pub struct PeerState<CD: ContextData> {
    pub(super) sender: Box<dyn PeerSender>,
    pub(super) connection: Option<crate::connector::ConnectionId>,
    pub(super) stream_key: [u8; 32],
    pub(super) closed: tokio::sync::watch::Sender<bool>,
    pub(super) subscription_handler: SubscriptionHandler<CD>,
    pub(super) pending_requests: SafeMap<proto::RequestId, oneshot::Sender<Result<proto::NodeResponseBody, RequestError>>>,
    pub(super) pending_updates: SafeMap<proto::UpdateId, oneshot::Sender<Result<proto::NodeResponseBody, RequestError>>>,
}

impl<CD: ContextData> PeerState<CD> {
    pub(super) fn new(sender: Box<dyn PeerSender>, presence: proto::Presence, subscription_handler: SubscriptionHandler<CD>) -> Self {
        Self {
            connection: sender.streams().map(|streams| streams.connection_id()),
            sender,
            stream_key: presence.stream_key,
            closed: tokio::sync::watch::channel(false).0,
            subscription_handler,
            pending_requests: SafeMap::new(),
            pending_updates: SafeMap::new(),
        }
    }

    pub fn send_message(&self, message: proto::NodeMessage) -> Result<(), SendError> { self.sender.send_message(message) }
}
