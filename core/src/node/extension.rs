//! Application hooks for peer admission.

use super::WeakNode;
use crate::{connector::PeerSender, policy::PolicyAgent, storage::StorageEngine};
use ankurah_proto as proto;
use async_trait::async_trait;
use futures::{future::BoxFuture, TryFutureExt};
use std::{any::Any, future::Future, sync::mpsc::Sender};

type Completion<'a, E> = BoxFuture<'a, Result<(), ExtensionError<E>>>;

/// The node passes each extension a context so it can register completion
/// actions with [`on_complete`](Self::on_complete). These actions run only
/// if every extension returns success for this hook.
pub struct CallContext<'a, E> {
    pub(super) extension_id: proto::EntityId,
    pub(super) extension_name: &'static str,
    pub(super) completions: Sender<Completion<'a, E>>,
}

impl<'a, E: 'a> CallContext<'a, E> {
    /// Run this action only if all extensions succeed. Actions run concurrently and may fail the call.
    pub fn on_complete(&mut self, action: impl Future<Output = Result<(), E>> + Send + 'a) {
        let Self { extension_id, extension_name, .. } = *self;
        let action = action.map_err(move |source| ExtensionError { extension_id, extension_name, source });
        let _ = self.completions.send(Box::pin(action));
    }
}

/// Identifies the extension that returned a hook error.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("extension {extension_name} {source}")]
pub struct ExtensionError<E> {
    pub extension_id: proto::EntityId,
    pub extension_name: &'static str,
    #[source]
    pub source: E,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("could not provide presence data: {0}")]
pub struct PresenceDataError(pub String);

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("refused the peer: {0}")]
pub struct PeerRefusal(pub String);

/// Installed through [`Node::builder`](super::Node::builder). Extensions run concurrently for each hook.
/// An error cancels pending calls. No messages can flow until registration finishes.
#[async_trait]
pub trait NodeExtension<SE, PA>: Any + Send + Sync
where
    SE: StorageEngine + 'static,
    PA: PolicyAgent,
{
    /// Every extension has a stable minted ID, unique within the node.
    /// Peers use the same ID to exchange presence data.
    fn id(&self) -> proto::EntityId;

    /// A display name for diagnostics only. Different extensions may share a name.
    fn name(&self) -> &'static str;

    /// Attach the extension to its node once, before startup.
    fn inject_node(&self, _node: WeakNode<SE, PA>) {}

    /// Optional data published to every peer. An error aborts the handshake.
    async fn provide_presence_data<'a>(
        &'a self,
        _ctx: CallContext<'a, PresenceDataError>,
        _: (),
    ) -> Result<Option<Vec<u8>>, PresenceDataError> {
        Ok(None)
    }

    /// Return an error to refuse the peer. A hook may reset the node before refusing.
    /// Waiting for this peer to answer a query here would prevent registration.
    async fn before_peer_registration<'a>(
        &'a self,
        _ctx: CallContext<'a, PeerRefusal>,
        _peer: (&proto::Presence, &dyn PeerSender),
    ) -> Result<Option<()>, PeerRefusal> {
        Ok(None)
    }
}
