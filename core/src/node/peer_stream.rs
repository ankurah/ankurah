//! A connector opens and accepts byte streams. Only the node holds the signing
//! key, authorizes operations and interprets verified records.
mod exchange;
mod fetch;
mod get;
mod request;
mod update;
use super::*;
use crate::connector::{ConnectionId, PeerStream};
pub use ankurah_proto_stream::FetchItem;
use ankurah_proto_stream::{Call, VerifyingKey};
pub use exchange::{RequestStream, RequestWriter};
pub(super) use fetch::AutomaticFetch;
use futures::{StreamExt, TryStreamExt};
pub use request::PeerRequest;
pub(super) use update::Updates;

fn failed(error: anyhow::Error) -> RequestError {
    if error.is::<ankurah_proto_stream::SelectionChanged>() {
        RequestError::SelectionChanged
    } else {
        RequestError::SendError(error.into())
    }
}

// Do not keep the registration alive while waiting for its transport. Removing
// or replacing the registration cancels both halves.
struct Endpoint {
    sender: Box<dyn PeerSender>,
    key: VerifyingKey,
    closed: tokio::sync::watch::Receiver<bool>,
}

impl Endpoint {
    fn for_peer<CD: ContextData>(peer: Arc<PeerState<CD>>) -> anyhow::Result<Self> {
        let key = VerifyingKey::from_bytes(&peer.stream_key)?;
        Ok(Self { sender: peer.sender.cloned(), key, closed: peer.closed.subscribe() })
    }

    async fn open(&self) -> Result<PeerStream, RequestError> {
        Ok(self.sender.streams().ok_or(RequestError::PeerNotConnected)?.open().await?)
    }
}

impl<SE: StorageEngine + Send + Sync + 'static, PA: PolicyAgent> Node<SE, PA> {
    #[cancel_on_halt]
    pub(crate) async fn apply_deltas(
        &self,
        peer: proto::EntityId,
        deltas: impl futures::Stream<Item = Result<proto::EntityDelta, RequestError>> + Send,
        cdata: &Vec<PA::ContextData>,
    ) -> Result<(), RetrievalError> {
        applier::NodeApplier::apply_deltas(self, peer, cdata, deltas).await
    }

    // The reactor already holds these residents. Snapshot and attest one
    // at a time, outside the installation lock. selection_deltas checks
    // policy against the actual state before any bytes are sent.
    pub(crate) fn subscription_states(
        &self,
        entities: Vec<crate::entity::Entity>,
    ) -> futures::stream::BoxStream<'_, Result<Attested<proto::EntityState>, RetrievalError>> {
        futures::stream::iter(entities.into_iter().map(move |entity| {
            let state = entity.to_entity_state()?;
            let attestation = self.policy_agent.attest_state(self, &state);
            Ok(Attested::opt(state, attestation))
        }))
        .boxed()
    }

    async fn send_subscription(
        &self,
        mut records: ankurah_proto_stream::Records,
        request: proto::NodeRequest,
        auth: Vec<proto::AuthData>,
        connection: ConnectionId,
    ) -> anyhow::Result<()> {
        let peer = request.from;
        let id = request.id.clone();
        let start = async {
            let credentials = self.authorize_request(&auth, &request).await?;
            let proto::NodeRequestBody::SubscribeQuery { query_id, selection, version, known_matches } = request.body else {
                anyhow::bail!("expected subscription")
            };
            let state =
                self.peer_connections.get(&peer).filter(|s| s.connection == Some(connection)).ok_or(RequestError::ConnectionLost)?;
            let credential = credentials.iter().at_most_one().map_err(|_| {
                anyhow!("SubscribeQuery currently requires at most one cdata (this server does not yet accept several per subscribe)")
            })?;
            let (states, opening) = state.subscription_handler.prepare_query(self, query_id, selection, credential, version).await?;
            Ok::<_, anyhow::Error>((credentials, query_id, known_matches, states, opening, Arc::downgrade(&state)))
        };
        let (credentials, query_id, known, states, opening, registration) = match start.await {
            Ok(start) => start,
            Err(error) => {
                records
                    .reply(proto::NodeResponse {
                        from: self.id,
                        to: peer,
                        request_id: id,
                        body: proto::NodeResponseBody::Error(error.to_string()),
                    })
                    .await?;
                return records.finish().await;
            }
        };
        let send = async {
            records.begin_subscription(self.id, peer, &id, query_id).await?;
            let items = self.selection_deltas(&credentials, self.subscription_states(states), known);
            futures::pin_mut!(items);
            let mut first = true;
            while let Some(delta) = items.try_next().await? {
                records.feed_delta(delta).await?;
                if first {
                    records.flush().await?;
                    first = false;
                }
            }
            records.finish().await
        }
        .await;
        if let (Err(_), Some(registration)) = (&send, registration.upgrade()) {
            registration.subscription_handler.discard_failed_opening(query_id, &opening).await;
        }
        send
    }

    async fn send_fetch(
        &self,
        records: &mut ankurah_proto_stream::Records,
        request: proto::NodeRequest,
        auth: Vec<proto::AuthData>,
    ) -> anyhow::Result<()> {
        let peer = request.from;
        let id = request.id.clone();
        let fail = |error: anyhow::Error| proto::NodeResponse {
            from: self.id,
            to: peer,
            request_id: id.clone(),
            body: proto::NodeResponseBody::Error(error.to_string()),
        };
        let cdata = match self.authorize_request(&auth, &request).await {
            Ok(data) => data,
            Err(error) => return records.reply(fail(error)).await,
        };
        let proto::NodeRequestBody::Fetch { selection, known_matches } = request.body else { anyhow::bail!("expected Fetch") };
        let items = match self.fetch_deltas(&cdata, selection, known_matches).await {
            Ok(items) => items,
            Err(error) => return records.reply(fail(error)).await,
        };
        records.begin_fetch(self.id, peer, &id).await?;
        futures::pin_mut!(items);
        let mut first = true;
        while let Some(item) = items.next().await {
            match item {
                Ok(delta) if first => {
                    records.delta(delta).await?;
                    first = false;
                }
                Ok(delta) => records.feed_delta(delta).await?,
                Err(error) if matches!(error.downcast_ref::<RetrievalError>(), Some(RetrievalError::SelectionChanged)) => {
                    return records.selection_changed().await
                }
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// Once a complete, verified transaction passes authorization, publication
    /// must survive a lost reply or a connector cancelling its stream handler.
    /// Reset waits for admitted work via the lifecycle guard.
    async fn commit_received(
        &self,
        request: proto::NodeRequest,
        auth: Vec<proto::AuthData>,
        connection: ConnectionId,
    ) -> anyhow::Result<proto::NodeResponseBody> {
        let credentials = self.authorize_request(&auth, &request).await?;
        if !self.peer_connections.get(&request.from).is_some_and(|s| s.connection == Some(connection)) {
            return Err(RequestError::ConnectionLost.into());
        }
        let guard = self.lifecycle.guard()?;
        let node = self.clone();
        let (done, completion) = oneshot::channel();
        crate::task::spawn(async move {
            let _guard = guard;
            let _ = done.send(node.handle_request(&credentials, request).await);
        });
        completion.await?
    }

    /// Accept only from the current registration. The connector
    /// selects integrity. The node always checks application authorization.
    #[cancel_on_halt]
    pub async fn handle_stream(&self, peer: proto::EntityId, connection: ConnectionId, stream: PeerStream) -> anyhow::Result<()> {
        let state = self.peer_connections.get(&peer).ok_or(RequestError::PeerNotConnected)?;
        anyhow::ensure!(state.connection == Some(connection), "stale peer stream");
        let receiving = state.receiving.clone();
        let mut endpoint = Endpoint::for_peer(state)?;
        let closed = endpoint.closed.clone();
        let exchange = async {
            let (mut incoming, outgoing) = stream.bind(&self.stream_key, &endpoint.key).await?;
            let first = incoming.call(peer, self.id).await?;
            let mut records = outgoing.start().await?;
            let respond = |request: proto::NodeRequest, auth| async move {
                let request_id = request.id.clone();
                let body = self.answer_request(auth, request).await;
                proto::NodeResponse { from: self.id, to: peer, request_id, body }
            };
            match first {
                Some(Call::Update(start)) => {
                    let sequence = receiving.try_lock_owned().map_err(|_| anyhow!("overlapping peer updates"))?;
                    return self.receive_update(peer, start, incoming, records, closed, sequence).await;
                }
                Some(Call::Fetch(start)) => return self.serve_open_fetch(start, incoming, records).await,
                Some(Call::Request(request, auth)) => {
                    // No transaction, subscription or whole-request policy
                    // decision before a complete ending and clean half-close.
                    incoming.finish().await?;
                    if matches!(request.body, proto::NodeRequestBody::SubscribeQuery { .. }) {
                        return self.send_subscription(records, request, auth, connection).await;
                    }
                    if matches!(request.body, proto::NodeRequestBody::Fetch { .. }) {
                        self.send_fetch(&mut records, request, auth).await?;
                    } else if matches!(request.body, proto::NodeRequestBody::CommitTransaction { .. }) {
                        let request_id = request.id.clone();
                        let body = self
                            .commit_received(request, auth, connection)
                            .await
                            .unwrap_or_else(|e| proto::NodeResponseBody::Error(e.to_string()));
                        records.reply(proto::NodeResponse { from: self.id, to: peer, request_id, body }).await?;
                    } else {
                        records.reply(respond(request, auth).await).await?;
                    }
                }
                Some(Call::Lookup(request, auth)) => {
                    records.lookup_reply(respond(request, auth).await).await?;
                    while let Some((request, auth)) = incoming.lookup(peer, self.id).await? {
                        records.lookup_reply(respond(request, auth).await).await?;
                    }
                    incoming.finish().await?;
                }
                None => incoming.finish().await?,
            }
            records.finish().await
        };
        tokio::select! {
            biased;
            _ = endpoint.closed.wait_for(|closed| *closed) => Err(RequestError::ConnectionLost.into()),
            result = exchange => result,
        }
    }
}
