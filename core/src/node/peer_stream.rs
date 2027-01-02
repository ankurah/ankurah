//! A connector opens and accepts byte streams. Only the node holds the signing
//! key, authorizes complete operations and interprets verified records.
use super::*;
use crate::connector::{ConnectionId, PeerStream};
use ankurah_proto_stream::{Call, VerifyingKey};
use futures::{Stream, StreamExt};

fn failed(error: anyhow::Error) -> RequestError { RequestError::SendError(error.into()) }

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
    pub(super) async fn request_on_stream(
        &self,
        connection: Arc<PeerState<PA::ContextData>>,
        request: proto::NodeRequest,
        auth: Vec<proto::AuthData>,
    ) -> Result<proto::NodeResponseBody, RequestError> {
        let endpoint = Endpoint::for_peer(connection).map_err(failed)?;
        let id = request.id.clone();
        let peer = request.to;
        let mut closed = endpoint.closed.clone();
        tokio::select! {
            biased;
            _ = closed.wait_for(|closed| *closed) => Err(RequestError::ConnectionLost),
            result = async {
                let (incoming, outgoing) = endpoint.open().await?.bind(&self.stream_key, &endpoint.key).await.map_err(failed)?;
                let send = async { outgoing.start().await?.request(request, auth).await };
                let (_, reply) = futures::try_join!(send, incoming.reply(peer, self.id, &id)).map_err(failed)?;
                Ok(reply)
            } => result,
        }
    }

    /// Read arbitrary identities over one open exchange. Each identity is a
    /// complete Get for policy purposes. The producer can wait for an earlier
    /// result before yielding another ID. A failed exchange never rolls back
    /// results already handed to the consumer.
    #[cancel_on_halt]
    pub async fn get_stream<C, I, F, Fut>(&self, peer: proto::EntityId, credentials: &C, ids: I, mut consume: F) -> Result<(), RequestError>
    where
        C: Iterable<PA::ContextData> + Sync,
        I: Stream<Item = proto::EntityId> + Send,
        F: FnMut(proto::GetResult) -> Fut + Send,
        Fut: std::future::Future<Output = Result<(), RequestError>> + Send,
    {
        let connection = self.peer_connections.get(&peer).ok_or(RequestError::PeerNotConnected)?;
        let endpoint = Endpoint::for_peer(connection).map_err(failed)?;
        let mut closed = endpoint.closed.clone();
        let exchange = async {
            let (mut incoming, outgoing) = endpoint.open().await?.bind(&self.stream_key, &endpoint.key).await.map_err(failed)?;
            // Rendezvous on the next identity. Only correlation data waits
            // here, and a stalled consumer stops pulling from the producer.
            let (sent, mut expected) = tokio::sync::mpsc::channel(1);
            let send = async move {
                let mut records = outgoing.start().await.map_err(failed)?;
                futures::pin_mut!(ids);
                while let Some(entity) = ids.next().await {
                    let (request, auth) = self.prepare_request(peer, credentials, proto::NodeRequestBody::Get { ids: vec![entity] })?;
                    sent.send((request.id.clone(), entity)).await.map_err(|_| RequestError::ConnectionLost)?;
                    records.lookup(request, auth).await.map_err(failed)?;
                }
                drop(sent);
                records.finish().await.map_err(failed)
            };
            let receive = async {
                loop {
                    // Pull one correlation while reading its reply. That leaves space
                    // for the next request even while the first reply is in flight.
                    let (expected, reply) =
                        futures::try_join!(async { Ok(expected.recv().await) }, incoming.lookup_reply(peer, self.id)).map_err(failed)?;
                    let (entity, result) = match (expected, reply) {
                        (None, None) => break,
                        (Some((sent, entity)), Some((id, result))) if sent == id => (entity, result.map_err(RequestError::ServerError)?),
                        _ => return Err(RequestError::ServerError("missing or uncorrelated lookup result".into())),
                    };
                    if result.entity_id() != entity {
                        return Err(RequestError::ServerError("wrong lookup identity".into()));
                    }
                    if let proto::GetResult::Found(state) = &result {
                        self.policy_agent.validate_received_state(self, &peer, state)?;
                    }
                    consume(result).await?;
                }
                incoming.finish().await.map_err(failed)
            };
            futures::try_join!(send, receive)?;
            Ok(())
        };
        tokio::select! {
            biased;
            _ = closed.wait_for(|closed| *closed) => Err(RequestError::ConnectionLost),
            result = exchange => result,
        }
    }

    // Apply only verified, complete entity deltas. As in the batch applier,
    // a bad entity does not stop valid siblings. Truncation never reports
    // success and previously verified peers' data is not rolled back.
    #[cancel_on_halt]
    pub(super) async fn apply_fetch_stream(
        &self,
        connection: Arc<PeerState<PA::ContextData>>,
        request: proto::NodeRequest,
        auth: Vec<proto::AuthData>,
        cdata: &Vec<PA::ContextData>,
    ) -> Result<(), RetrievalError> {
        use crate::error::ApplyError;
        let endpoint = Endpoint::for_peer(connection).map_err(failed)?;
        let id = request.id.clone();
        let peer = request.to;
        let mut closed = endpoint.closed.clone();
        let exchange = async {
            let (mut incoming, outgoing) = endpoint.open().await?.bind(&self.stream_key, &endpoint.key).await.map_err(failed)?;
            outgoing.start().await.map_err(failed)?.request(request, auth).await.map_err(failed)?;
            if let Some(error) = incoming.begin_fetch(peer, self.id, &id).await.map_err(failed)? {
                incoming.finish().await.map_err(failed)?;
                return Err(RetrievalError::Other(error));
            }
            let state_getter = LocalStateGetter::new(self.storage.clone());
            let mut errors = Vec::new();
            while let Some(delta) = incoming.delta().await.map_err(failed)? {
                // Releases the per-entity event cache with its bridge.
                let getter = CachedEventGetter::new(self, cdata);
                match applier::NodeApplier::apply_deltas(self, &peer, vec![delta], &getter, &state_getter).await {
                    Ok(()) => {}
                    Err(ApplyError::Items(items)) => errors.extend(items),
                    Err(error) => return Err(error.into()),
                }
            }
            incoming.finish().await.map_err(failed)?;
            if errors.is_empty() {
                Ok(())
            } else {
                Err(ApplyError::Items(errors).into())
            }
        };
        tokio::select! {
            biased;
            _ = closed.wait_for(|closed| *closed) => Err(RequestError::ConnectionLost.into()),
            result = exchange => result,
        }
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
        while let Some(item) = items.next().await {
            records.delta(item?).await?;
        }
        Ok(())
    }

    /// Accept only from the current registration. Stream signatures prove
    /// continuity with Presence, never the right to read or to write.
    #[cancel_on_halt]
    pub async fn handle_stream(&self, peer: proto::EntityId, connection: ConnectionId, stream: PeerStream) -> anyhow::Result<()> {
        let state = self.peer_connections.get(&peer).ok_or(RequestError::PeerNotConnected)?;
        anyhow::ensure!(state.connection == Some(connection), "stale peer stream");
        let mut endpoint = Endpoint::for_peer(state)?;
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
                Some(Call::Request(request, auth)) => {
                    // No transaction, subscription or whole-request policy
                    // decision before the final signature and clean half-close.
                    incoming.finish().await?;
                    if matches!(request.body, proto::NodeRequestBody::Fetch { .. }) {
                        self.send_fetch(&mut records, request, auth).await?;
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
