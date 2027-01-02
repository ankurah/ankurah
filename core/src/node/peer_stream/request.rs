//! One typed opening per operation. The policy input stays private to the
//! signer and receiver. Callers send members and read individual outcomes.
use super::exchange::{Replies, WriteRequest};
use super::*;
use ankurah_proto_stream::{Incoming, Member, Records, Replies as Response};
use async_trait::async_trait;
use futures::{future::BoxFuture, stream, FutureExt};
use proto::{EntityId, NodeRequestBody as Body};

#[async_trait]
pub trait PeerRequest: Send + Sized + 'static {
    type Input: Send + 'static;
    type Output: Send + 'static;
    #[doc(hidden)]
    async fn start<SE: StorageEngine + 'static, PA: PolicyAgent>(
        self,
        opening: Opening<SE, PA>,
    ) -> Result<RequestStream<Self::Input, Self::Output>, RequestError>;
}

pub struct Opening<SE, PA: PolicyAgent> {
    pub(super) node: Node<SE, PA>,
    pub(super) peer: EntityId,
    pub(super) credentials: Vec<PA::ContextData>,
    pub(super) connection: Weak<PeerState<PA::ContextData>>,
    pub(super) wire: Option<(Incoming, Records)>,
    pub(super) closed: tokio::sync::watch::Receiver<bool>,
    pub(super) streaming_fetch: bool,
}

impl<SE: StorageEngine + 'static, PA: PolicyAgent> Node<SE, PA> {
    /// Establish an exchange. Supply only the operation metadata here. Write
    /// members with SinkExt::send and half-close with SinkExt::close. Poll
    /// the stream through its end to verify completion. Bulk producers and
    /// consumers should run concurrently using [RequestStream::with_inputs]
    /// or [RequestStream::split]. Check [RequestStream::requires_close]
    /// before waiting for a reply while the writer is open.
    #[cancel_on_halt]
    pub async fn request<C: Iterable<PA::ContextData> + Sync, R: PeerRequest>(
        &self,
        peer: EntityId,
        credentials: &C,
        operation: R,
    ) -> Result<RequestStream<R::Input, R::Output>, RequestError> {
        let state = self.peer_connections.get(&peer).ok_or(RequestError::PeerNotConnected)?;
        let mut closed = state.closed.subscribe();
        let streaming_fetch = state.streaming_fetch;
        let connection = Arc::downgrade(&state);
        let endpoint = if state.sender.streams().is_some() { Some(Endpoint::for_peer(state).map_err(failed)?) } else { None };
        let registration = closed.clone();
        let open = async move {
            let wire = match endpoint {
                Some(endpoint) => {
                    let (incoming, outgoing) = endpoint.open().await?.bind(&self.stream_key, &endpoint.key).await.map_err(failed)?;
                    Some((incoming, outgoing.start().await.map_err(failed)?))
                }
                None => None,
            };
            operation
                .start(Opening {
                    node: self.clone(),
                    peer,
                    credentials: credentials.iterable().cloned().collect(),
                    connection,
                    wire,
                    closed: registration,
                    streaming_fetch,
                })
                .await
        };
        tokio::select! {
            biased;
            _ = closed.wait_for(|closed| *closed) => Err(RequestError::ConnectionLost),
            result = open => result,
        }
    }
}

// A complete-list signer needs the members in memory. Other signers send
// records directly even when the peer must wait for EOF to act on them.
enum Input<SE, PA: PolicyAgent> {
    Direct { records: Records, incoming: Incoming, request_id: proto::RequestId, peer: EntityId, local: EntityId },
    Collect { opening: Opening<SE, PA>, body: Body, bytes: u64 },
}
type ReplyFuture = BoxFuture<'static, Result<Response, RequestError>>;
struct Writer<SE, PA: PolicyAgent, I> {
    input: Input<SE, PA>,
    encode: fn(I) -> Member,
    response: oneshot::Sender<ReplyFuture>,
}

#[async_trait]
impl<SE: StorageEngine + 'static, PA: PolicyAgent, I: Send + serde::Serialize + 'static> WriteRequest<I> for Writer<SE, PA, I> {
    async fn write(&mut self, item: I, _more_ready: bool) -> Result<(), RequestError> {
        if self.response.is_closed() {
            return Err(RequestError::ConnectionLost);
        }
        match &mut self.input {
            Input::Direct { records, .. } => tokio::select! {
                _ = self.response.closed() => Err(RequestError::ConnectionLost),
                result = records.member((self.encode)(item)) => result.map_err(failed),
            },
            Input::Collect { body, bytes, .. } => {
                *bytes = bytes.saturating_add(bincode::serialized_size(&item).map_err(|e| failed(e.into()))?);
                if *bytes > ankurah_proto_stream::COLLECT_BYTES {
                    return Err(failed(anyhow!("collected request exceeds byte limit")));
                }
                match (body, (self.encode)(item)) {
                    (Body::Get { ids }, Member::Id(id)) => ids.push(id),
                    (Body::GetEvents { event_ids }, Member::EventId(id)) => event_ids.push(id),
                    (Body::CommitTransaction { events, .. }, Member::Event(event)) => events.push(event),
                    (Body::SubscribeQuery { known_matches, .. } | Body::Fetch { known_matches, .. }, Member::Head(head)) => {
                        known_matches.push(head)
                    }
                    _ => return Err(failed(anyhow!("unexpected request member"))),
                }
                Ok(())
            }
        }
    }
    async fn finish(self: Box<Self>) -> Result<(), RequestError> {
        let mut output = *self;
        let send = async move {
            let (incoming, peer, local, request_id) = match output.input {
                Input::Direct { records, incoming, peer, local, request_id } => {
                    records.finish().await.map_err(failed)?;
                    (incoming, peer, local, request_id)
                }
                Input::Collect { opening, body, .. } => {
                    let (request, auth) = opening.node.prepare_request(opening.peer, &opening.credentials, body)?;
                    let id = request.id.clone();
                    let Some((incoming, records)) = opening.wire else {
                        // Only the simulator and message-only test peers reach here.
                        let connection = opening.connection.upgrade().ok_or(RequestError::ConnectionLost)?;
                        let (tx, rx) = oneshot::channel();
                        connection.pending_requests.insert(id.clone(), tx);
                        let pending = Pending { connection: opening.connection, id };
                        connection.send_message(proto::NodeMessage::Request { auth, request })?;
                        return Ok(async move {
                            let _pending = pending;
                            let body = rx.await.map_err(|_| RequestError::InternalChannelClosed)??;
                            Response::try_from(body).map_err(failed)
                        }
                        .boxed());
                    };
                    records.signed_request(request, auth).await.map_err(failed)?;
                    (incoming, opening.peer, opening.node.id, id)
                }
            };
            Ok::<ReplyFuture, RequestError>(async move { incoming.replies(peer, local, &request_id).await.map_err(failed) }.boxed())
        };
        let response = tokio::select! {
            biased;
            _ = output.response.closed() => return Err(RequestError::ConnectionLost),
            result = send => result?,
        };
        output.response.send(response).map_err(|_| RequestError::ConnectionLost)
    }
}

struct Pending<CD: ContextData> {
    connection: Weak<PeerState<CD>>,
    id: proto::RequestId,
}
impl<CD: ContextData> Drop for Pending<CD> {
    fn drop(&mut self) {
        if let Some(state) = self.connection.upgrade() {
            state.pending_requests.remove(&self.id);
        }
    }
}

impl<SE: StorageEngine + 'static, PA: PolicyAgent> Opening<SE, PA> {
    pub(super) async fn after_close<I: Send + serde::Serialize + 'static, O: Send + 'static>(
        mut self,
        body: Body,
        encode: fn(I) -> Member,
        decode: impl FnOnce(Response) -> Result<Replies<O>, RequestError> + Send + 'static,
    ) -> Result<RequestStream<I, O>, RequestError> {
        let lifecycle = self.node.lifecycle.clone();
        let closed = self.closed.clone();
        let direct = self.node.policy_agent.request_auth_ignores_members() || crate::schema::request_bypasses_policy(&body);
        let input = if let Some((incoming, mut records)) = self.wire.take_if(|_| direct) {
            let (request, auth) = self.node.prepare_request(self.peer, &self.credentials, body)?;
            records.request_header(&request, &auth).await.map_err(failed)?;
            Input::Direct { records, incoming, request_id: request.id, peer: self.peer, local: self.node.id }
        } else {
            Input::Collect { opening: self, body, bytes: 0 }
        };
        let (tx, rx) = oneshot::channel::<ReplyFuture>();
        let replies = stream::once(async move {
            match rx.await.map_err(|_| RequestError::ConnectionLost)?.await? {
                Response::Error(message) => Err(RequestError::ServerError(message)),
                reply => decode(reply),
            }
        })
        .try_flatten()
        .boxed();
        Ok(RequestStream::new(Writer { input, encode, response: tx }, replies, true, lifecycle, closed))
    }
}

pub(super) fn unexpected() -> RequestError { RequestError::ServerError("unexpected peer reply or correlation ID".into()) }

#[async_trait]
impl PeerRequest for proto::CommitTransaction {
    type Input = proto::Attested<proto::Event>;
    type Output = proto::TransactionId;
    async fn start<SE: StorageEngine + 'static, PA: PolicyAgent>(
        self,
        open: Opening<SE, PA>,
    ) -> Result<RequestStream<Self::Input, Self::Output>, RequestError> {
        open.after_close(Body::CommitTransaction { id: self.id.clone(), events: vec![] }, Member::Event, move |reply| match reply {
            Response::Committed(id) if id == self.id => Ok(stream::iter([Ok(id)]).boxed()),
            _ => Err(unexpected()),
        })
        .await
    }
}

#[async_trait]
impl PeerRequest for proto::SubscribeQuery {
    type Input = proto::KnownEntity;
    type Output = proto::EntityDelta;
    async fn start<SE: StorageEngine + 'static, PA: PolicyAgent>(
        self,
        open: Opening<SE, PA>,
    ) -> Result<RequestStream<Self::Input, Self::Output>, RequestError> {
        let Self { query_id, selection, version } = self;
        open.after_close(Body::SubscribeQuery { query_id, selection, version, known_matches: vec![] }, Member::Head, move |reply| {
            match reply {
                Response::Subscribed(id, deltas) if id == query_id => Ok(deltas.map_err(failed).boxed()),
                _ => Err(unexpected()),
            }
        })
        .await
    }
}
