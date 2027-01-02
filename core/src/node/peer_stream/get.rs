//! A lookup series admits one independently authorized identity per record.
use super::exchange::WriteRequest;
use super::request::{unexpected, Opening};
use super::*;
use ankurah_proto_stream::{LookupReply, Member, Records, Replies};
use async_trait::async_trait;
use futures::stream;
use proto::{EntityId, EventId, EventResult, GetResult, NodeRequestBody as Body, RequestId};
use tokio::sync::mpsc;

struct Lookups<SE, PA: PolicyAgent, I> {
    node: Node<SE, PA>,
    peer: EntityId,
    credentials: Vec<PA::ContextData>,
    records: Records,
    request: fn(I) -> Body,
    sent: mpsc::Sender<(RequestId, I)>,
    finished: oneshot::Sender<()>,
}

#[async_trait]
impl<SE: StorageEngine + 'static, PA: PolicyAgent, I: Send + Clone + 'static> WriteRequest<I> for Lookups<SE, PA, I> {
    async fn write(&mut self, id: I, _more_ready: bool) -> Result<(), RequestError> {
        let (request, auth) = self.node.prepare_request(self.peer, &self.credentials, (self.request)(id.clone()))?;
        self.sent.send((request.id.clone(), id)).await.map_err(|_| RequestError::ConnectionLost)?;
        tokio::select! {
            _ = self.sent.closed() => Err(RequestError::ConnectionLost),
            result = self.records.lookup(request, auth) => result.map_err(failed),
        }
    }
    async fn finish(self: Box<Self>) -> Result<(), RequestError> {
        let mut output = *self;
        drop(output.sent);
        tokio::select! {
            biased;
            _ = output.finished.closed() => return Err(RequestError::ConnectionLost),
            result = output.records.finish() => result.map_err(failed)?,
        }
        output.finished.send(()).map_err(|_| RequestError::ConnectionLost)
    }
}

impl<SE: StorageEngine + 'static, PA: PolicyAgent> Opening<SE, PA> {
    fn lookups<I: Send + Clone + 'static, O: Send + 'static>(
        self,
        request: fn(I) -> Body,
        decode: fn(I, LookupReply) -> Result<O, RequestError>,
    ) -> Result<RequestStream<I, O>, RequestError> {
        let (incoming, records) = self.wire.ok_or(RequestError::PeerNotConnected)?;
        let peer = self.peer;
        let node = self.node;
        let lifecycle = node.lifecycle.clone();
        let (sent, expected) = mpsc::channel(64 * 1024 / std::mem::size_of::<(RequestId, I)>());
        let (done, finished) = oneshot::channel();
        let writer = Lookups { node: node.clone(), peer, credentials: self.credentials, records, request, sent, finished: done };
        let replies = stream::try_unfold(
            (incoming, expected, Some(finished), node),
            move |(mut incoming, mut expected, mut finished, node)| async move {
                let reply = exchange::read_or_cancel(&mut finished, incoming.lookup_reply(peer, node.id)).await?;
                match (expected.try_recv(), reply) {
                    (Err(mpsc::error::TryRecvError::Disconnected), None) => {
                        if let Some(done) = finished {
                            done.await.map_err(|_| RequestError::ConnectionLost)?;
                        }
                        incoming.finish().await.map_err(failed)?;
                        Ok(None)
                    }
                    (Ok((sent, id)), Some((received, result))) if sent == received => {
                        let result = result.map_err(RequestError::ServerError)?;
                        if let LookupReply::Entity(GetResult::Found(state)) = &result {
                            node.policy_agent.validate_received_state(&node, &peer, state)?;
                        }
                        let item = decode(id, result)?;
                        Ok(Some((item, (incoming, expected, finished, node))))
                    }
                    _ => Err(unexpected()),
                }
            },
        )
        .boxed();
        Ok(RequestStream::new(writer, replies, false, lifecycle, self.closed))
    }
}

#[async_trait]
impl PeerRequest for proto::Get {
    type Input = EntityId;
    type Output = GetResult;
    async fn start<SE: StorageEngine + 'static, PA: PolicyAgent>(
        self,
        open: Opening<SE, PA>,
    ) -> Result<RequestStream<EntityId, GetResult>, RequestError> {
        if open.wire.is_none() {
            return proto::GetBatch.start(open).await;
        }
        open.lookups(
            |id| Body::Get { ids: vec![id] },
            |id, reply| match reply {
                LookupReply::Entity(item) if item.entity_id() == id => Ok(item),
                _ => Err(unexpected()),
            },
        )
    }
}

#[async_trait]
impl PeerRequest for proto::GetEvents {
    type Input = EventId;
    type Output = EventResult;
    async fn start<SE: StorageEngine + 'static, PA: PolicyAgent>(
        self,
        open: Opening<SE, PA>,
    ) -> Result<RequestStream<EventId, EventResult>, RequestError> {
        if open.wire.is_none() {
            return open
                .after_close(Body::GetEvents { event_ids: vec![] }, Member::EventId, |reply| match reply {
                    Replies::GetEvents(events) => Ok(events.map_ok(EventResult::Found).map_err(failed).boxed()),
                    _ => Err(unexpected()),
                })
                .await;
        }
        open.lookups(
            |id| Body::GetEvents { event_ids: vec![id] },
            |id, reply| match reply {
                LookupReply::Event(Some(item)) if item.payload.id() == id => Ok(EventResult::Found(item)),
                LookupReply::Event(None) => Ok(EventResult::Unavailable(id)),
                _ => Err(unexpected()),
            },
        )
    }
}

#[async_trait]
impl PeerRequest for proto::GetBatch {
    type Input = EntityId;
    type Output = GetResult;
    async fn start<SE: StorageEngine + 'static, PA: PolicyAgent>(
        self,
        open: Opening<SE, PA>,
    ) -> Result<RequestStream<EntityId, GetResult>, RequestError> {
        open.after_close(Body::Get { ids: vec![] }, Member::Id, |reply| match reply {
            Replies::Get(results) => Ok(results.map_err(failed).boxed()),
            _ => Err(unexpected()),
        })
        .await
    }
}
