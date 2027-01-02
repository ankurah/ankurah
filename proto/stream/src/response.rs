use super::{decode, encode, proto, record::*, EntityId, Incoming, Records};
use ankurah_stream::EntityView;
use anyhow::{bail, ensure, Result};
use proto::{
    Attested, DeltaContent, EntityDelta, Event, EventFragment, GetResult, NodeResponse, NodeResponseBody as Body, RequestId, StateFragment,
};

use serde_bytes::{ByteBuf, Bytes};
use std::collections::BTreeMap;

pub enum LookupReply {
    Entity(GetResult),
    Event(Option<Attested<Event>>),
}

impl Change {
    fn from_event(entity: EntityId, event: EventFragment) -> Result<Self> {
        Ok(Change { entity, body: encode(&event.body)?, parent: encode(&event.parent)?, attestations: encode(&event.attestations)? })
    }

    pub(super) fn event(self) -> Result<Attested<Event>> {
        let fragment =
            EventFragment { body: decode(&self.body)?, parent: decode(&self.parent)?, attestations: decode(&self.attestations)? };
        Ok((self.entity, fragment).into())
    }
}

// Bincode encodes a byte slice and a sequence of u8 identically. Ask Serde
// to copy each backend buffer as a block instead of visiting every byte.
fn encode_buffers(state: &proto::StateBuffers) -> Result<Vec<u8>> {
    let buffers: BTreeMap<_, _> = state.iter().map(|(key, bytes)| (key, Bytes::new(bytes))).collect();
    encode(&buffers)
}

fn decode_buffers(field: &[u8]) -> Result<proto::StateBuffers> {
    let buffers: BTreeMap<String, ByteBuf> = decode(field)?;
    Ok(proto::StateBuffers(buffers.into_iter().map(|(key, bytes)| (key, bytes.into_vec())).collect()))
}

impl Snapshot {
    pub(super) fn from_state(entity: EntityId, state: StateFragment) -> Result<Self> {
        Ok(Self {
            entity,
            buffers: encode_buffers(&state.state.state_buffers)?,
            memberships: encode(&state.state.memberships)?,
            head: encode(&state.state.head)?,
            attestations: encode(&state.attestations)?,
        })
    }

    pub(super) fn state(self) -> Result<StateFragment> {
        Ok(StateFragment {
            state: proto::State {
                state_buffers: decode_buffers(&self.buffers)?,
                memberships: decode(&self.memberships)?,
                head: decode(&self.head)?,
            },
            attestations: decode(&self.attestations)?,
        })
    }
}

impl Records {
    pub(super) async fn change(&self, entity: EntityId, event: EventFragment) -> Result<()> {
        self.0.insert_deferred(Change::from_event(entity, event)?, super::WINDOW).await?;
        Ok(())
    }

    pub async fn delta(&mut self, delta: EntityDelta) -> Result<()> {
        self.feed_delta(delta).await?;
        self.flush().await
    }

    /// Share a checkpoint across ready results and the records of a single bridge.
    pub async fn feed_delta(&mut self, delta: EntityDelta) -> Result<()> {
        let entity = delta.entity_id;
        match delta.content {
            DeltaContent::StateSnapshot { state } => {
                self.0.insert_deferred(Snapshot::from_state(entity, state)?, super::WINDOW).await?;
            }
            DeltaContent::StateAndRelation { state, relation } => {
                self.0
                    .insert_deferred((Snapshot::from_state(entity, state)?, Proof { assertion: encode(&relation)? }), super::WINDOW)
                    .await?;
            }
            DeltaContent::EventBridge { events } => {
                self.0.insert_deferred(Bridge { entity, count: events.len().try_into()? }, super::WINDOW).await?;
                for event in events {
                    self.change(entity, event).await?;
                }
            }
        }
        Ok(())
    }

    async fn result(&self, result: GetResult) -> Result<()> {
        let entity = result.entity_id();
        match result {
            GetResult::Found(state) => {
                self.0.insert_deferred(Snapshot::from_state(entity, state.into())?, super::WINDOW).await?;
            }
            _ => {
                self.0.insert_deferred(Unavailable { entity, denied: matches!(result, GetResult::AccessDenied(_)) }, super::WINDOW).await?;
            }
        }
        Ok(())
    }

    /// A single record contains both correlation and the decision.
    /// There is no extra flush or round trip between the two.
    pub async fn lookup_reply(&mut self, response: NodeResponse) -> Result<()> {
        let NodeResponse { request_id, from, to, body } = response;
        let header = Reply { from, to, id: encode(&request_id)?, method: "lookup".into() };
        match body {
            Body::Get(mut items) if items.len() == 1 => {
                let result = items.pop().unwrap();
                let entity = result.entity_id();
                match result {
                    GetResult::Found(state) => self.0.insert((header, Snapshot::from_state(entity, state.into())?)).await?,
                    _ => self.0.insert((header, Unavailable { entity, denied: matches!(result, GetResult::AccessDenied(_)) })).await?,
                };
            }
            Body::GetEvents(mut events) if events.len() <= 1 => {
                if let Some(event) = events.pop() {
                    self.0.insert((header, Change::from_event(event.payload.entity_id, event.into())?)).await?;
                } else {
                    self.0.insert(Reply { method: "event-unavailable".into(), ..header }).await?;
                }
            }
            Body::Error(message) => {
                self.0.insert((header, Failure { message })).await?;
            }
            _ => bail!("expected a single lookup result"),
        }
        Ok(())
    }

    pub async fn begin_subscription(&mut self, from: EntityId, to: EntityId, id: &RequestId, query_id: proto::QueryId) -> Result<()> {
        self.0.insert(Reply { from, to, id: encode(id)?, method: "subscribed".into() }).await?;
        self.0.insert(Subscribed { query: encode(&query_id)? }).await?;
        Ok(())
    }

    /// Start a Fetch response. Each following delta is independently consumable.
    pub async fn begin_fetch(&mut self, from: EntityId, to: EntityId, id: &RequestId) -> Result<()> {
        self.0.insert(Reply { from, to, id: encode(id)?, method: "fetch".into() }).await?;
        Ok(())
    }

    pub async fn reply(&mut self, response: NodeResponse) -> Result<()> {
        let NodeResponse { request_id, from, to, body } = response;
        let method = match body {
            Body::Get(_) => "get",
            Body::GetEvents(_) => "events",
            Body::CommitComplete { .. } => "committed",
            Body::QuerySubscribed { .. } => "subscribed",
            Body::Fetch(_) => "fetch",
            Body::Success => "success",
            Body::Error(_) => "error",
        };
        self.0.insert(Reply { from, to, id: encode(&request_id)?, method: method.into() }).await?;
        match body {
            Body::Get(results) => {
                for result in results {
                    self.result(result).await?;
                }
            }
            Body::GetEvents(events) => {
                for event in events {
                    self.change(event.payload.entity_id, event.into()).await?;
                }
            }
            Body::CommitComplete { id } => {
                self.0.insert(Transaction { id: encode(&id)? }).await?;
            }
            Body::QuerySubscribed { query_id, deltas } => {
                self.0.insert(Subscribed { query: encode(&query_id)? }).await?;
                for delta in deltas {
                    self.feed_delta(delta).await?;
                }
            }
            Body::Fetch(deltas) => {
                for delta in deltas {
                    self.feed_delta(delta).await?;
                }
            }
            Body::Success => {}
            Body::Error(message) => {
                self.0.insert(Failure { message }).await?;
            }
        }
        self.flush().await
    }
}

fn result(view: EntityView) -> Result<GetResult> {
    if view.has::<Snapshot>()? {
        let item: Snapshot = view.into_components()?;
        return Ok(GetResult::Found((item.entity, item.state()?).into()));
    }
    let Unavailable { entity, denied } = view.into_components()?;
    Ok(if denied { GetResult::AccessDenied(entity) } else { GetResult::NotFound(entity) })
}

impl Incoming {
    pub async fn delta(&mut self) -> Result<Option<EntityDelta>> {
        let Some(view) = self.reader.next().await? else { return Ok(None) };
        Ok(Some(self.read_delta(view).await?))
    }

    pub(super) async fn read_delta(&mut self, view: EntityView) -> Result<EntityDelta> {
        if view.has::<Failure>()? {
            let failure = view.into_components::<Failure>()?;
            ensure!(failure.message == super::fetch::SelectionChanged.to_string(), "unexpected delta failure");
            return Err(super::fetch::SelectionChanged.into());
        }
        let delta = if view.has::<Bridge>()? {
            let Bridge { entity, count } = view.into_components()?;
            let start = self.reader.bytes_read();
            let mut events = Vec::new();
            for _ in 0..usize::try_from(count)? {
                let event = self
                    .collected(start)
                    .await?
                    .ok_or_else(|| anyhow::anyhow!("incomplete bridge"))?
                    .into_components::<Change>()?
                    .event()?;
                ensure!(event.payload.entity_id == entity, "bridge names another entity");
                events.push(event.into());
            }
            EntityDelta { entity_id: entity, content: DeltaContent::EventBridge { events } }
        } else if view.has::<Proof>()? {
            let (item, proof): (Snapshot, Proof) = view.into_components()?;
            EntityDelta {
                entity_id: item.entity,
                content: DeltaContent::StateAndRelation { state: item.state()?, relation: decode(&proof.assertion)? },
            }
        } else {
            let item: Snapshot = view.into_components()?;
            EntityDelta { entity_id: item.entity, content: DeltaContent::StateSnapshot { state: item.state()? } }
        };
        Ok(delta)
    }

    async fn header(&mut self, peer: EntityId, local: EntityId, request: &RequestId) -> Result<String> {
        let Reply { from, to, id, method } = self.required().await?.into_components()?;
        ensure!((from, to) == (peer, local) && decode::<RequestId>(&id)? == *request, "unexpected reply");
        Ok(method)
    }

    /// Check the response address and request ID before releasing any deltas.
    pub async fn begin_fetch(&mut self, peer: EntityId, local: EntityId, request: &RequestId) -> Result<Option<String>> {
        match self.header(peer, local, request).await?.as_str() {
            "fetch" => Ok(None),
            "error" => Ok(Some(self.required().await?.into_components::<Failure>()?.message)),
            _ => bail!("unexpected fetch reply"),
        }
    }

    /// Keep reading while the request producer is idle, including peer resets.
    pub async fn lookup_reply(&mut self, peer: EntityId, local: EntityId) -> Result<Option<(RequestId, Result<LookupReply, String>)>> {
        let Some(view) = self.reader.next().await? else { return Ok(None) };
        let (header, result) = if view.has::<Snapshot>()? {
            let (header, item): (Reply, Snapshot) = view.into_components()?;
            (header, Ok(LookupReply::Entity(GetResult::Found((item.entity, item.state()?).into()))))
        } else if view.has::<Change>()? {
            let (header, item): (Reply, Change) = view.into_components()?;
            (header, Ok(LookupReply::Event(Some(item.event()?))))
        } else if view.has::<Failure>()? {
            let (header, failure): (Reply, Failure) = view.into_components()?;
            (header, Err(failure.message))
        } else if view.has::<Unavailable>()? {
            let (header, Unavailable { entity, denied }): (Reply, Unavailable) = view.into_components()?;
            (header, Ok(LookupReply::Entity(if denied { GetResult::AccessDenied(entity) } else { GetResult::NotFound(entity) })))
        } else {
            let header: Reply = view.into_components()?;
            (header, Ok(LookupReply::Event(None)))
        };
        let method = if matches!(result, Ok(LookupReply::Event(None))) { "event-unavailable" } else { "lookup" };
        ensure!((header.from, header.to) == (peer, local) && header.method == method, "unexpected lookup reply");
        Ok(Some((decode(&header.id)?, result)))
    }

    /// Check the reply header, then deliver results as their integrity mode permits.
    /// Acknowledgements and errors are only final after a clean ending.
    pub async fn replies(mut self, peer: EntityId, local: EntityId, request: &RequestId) -> Result<Replies> {
        let method = self.header(peer, local, request).await?;
        let terminal = match method.as_str() {
            "get" => return Ok(Replies::Get(self.items(result))),
            "events" => return Ok(Replies::GetEvents(self.items(|view| view.into_components::<Change>()?.event()))),
            "committed" => Replies::Committed(decode(&self.required().await?.into_components::<Transaction>()?.id)?),
            "subscribed" => {
                let sub = self.required().await?.into_components::<Subscribed>()?;
                return Ok(Replies::Subscribed(decode(&sub.query)?, self.deltas()));
            }
            "fetch" => return Ok(Replies::Fetch(self.deltas())),
            "error" => Replies::Error(self.required().await?.into_components::<Failure>()?.message),
            _ => bail!("unexpected reply method"),
        };
        self.finish().await?;
        Ok(terminal)
    }

    fn items<T: Send + 'static>(self, parse: fn(EntityView) -> Result<T>) -> Items<T> {
        stream::try_unfold(self, move |mut input| async move {
            if let Some(view) = input.reader.next().await? {
                return Ok(Some((parse(view)?, input)));
            }
            input.finish().await?;
            Ok(None)
        })
        .boxed()
    }

    fn deltas(self) -> Items<EntityDelta> {
        stream::try_unfold(self, |mut input| async move {
            match input.delta().await {
                Ok(Some(delta)) => Ok(Some((delta, input))),
                Err(error) if !error.is::<super::fetch::SelectionChanged>() => Err(error),
                end => {
                    input.finish().await?;
                    end?;
                    Ok(None)
                }
            }
        })
        .boxed()
    }
}

use futures::{
    stream::{self, BoxStream},
    StreamExt,
};
type Items<T> = BoxStream<'static, Result<T>>;

pub enum Replies {
    Get(Items<GetResult>),
    GetEvents(Items<Attested<Event>>),
    Committed(proto::TransactionId),
    Subscribed(proto::QueryId, Items<EntityDelta>),
    Fetch(Items<EntityDelta>),
    Error(String),
}

// The deterministic simulator supplies the same typed outcomes in one message.
impl TryFrom<Body> for Replies {
    type Error = anyhow::Error;
    fn try_from(body: Body) -> Result<Self> {
        Ok(match body {
            Body::Get(items) => Self::Get(stream::iter(items.into_iter().map(Ok)).boxed()),
            Body::GetEvents(items) => Self::GetEvents(stream::iter(items.into_iter().map(Ok)).boxed()),
            Body::CommitComplete { id } => Self::Committed(id),
            Body::QuerySubscribed { query_id, deltas } => Self::Subscribed(query_id, stream::iter(deltas.into_iter().map(Ok)).boxed()),
            Body::Fetch(deltas) => Self::Fetch(stream::iter(deltas.into_iter().map(Ok)).boxed()),
            Body::Error(message) => Self::Error(message),
            Body::Success => bail!("unexpected untyped success"),
        })
    }
}
