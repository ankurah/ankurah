use super::{decode, encode, proto, record::*, EntityId, Incoming, Records};
use ankurah_stream::EntityView;
use anyhow::{bail, ensure, Result};
use proto::{
    Attested, DeltaContent, EntityDelta, Event, EventFragment, GetResult, NodeResponse, NodeResponseBody as Body, RequestId, StateFragment,
};

impl Change {
    pub(super) fn event(self) -> Result<Attested<Event>> {
        let fragment =
            EventFragment { body: decode(&self.body)?, parent: decode(&self.parent)?, attestations: decode(&self.attestations)? };
        Ok((self.entity, fragment).into())
    }
}

impl Snapshot {
    fn from_state(entity: EntityId, state: StateFragment) -> Result<Self> {
        Ok(Self {
            entity,
            buffers: encode(&state.state.state_buffers)?,
            memberships: encode(&state.state.memberships)?,
            head: encode(&state.state.head)?,
            attestations: encode(&state.attestations)?,
        })
    }

    fn state(self) -> Result<StateFragment> {
        Ok(StateFragment {
            state: proto::State {
                state_buffers: decode(&self.buffers)?,
                memberships: decode(&self.memberships)?,
                head: decode(&self.head)?,
            },
            attestations: decode(&self.attestations)?,
        })
    }
}

impl Records {
    pub(super) async fn change(&self, entity: EntityId, event: EventFragment) -> Result<()> {
        self.0
            .insert(Change {
                entity,
                body: encode(&event.body)?,
                parent: encode(&event.parent)?,
                attestations: encode(&event.attestations)?,
            })
            .await?;
        Ok(())
    }

    pub async fn delta(&mut self, delta: EntityDelta) -> Result<()> {
        let entity = delta.entity_id;
        match delta.content {
            DeltaContent::StateSnapshot { state } => {
                self.0.insert(Snapshot::from_state(entity, state)?).await?;
            }
            DeltaContent::StateAndRelation { state, relation } => {
                self.0.insert((Snapshot::from_state(entity, state)?, Proof { assertion: encode(&relation)? })).await?;
            }
            DeltaContent::EventBridge { events } => {
                self.0.insert(Bridge { entity, count: events.len().try_into()? }).await?;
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
                self.0.insert(Snapshot::from_state(entity, state.into())?).await?;
            }
            _ => {
                self.0.insert(Unavailable { entity, denied: matches!(result, GetResult::AccessDenied(_)) }).await?;
            }
        }
        Ok(())
    }

    /// A single signed record contains both correlation and the decision.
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
            Body::Error(message) => {
                self.0.insert((header, Failure { message })).await?;
            }
            _ => bail!("expected a single lookup result"),
        }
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
                    self.delta(delta).await?;
                }
            }
            Body::Fetch(deltas) => {
                for delta in deltas {
                    self.delta(delta).await?;
                }
            }
            Body::Success => {}
            Body::Error(message) => {
                self.0.insert(Failure { message }).await?;
            }
        }
        Ok(())
    }
}

fn result(view: EntityView) -> Result<GetResult> {
    if view.has::<Snapshot>()? {
        let item: Snapshot = view.get()?;
        return Ok(GetResult::Found((item.entity, item.state()?).into()));
    }
    let Unavailable { entity, denied } = view.get()?;
    Ok(if denied { GetResult::AccessDenied(entity) } else { GetResult::NotFound(entity) })
}

impl Incoming {
    pub async fn delta(&mut self) -> Result<Option<EntityDelta>> {
        let Some(view) = self.reader.next().await? else { return Ok(None) };
        let delta = if view.has::<Bridge>()? {
            let Bridge { entity, count } = view.get()?;
            let start = self.reader.bytes_read();
            let mut events = Vec::new();
            for _ in 0..usize::try_from(count)? {
                let event = self.collected(start).await?.ok_or_else(|| anyhow::anyhow!("incomplete bridge"))?.get::<Change>()?.event()?;
                ensure!(event.payload.entity_id == entity, "bridge names another entity");
                events.push(event.into());
            }
            EntityDelta { entity_id: entity, content: DeltaContent::EventBridge { events } }
        } else if view.has::<Proof>()? {
            let (item, proof): (Snapshot, Proof) = view.get()?;
            EntityDelta {
                entity_id: item.entity,
                content: DeltaContent::StateAndRelation { state: item.state()?, relation: decode(&proof.assertion)? },
            }
        } else {
            let item: Snapshot = view.get()?;
            EntityDelta { entity_id: item.entity, content: DeltaContent::StateSnapshot { state: item.state()? } }
        };
        Ok(Some(delta))
    }

    async fn header(&mut self, peer: EntityId, local: EntityId, request: &RequestId) -> Result<String> {
        let Reply { from, to, id, method } = self.required().await?.get()?;
        ensure!((from, to) == (peer, local) && decode::<RequestId>(&id)? == *request, "unexpected reply");
        Ok(method)
    }

    /// Check the response address and request ID before releasing any deltas.
    pub async fn begin_fetch(&mut self, peer: EntityId, local: EntityId, request: &RequestId) -> Result<Option<String>> {
        match self.header(peer, local, request).await?.as_str() {
            "fetch" => Ok(None),
            "error" => Ok(Some(self.required().await?.get::<Failure>()?.message)),
            _ => bail!("unexpected fetch reply"),
        }
    }

    /// Keep reading while the request producer is idle, including peer resets.
    pub async fn lookup_reply(&mut self, peer: EntityId, local: EntityId) -> Result<Option<(RequestId, Result<GetResult, String>)>> {
        let Some(view) = self.reader.next().await? else { return Ok(None) };
        let (header, result) = if view.has::<Snapshot>()? {
            let (header, item): (Reply, Snapshot) = view.get()?;
            (header, Ok(GetResult::Found((item.entity, item.state()?).into())))
        } else if view.has::<Failure>()? {
            let (header, failure): (Reply, Failure) = view.get()?;
            (header, Err(failure.message))
        } else {
            let (header, Unavailable { entity, denied }): (Reply, Unavailable) = view.get()?;
            (header, Ok(if denied { GetResult::AccessDenied(entity) } else { GetResult::NotFound(entity) }))
        };
        ensure!((header.from, header.to) == (peer, local) && header.method == "lookup", "unexpected lookup reply");
        Ok(Some((decode(&header.id)?, result)))
    }

    pub async fn reply(mut self, peer: EntityId, local: EntityId, request: &RequestId) -> Result<Body> {
        let method = self.header(peer, local, request).await?;
        let body = match method.as_str() {
            "get" => {
                let mut results = Vec::new();
                while let Some(view) = self.collected(0).await? {
                    results.push(result(view)?);
                }
                Body::Get(results)
            }
            "events" => {
                let mut events = Vec::new();
                while let Some(view) = self.collected(0).await? {
                    events.push(view.get::<Change>()?.event()?);
                }
                Body::GetEvents(events)
            }
            "committed" => Body::CommitComplete { id: decode(&self.required().await?.get::<Transaction>()?.id)? },
            "subscribed" | "fetch" => {
                let query = if method == "subscribed" {
                    let sub = self.required().await?.get::<Subscribed>()?;
                    Some(decode(&sub.query)?)
                } else {
                    None
                };
                let mut deltas = Vec::new();
                while let Some(delta) = self.delta().await? {
                    ensure!(self.reader.bytes_read() <= super::COLLECT_BYTES, "collected response exceeds byte limit");
                    deltas.push(delta);
                }
                match query {
                    Some(query_id) => Body::QuerySubscribed { query_id, deltas },
                    None => Body::Fetch(deltas),
                }
            }
            "success" => Body::Success,
            "error" => Body::Error(self.required().await?.get::<Failure>()?.message),
            _ => bail!("unknown reply method"),
        };
        self.finish().await?;
        Ok(body)
    }
}
