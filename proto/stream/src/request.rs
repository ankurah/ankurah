use super::{decode, encode, proto, record::*, EntityId, Incoming, Records};
use ankurah_stream::EntityView;
use anyhow::{bail, ensure, Result};
use proto::{AuthData, NodeRequest, NodeRequestBody as Body};

/// Individual input records for operations authorized or executed at EOF.
pub enum Member {
    Id(EntityId),
    EventId(proto::EventId),
    Event(proto::Attested<proto::Event>),
    Head(proto::KnownEntity),
}

impl Records {
    /// Send only the operation metadata. Complete-list signers use the same
    /// encoder after their policy has signed the assembled request.
    pub async fn request_header(&mut self, request: &NodeRequest, auth: &[AuthData]) -> Result<()> {
        let NodeRequest { id, from, to, body } = request;
        let method = match body {
            Body::Get { .. } => "get",
            Body::GetEvents { .. } => "events",
            Body::CommitTransaction { .. } => "commit",
            Body::SubscribeQuery { .. } => "subscribe",
            Body::Fetch { .. } => "fetch",
        };
        self.0.insert(Request { id: encode(id)?, from: *from, to: *to, auth: encode(auth)?, method: method.into() }).await?;
        match body {
            Body::CommitTransaction { id, .. } => {
                self.0.insert(Transaction { id: encode(id)? }).await?;
            }
            Body::SubscribeQuery { query_id, selection, version, .. } => {
                self.0.insert(Subscription { query: encode(query_id)?, version: (*version).into() }).await?;
                self.0.insert(Selection::from_selection(selection.clone())?).await?;
            }
            Body::Fetch { selection, .. } => {
                self.0.insert(Selection::from_selection(selection.clone())?).await?;
            }
            _ => {}
        }
        Ok(())
    }

    pub async fn member(&mut self, item: Member) -> Result<()> {
        match item {
            Member::Id(entity) => {
                self.0.insert_deferred(Identity { entity }, super::WINDOW).await?;
            }
            Member::EventId(id) => {
                self.0.insert_deferred(EventKey { event: encode(&id)? }, super::WINDOW).await?;
            }
            Member::Event(event) => self.change(event.payload.entity_id, event.into()).await?,
            Member::Head(item) => {
                self.0.insert_deferred(Known { entity: item.entity_id, head: encode(&item.head)? }, super::WINDOW).await?;
            }
        }
        Ok(())
    }

    pub async fn signed_request(mut self, request: NodeRequest, auth: Vec<AuthData>) -> Result<()> {
        self.request_header(&request, &auth).await?;
        match request.body {
            Body::Get { ids } => {
                for id in ids {
                    self.member(Member::Id(id)).await?;
                }
            }
            Body::GetEvents { event_ids } => {
                for id in event_ids {
                    self.member(Member::EventId(id)).await?;
                }
            }
            Body::CommitTransaction { events, .. } => {
                for event in events {
                    self.member(Member::Event(event)).await?;
                }
            }
            Body::Fetch { known_matches, .. } | Body::SubscribeQuery { known_matches, .. } => {
                for head in known_matches {
                    self.member(Member::Head(head)).await?;
                }
            }
        }
        self.finish().await
    }

    /// An independent, individually authorized read within a duplex exchange.
    pub async fn lookup(&mut self, request: NodeRequest, auth: Vec<AuthData>) -> Result<()> {
        let NodeRequest { id, from, to, body } = request;
        let id = encode(&id)?;
        let auth = encode(&auth)?;
        match body {
            Body::Get { ids } => {
                let [entity] = ids[..] else { bail!("expected one identity") };
                self.0.insert(Lookup { from, to, id, auth, entity }).await?;
            }
            Body::GetEvents { event_ids } => {
                let [event] = event_ids.as_slice() else { bail!("expected one event ID") };
                self.0.insert((Request { from, to, id, auth, method: "event".into() }, EventKey { event: encode(event)? })).await?;
            }
            _ => bail!("expected an identity or event lookup"),
        }
        Ok(())
    }
}

/// A complete request, a Fetch entry point or the first read of an open lookup series.
pub enum Call {
    Update(super::UpdateStart),
    Fetch(super::FetchStart),
    Request(NodeRequest, Vec<AuthData>),
    Lookup(NodeRequest, Vec<AuthData>),
}

fn lookup(view: EntityView, peer: EntityId, local: EntityId) -> Result<(NodeRequest, Vec<AuthData>)> {
    if view.has::<EventKey>()? {
        let (Request { from, to, id, auth, method }, EventKey { event }): (Request, EventKey) = view.into_components()?;
        ensure!((from, to) == (peer, local) && method == "event", "invalid event lookup");
        return Ok((
            NodeRequest { id: decode(&id)?, from, to, body: Body::GetEvents { event_ids: vec![decode(&event)?] } },
            decode(&auth)?,
        ));
    }
    let Lookup { from, to, id, entity, auth } = view.into_components()?;
    ensure!((from, to) == (peer, local), "unexpected lookup address");
    Ok((NodeRequest { id: decode(&id)?, from, to, body: Body::Get { ids: vec![entity] } }, decode(&auth)?))
}

impl Incoming {
    pub async fn lookup(&mut self, peer: EntityId, local: EntityId) -> Result<Option<(NodeRequest, Vec<AuthData>)>> {
        self.reader.next().await?.map(|view| lookup(view, peer, local)).transpose()
    }

    pub async fn call(&mut self, peer: EntityId, local: EntityId) -> Result<Option<Call>> {
        let Some(first) = self.reader.next().await? else { return Ok(None) };
        if first.has::<Update>()? {
            ensure!(self.reader.entry_point().is_none(), "unexpected live stream entry point");
            return Ok(Some(Call::Update(super::UpdateStart::read(first, peer, local)?)));
        }
        if self.reader.entry_point().is_some() {
            return Ok(Some(Call::Fetch(super::FetchStart::read(first, peer, local)?)));
        }
        if first.has::<Lookup>()? || first.has::<EventKey>()? {
            let (request, auth) = lookup(first, peer, local)?;
            return Ok(Some(Call::Lookup(request, auth)));
        }
        let Request { from, to, id, auth, method } = first.into_components()?;
        ensure!((from, to) == (peer, local), "unexpected request address");
        let body = match method.as_str() {
            "get" => {
                let mut ids = Vec::new();
                while let Some(item) = self.collected(0).await? {
                    ids.push(item.into_components::<Identity>()?.entity);
                }
                Body::Get { ids }
            }
            "events" => {
                let mut event_ids = Vec::new();
                while let Some(item) = self.collected(0).await? {
                    event_ids.push(decode(&item.into_components::<EventKey>()?.event)?);
                }
                Body::GetEvents { event_ids }
            }
            "commit" => {
                let id = decode(&self.required().await?.into_components::<Transaction>()?.id)?;
                let mut events = Vec::new();
                while let Some(item) = self.collected(0).await? {
                    events.push(item.into_components::<Change>()?.event()?);
                }
                Body::CommitTransaction { id, events }
            }
            "fetch" | "subscribe" => {
                let subscription =
                    if method == "subscribe" { Some(self.required().await?.into_components::<Subscription>()?) } else { None };
                let fields = self.required().await?.into_components::<Selection>()?;
                let selection = fields.into_selection()?;
                let mut known_matches = Vec::new();
                while let Some(item) = self.collected(0).await? {
                    let Known { entity, head } = item.into_components()?;
                    known_matches.push(proto::KnownEntity { entity_id: entity, head: decode(&head)? });
                }
                match subscription {
                    Some(s) => {
                        Body::SubscribeQuery { query_id: decode(&s.query)?, version: s.version.try_into()?, selection, known_matches }
                    }
                    None => Body::Fetch { selection, known_matches },
                }
            }
            _ => bail!("unknown request method"),
        };
        Ok(Some(Call::Request(NodeRequest { id: decode(&id)?, from, to, body }, decode(&auth)?)))
    }
}

type Query = ankql::ast::Selection<ankql::ast::Resolved>;

impl Selection {
    pub(super) fn from_selection(selection: Query) -> Result<Self> {
        Ok(Self { predicate: encode(&selection.predicate)?, order_by: encode(&selection.order_by)?, limit: encode(&selection.limit)? })
    }

    pub(super) fn into_selection(self) -> Result<Query> {
        Ok(Query { predicate: decode(&self.predicate)?, order_by: decode(&self.order_by)?, limit: decode(&self.limit)? })
    }
}
