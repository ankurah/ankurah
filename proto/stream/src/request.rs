use super::{decode, encode, proto, record::*, EntityId, Incoming, Records};
use ankurah_stream::EntityView;
use anyhow::{bail, ensure, Result};
use proto::{AuthData, NodeRequest, NodeRequestBody as Body};

impl Records {
    /// The original request remains one policy decision, including every item.
    pub async fn request(self, request: NodeRequest, auth: Vec<AuthData>) -> Result<()> {
        let NodeRequest { id, from, to, body } = request;
        let method = match body {
            Body::Get { .. } => "get",
            Body::GetEvents { .. } => "events",
            Body::CommitTransaction { .. } => "commit",
            Body::SubscribeQuery { .. } => "subscribe",
            Body::Fetch { .. } => "fetch",
        };
        self.0.insert(Request { id: encode(&id)?, from, to, auth: encode(&auth)?, method: method.into() }).await?;
        match body {
            Body::Get { ids } => {
                for entity in ids {
                    self.0.insert(Identity { entity }).await?;
                }
            }
            Body::GetEvents { event_ids } => {
                for id in event_ids {
                    self.0.insert(EventKey { event: encode(&id)? }).await?;
                }
            }
            Body::CommitTransaction { id, events } => {
                self.0.insert(Transaction { id: encode(&id)? }).await?;
                for event in events {
                    self.change(event.payload.entity_id, event.into()).await?;
                }
            }
            Body::SubscribeQuery { query_id, selection, version, known_matches } => {
                self.0.insert(Subscription { query: encode(&query_id)?, version: version.into() }).await?;
                self.selection(selection, known_matches).await?;
            }
            Body::Fetch { selection, known_matches } => self.selection(selection, known_matches).await?,
        }
        self.finish().await
    }

    async fn selection(&self, selection: ankql::ast::Selection<ankql::ast::Resolved>, known: Vec<proto::KnownEntity>) -> Result<()> {
        self.0
            .insert(Selection {
                predicate: encode(&selection.predicate)?,
                order_by: encode(&selection.order_by)?,
                limit: encode(&selection.limit)?,
            })
            .await?;
        for item in known {
            self.0.insert(Known { entity: item.entity_id, head: encode(&item.head)? }).await?;
        }
        Ok(())
    }

    /// An independent, individually authorized read within a duplex exchange.
    pub async fn lookup(&mut self, request: NodeRequest, auth: Vec<AuthData>) -> Result<()> {
        let NodeRequest { id, from, to, body: Body::Get { ids } } = request else { bail!("expected Get") };
        let [entity] = ids[..] else { bail!("expected one identity") };
        self.0.insert(Lookup { from, to, id: encode(&id)?, auth: encode(&auth)?, entity }).await?;
        Ok(())
    }
}

/// A complete request, or the first independent read of an open series.
pub enum Call {
    Request(NodeRequest, Vec<AuthData>),
    Lookup(NodeRequest, Vec<AuthData>),
}

fn lookup(view: EntityView, peer: EntityId, local: EntityId) -> Result<(NodeRequest, Vec<AuthData>)> {
    let Lookup { from, to, id, entity, auth } = view.get()?;
    ensure!((from, to) == (peer, local), "unexpected lookup address");
    Ok((NodeRequest { id: decode(&id)?, from, to, body: Body::Get { ids: vec![entity] } }, decode(&auth)?))
}

impl Incoming {
    pub async fn lookup(&mut self, peer: EntityId, local: EntityId) -> Result<Option<(NodeRequest, Vec<AuthData>)>> {
        self.reader.next().await?.map(|view| lookup(view, peer, local)).transpose()
    }

    pub async fn call(&mut self, peer: EntityId, local: EntityId) -> Result<Option<Call>> {
        let Some(first) = self.reader.next().await? else { return Ok(None) };
        if first.has::<Lookup>()? {
            let (request, auth) = lookup(first, peer, local)?;
            return Ok(Some(Call::Lookup(request, auth)));
        }
        let Request { from, to, id, auth, method } = first.get()?;
        ensure!((from, to) == (peer, local), "unexpected request address");
        let body = match method.as_str() {
            "get" => {
                let mut ids = Vec::new();
                while let Some(item) = self.collected(0).await? {
                    ids.push(item.get::<Identity>()?.entity);
                }
                Body::Get { ids }
            }
            "events" => {
                let mut event_ids = Vec::new();
                while let Some(item) = self.collected(0).await? {
                    event_ids.push(decode(&item.get::<EventKey>()?.event)?);
                }
                Body::GetEvents { event_ids }
            }
            "commit" => {
                let id = decode(&self.required().await?.get::<Transaction>()?.id)?;
                let mut events = Vec::new();
                while let Some(item) = self.collected(0).await? {
                    events.push(item.get::<Change>()?.event()?);
                }
                Body::CommitTransaction { id, events }
            }
            "fetch" | "subscribe" => {
                let subscription = if method == "subscribe" { Some(self.required().await?.get::<Subscription>()?) } else { None };
                let fields = self.required().await?.get::<Selection>()?;
                let selection = ankql::ast::Selection {
                    predicate: decode(&fields.predicate)?,
                    order_by: decode(&fields.order_by)?,
                    limit: decode(&fields.limit)?,
                };
                let mut known_matches = Vec::new();
                while let Some(item) = self.collected(0).await? {
                    let Known { entity, head } = item.get()?;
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
