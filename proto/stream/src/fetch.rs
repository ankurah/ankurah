//! A Fetch entry point followed by members that refer to it.
//! Only the entry point's identity has to outlive the first read.
use super::{decode, encode, proto, record::*, EntityId, Incoming, Records};
use ankurah_stream::{EntityView, Ref};
use anyhow::{ensure, Result};
use proto::{AuthData, KnownEntity, NodeRequest, NodeRequestBody, RequestId};

/// A terminal failure. Re-open the selection with fresh local heads.
#[derive(Debug)]
pub struct SelectionChanged;

impl std::fmt::Display for SelectionChanged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("fetch-selection-changed") }
}

impl std::error::Error for SelectionChanged {}

pub struct FetchInput {
    records: Records,
    root: Ref<Request>,
}

pub struct FetchStart {
    pub request: NodeRequest,
    pub auth: Vec<AuthData>,
    root: Ref<Request>,
}

#[derive(Debug)]
pub enum FetchItem {
    Delta(proto::EntityDelta),
    /// No visible change. Does not disclose whether a filtered entity exists.
    NoDelta(EntityId),
}

impl FetchItem {
    pub fn entity_id(&self) -> EntityId {
        match self {
            Self::Delta(delta) => delta.entity_id,
            Self::NoDelta(id) => *id,
        }
    }
}

impl Records {
    /// Publish the selection and its authorization as a single insertion.
    pub async fn open_fetch(self, request: NodeRequest, auth: Vec<AuthData>) -> Result<FetchInput> {
        let NodeRequest { id, from, to, body: NodeRequestBody::Fetch { selection, known_matches } } = request else {
            anyhow::bail!("expected Fetch")
        };
        ensure!(known_matches.is_empty(), "send known heads through the fetch writer");
        let header = Request { id: encode(&id)?, from, to, auth: encode(&auth)?, method: "fetch".into() };
        let query = Selection::from_selection(selection)?;
        let root = self.0.insert_entry_point((header, query)).await?.r();
        Ok(FetchInput { records: self, root })
    }

    pub async fn accept_fetch(&mut self, from: EntityId, to: EntityId, id: &RequestId) -> Result<()> {
        self.0.insert_entry_point(Reply { from, to, id: encode(id)?, method: "fetch".into() }).await?;
        Ok(())
    }

    pub async fn selection_changed(&mut self) -> Result<()> {
        self.0.insert(Failure { message: SelectionChanged.to_string() }).await?;
        Ok(())
    }

    pub async fn feed_no_delta(&mut self, entity: EntityId) -> Result<()> {
        self.0.insert_deferred(NoDelta { entity }, super::WINDOW).await?;
        Ok(())
    }
}

impl FetchInput {
    pub async fn send(&mut self, known: KnownEntity) -> Result<()> {
        self.feed(known).await?;
        self.records.flush().await
    }
    /// A ready producer may share a flush. Finish the run with send or finish.
    pub async fn feed(&mut self, known: KnownEntity) -> Result<()> {
        self.records
            .0
            .insert_deferred(FetchMember { fetch: self.root, entity: known.entity_id, head: encode(&known.head)? }, super::WINDOW)
            .await?;
        Ok(())
    }
    pub async fn finish(self) -> Result<()> { self.records.finish().await }
}

impl FetchStart {
    pub(super) fn read(first: EntityView, peer: EntityId, local: EntityId) -> Result<Self> {
        let root = first.identity().reference();
        let (Request { from, to, id, auth, method }, fields): (Request, Selection) = first.into_components()?;
        ensure!((from, to) == (peer, local) && method == "fetch", "invalid fetch entry point");
        let request = NodeRequest {
            id: decode(&id)?,
            from,
            to,
            body: NodeRequestBody::Fetch { selection: fields.into_selection()?, known_matches: Vec::new() },
        };
        Ok(Self { request, auth: decode(&auth)?, root })
    }

    pub async fn member(&self, input: &mut Incoming) -> Result<Option<KnownEntity>> {
        let Some(item) = input.reader.next().await? else { return Ok(None) };
        let FetchMember { fetch, entity, head } = item.into_components()?;
        ensure!(fetch == self.root, "member does not refer to this fetch");
        Ok(Some(KnownEntity { entity_id: entity, head: decode(&head)? }))
    }
}

impl Incoming {
    pub async fn fetch_accepted(&mut self, peer: EntityId, local: EntityId, id: &RequestId) -> Result<Option<String>> {
        let error = self.begin_fetch(peer, local, id).await?;
        ensure!(error.is_some() || self.reader.entry_point().is_some(), "missing fetch reply entry point");
        Ok(error)
    }

    pub async fn fetch_item(&mut self) -> Result<Option<FetchItem>> {
        let Some(view) = self.reader.next().await? else { return Ok(None) };
        if view.has::<NoDelta>()? {
            return Ok(Some(FetchItem::NoDelta(view.into_components::<NoDelta>()?.entity)));
        }
        Ok(Some(FetchItem::Delta(self.read_delta(view).await?)))
    }
}
