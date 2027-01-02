//! Each live notification has its own opening, members and end.
//! Applications are acknowledged in order on the reverse half of the same stream.
use super::{decode, encode, proto, record::*, EntityId, Incoming, Records};
use ankurah_stream::{EntityView, Ref};
use anyhow::{ensure, Result};
use proto::{SubscriptionUpdateItem, UpdateContent, UpdateId};

pub struct UpdateStart {
    pub id: UpdateId,
    // One reactor notification retains event fragments and change metadata.
    // A new header resets this accounting. State payloads are consumed per member.
    retained: u64,
    root: Ref<Update>,
}

pub struct UpdateWriter {
    records: Records,
    root: Ref<Update>,
}

impl Records {
    pub async fn open_update(self, from: EntityId, to: EntityId, id: &UpdateId) -> Result<UpdateWriter> {
        let root = self.0.insert(Update { from, to, id: encode(id)? }).await?.r();
        Ok(UpdateWriter { records: self, root })
    }

    pub async fn update_receipt(&mut self, from: EntityId, to: EntityId, id: &UpdateId, error: Option<String>) -> Result<()> {
        let header = Update { from, to, id: encode(id)? };
        if let Some(message) = error {
            self.0.insert((header, Failure { message })).await?;
        } else {
            self.0.insert(header).await?;
        }
        Ok(())
    }
}

impl UpdateWriter {
    pub async fn send(&mut self, item: SubscriptionUpdateItem) -> Result<()> {
        let entity = item.entity_id;
        let (state, events) = match item.content {
            UpdateContent::StateAndEvent(state, events) => (Some(state), events),
            UpdateContent::EventOnly(events) => (None, events),
        };
        let member =
            UpdateMember { update: self.root, entity, count: events.len().try_into()?, relevance: encode(&item.predicate_relevance)? };
        if let Some(state) = state {
            self.records.0.insert_deferred((member, Snapshot::from_state(entity, state)?), super::WINDOW).await?;
        } else {
            self.records.0.insert_deferred(member, super::WINDOW).await?;
        }
        for event in events {
            self.records.change(entity, event).await?;
        }
        self.records.flush().await
    }

    pub async fn finish(self) -> Result<Records> {
        self.records.0.insert(UpdateEnd { update: self.root }).await?;
        Ok(self.records)
    }
}

impl UpdateStart {
    pub(super) fn read(first: EntityView, peer: EntityId, local: EntityId) -> Result<Self> {
        let root = first.identity().reference();
        let Update { from, to, id } = first.into_components()?;
        ensure!((from, to) == (peer, local), "unexpected update address");
        Ok(Self { id: decode(&id)?, root, retained: 0 })
    }

    pub async fn member(&mut self, incoming: &mut Incoming) -> Result<Option<SubscriptionUpdateItem>> {
        let start = incoming.reader.bytes_read();
        let view = incoming.required().await?;
        if view.has::<UpdateEnd>()? {
            ensure!(view.into_components::<UpdateEnd>()?.update == self.root, "ending names another update");
            return Ok(None);
        }
        let (member, snapshot) = if view.has::<Snapshot>()? {
            let (member, snapshot): (UpdateMember, Snapshot) = view.into_components()?;
            ensure!(member.entity == snapshot.entity, "update state names another entity");
            (member, Some(snapshot.state()?))
        } else {
            let member = view.into_components::<UpdateMember>()?;
            (member, None)
        };
        let UpdateMember { update, entity, count, relevance } = member;
        ensure!(update == self.root, "member does not refer to this update");
        let event_start = incoming.reader.bytes_read();
        let mut events = Vec::new();
        for _ in 0..usize::try_from(count)? {
            let event = incoming
                .collected(start)
                .await?
                .ok_or_else(|| anyhow::anyhow!("incomplete update"))?
                .into_components::<Change>()?
                .event()?;
            ensure!(event.payload.entity_id == entity, "update event names another entity");
            events.push(event.into());
        }
        let bytes = incoming.reader.bytes_read() - event_start + std::mem::size_of::<SubscriptionUpdateItem>() as u64;
        self.retained = self.retained.saturating_add(bytes);
        ensure!(self.retained <= super::COLLECT_BYTES, "pending live notification exceeds collection limit");
        let content = match snapshot {
            Some(state) => UpdateContent::StateAndEvent(state, events),
            None => UpdateContent::EventOnly(events),
        };
        Ok(Some(SubscriptionUpdateItem { entity_id: entity, content, predicate_relevance: decode(&relevance)? }))
    }
}

impl Incoming {
    pub async fn next_update(&mut self, peer: EntityId, local: EntityId) -> Result<Option<UpdateStart>> {
        self.reader.next().await?.map(|view| UpdateStart::read(view, peer, local)).transpose()
    }

    pub async fn next_receipt(&mut self, peer: EntityId, local: EntityId) -> Result<Option<(UpdateId, Option<String>)>> {
        let Some(view) = self.reader.next().await? else { return Ok(None) };
        let (header, error) = if view.has::<Failure>()? {
            let (header, failure): (Update, Failure) = view.into_components()?;
            (header, Some(failure.message))
        } else {
            (view.into_components::<Update>()?, None)
        };
        ensure!((header.from, header.to) == (peer, local), "unexpected update receipt address");
        Ok(Some((decode(&header.id)?, error)))
    }
}
