//! One projection per entity. A request number identifies an appearance only
//! for the life of a call. The host separately invalidates cached revisions.
use super::models::*;
use crate::{id, records, runtime::wire::ready, Error, ExtensionResult, Message};
use ankurah::stream::SigningKey;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Batch {
    pub locale: String,
    pub entities: Vec<Projection>,
    pub missing: Vec<Missing>,
    pub media: Vec<MediaSlot>,
    pub requests: Vec<Appearance>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Answer {
    Presented(Shown),
    Declined(Declined),
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Line {
    Words(Words),
    Rule,
    /// Kept for counting and correlation only. The host omits this line.
    Unknown,
}
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Reply {
    pub answers: Vec<Answer>,
    pub lines: Vec<(Row, Line)>,
}

impl Message for Batch {
    type Envelope = PresentBatch;
    fn into_envelope(self, key: &SigningKey) -> ExtensionResult<PresentBatch> {
        ready(async {
            let writer = records::writer(key)?;
            for entity in self.entities {
                writer.insert(entity).await?;
            }
            for absent in self.missing {
                writer.insert(absent).await?;
            }
            for media in self.media {
                writer.insert(media).await?;
            }
            for request in self.requests {
                writer.insert(request).await?;
            }
            Ok(PresentBatch { locale: self.locale, records: writer.finish().await.map_err(|e| e.error)? })
        })
    }
    fn from_envelope(value: PresentBatch) -> ExtensionResult<Self> {
        let mut batch = Batch { locale: value.locale, ..Self::default() };
        for record in records::read(&value.records)? {
            if record.parts.len() != 1 {
                return Err(Error::Incompatible);
            }
            if record.is::<Projection>() {
                batch.entities.push(record.get()?);
            } else if record.is::<Missing>() {
                batch.missing.push(record.get()?);
            } else if record.is::<MediaSlot>() {
                batch.media.push(record.get()?);
            } else if record.is::<Appearance>() {
                batch.requests.push(record.get()?);
            } else {
                return Err(Error::Unsupported);
            }
        }
        Ok(batch)
    }
}

impl Message for Reply {
    type Envelope = PresentReply;
    fn into_envelope(self, key: &SigningKey) -> ExtensionResult<PresentReply> {
        ready(async {
            let writer = records::writer(key)?;
            for answer in self.answers {
                match answer {
                    Answer::Presented(shown) => {
                        writer.insert(shown).await?;
                    }
                    Answer::Declined(decline) => {
                        writer.insert(decline).await?;
                    }
                }
            }
            for (row, line) in self.lines {
                match line {
                    Line::Rule => {
                        writer.insert((row, Rule {})).await?;
                    }
                    Line::Words(words) => {
                        writer.insert((row, words)).await?;
                    }
                    Line::Unknown => return Err(Error::Unsupported),
                }
            }
            Ok(PresentReply { records: writer.finish().await.map_err(|e| e.error)? })
        })
    }
    fn from_envelope(value: PresentReply) -> ExtensionResult<Self> {
        let mut reply = Reply::default();
        for record in records::read(&value.records)? {
            if record.parts.len() == 1 && record.is::<Shown>() {
                reply.answers.push(Answer::Presented(record.get()?));
            } else if record.parts.len() == 1 && record.is::<Declined>() {
                reply.answers.push(Answer::Declined(record.get()?));
            } else if record.parts.len() == 2 && record.is::<Row>() {
                let line = if record.is::<Words>() {
                    Line::Words(record.get()?)
                } else if record.is::<Rule>() {
                    record.get::<Rule>()?;
                    Line::Rule
                } else if record.parts.iter().any(|p| p.id != id::<Row>() && p.must_understand)
                    || record.is::<Shown>()
                    || record.is::<Declined>()
                {
                    return Err(Error::Unsupported);
                } else {
                    Line::Unknown
                };
                reply.lines.push((record.get()?, line));
            } else {
                return Err(Error::Unsupported);
            }
        }
        reply.lines.sort_by_key(|(r, _)| (r.request, r.position));
        Ok(reply)
    }
}

pub(super) fn validate(batch: &Batch, _: &()) -> ExtensionResult<()> {
    let mut entities = BTreeSet::new();
    let mut requests = BTreeSet::new();
    let mut missing = BTreeSet::new();
    if batch.requests.is_empty()
        || batch.requests.len() > 64
        || batch.entities.len() > 64
        || batch.locale.len() > 128
        || batch.media.len() > 256
        || batch.missing.len() > 256
    {
        return Err(Error::Budget);
    }
    for projection in &batch.entities {
        if !entities.insert(projection.entity) {
            return Err(Error::Message("duplicate projection"));
        }
    }
    for req in &batch.requests {
        if !entities.contains(&req.entity)
            || !requests.insert(req.request)
            || req.variant.is_empty()
            || req.label.len() > 400
            || req.variant.len() > 128
        {
            return Err(Error::Message("invalid appearance"));
        }
    }
    if entities.iter().any(|id| !batch.requests.iter().any(|req| req.entity == *id)) {
        return Err(Error::Message("unrequested projection"));
    }
    for m in &batch.missing {
        if !entities.contains(&m.entity)
            || !missing.insert((m.entity, m.component))
            || !matches!(m.reason.as_str(), "not-a-member" | "not-held-here" | "not-permitted")
        {
            return Err(Error::Message("invalid missing component"));
        }
    }
    for slot in &batch.media {
        if !entities.contains(&slot.entity) || missing.contains(&(slot.entity, slot.component)) {
            return Err(Error::Denied);
        }
    }
    Ok(())
}

fn text(value: &str) -> ExtensionResult<usize> {
    if value.chars().count() > 400 {
        return Err(Error::Budget);
    }
    Ok(value.len())
}

pub(super) fn correlate(batch: &Batch, reply: &Reply) -> ExtensionResult<()> {
    let mut pending: BTreeMap<_, _> = batch.requests.iter().map(|r| (r.request, r)).collect();
    let mut cards = BTreeMap::new();
    let mut positions = BTreeSet::new();
    for answer in &reply.answers {
        match answer {
            Answer::Declined(d) => {
                pending.remove(&d.request).ok_or(Error::Stale)?;
                text(&d.reason)?;
            }
            Answer::Presented(s) => {
                let req = pending.remove(&s.request).ok_or(Error::Stale)?;
                if s.name.is_empty() || s.name.contains(['\r', '\n']) {
                    return Err(Error::Message("invalid name"));
                }
                let bytes = text(&s.name)? + text(s.under_name.as_deref().unwrap_or_default())?;
                match (s.media_component, s.media_property) {
                    (None, None) => (),
                    (Some(component), Some(property)) if batch.media.contains(&MediaSlot { entity: req.entity, component, property }) => (),
                    _ => return Err(Error::Denied),
                }
                if !req.name_only {
                    cards.insert(s.request, bytes);
                } else if s.under_name.is_some() || s.media_component.is_some() {
                    return Err(Error::Denied);
                }
            }
        }
    }
    if !pending.is_empty() {
        return Err(Error::Message("unanswered request"));
    }
    for (row, line) in &reply.lines {
        let bytes = cards.get_mut(&row.request).ok_or(Error::Stale)?;
        if !(0..16).contains(&row.position) || !positions.insert((row.request, row.position)) {
            return Err(Error::Budget);
        }
        if let Line::Words(w) = line {
            *bytes += text(&w.text)?;
        }
        if *bytes > 8192 {
            return Err(Error::Budget);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use ankurah::Component;
    #[derive(Debug, Component)]
    #[component(no_core, no_ffi, must_understand, mint = "../../mints/render/variant.evpack")]
    struct Variant {
        key: String,
        title: String,
    }

    #[test]
    fn only_an_unrecognized_optional_row_case_is_skipped() -> ExtensionResult<()> {
        for mode in 0..3 {
            let bytes = ready(async {
                let w = records::writer(&crate::codec_key())?;
                let row = Row { request: 12, position: 4 };
                let hint = super::super::Variant { key: "x".into(), title: "x".into() };
                match mode {
                    0 => {
                        w.insert((row, hint)).await?;
                    }
                    1 => {
                        w.insert((row, Variant { key: "x".into(), title: "x".into() })).await?;
                    }
                    _ => {
                        w.insert(hint).await?;
                    }
                }
                Ok(w.finish().await.map_err(|e| e.error)?)
            })?;
            let decoded = Reply::from_envelope(PresentReply { records: bytes });
            if mode == 0 {
                assert_eq!(decoded?.lines[0].1, Line::Unknown);
            } else {
                assert!(decoded.is_err());
            }
        }
        Ok(())
    }
}
