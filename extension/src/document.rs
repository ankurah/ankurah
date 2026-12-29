//! A description is an ordered, bounded, signed Ankurah Stream. Keep the
//! original bytes for forwarding even when local execution is unsupported.
use crate::{
    wire::ready, Contract, Description, EntityId, Error, ExtensionType, Field, Membership, Payload, Result as ExtensionResult, ValueType,
    Verb, MAX_DESCRIPTION,
};
use ankurah_derive::Component;
use ankurah_stream::{BaseComponent, EntityIdentity, Event, Graph, Limits, Reader, SigningKey, Writer};
use std::collections::{BTreeMap, HashSet, VecDeque};

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(stream_path = "::ankurah_stream", must_understand, no_ffi, mint = "../mints/description/catalog.evpack")]
struct Catalog {
    version: i64,
    instance: EntityId,
}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(stream_path = "::ankurah_stream", must_understand, no_ffi, mint = "../mints/description/requirement.evpack")]
struct Requirement {
    capability: EntityId,
}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(stream_path = "::ankurah_stream", must_understand, no_ffi, mint = "../mints/description/type-entry.evpack")]
struct TypeEntry {
    kind: EntityId,
}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(stream_path = "::ankurah_stream", must_understand, no_ffi, mint = "../mints/description/verb-entry.evpack")]
struct VerbEntry {
    verb: EntityId,
}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(stream_path = "::ankurah_stream", must_understand, no_ffi, mint = "../mints/description/shape.evpack")]
struct Shape {
    contract: EntityId,
    opaque: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(stream_path = "::ankurah_stream", must_understand, no_ffi, mint = "../mints/description/member.evpack")]
struct Member {
    component: EntityId,
    optional: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(stream_path = "::ankurah_stream", must_understand, no_ffi, mint = "../mints/description/field-entry.evpack")]
struct FieldEntry {
    property: EntityId,
    logical_type: String,
    backend: String,
    optional: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(stream_path = "::ankurah_stream", no_ffi, mint = "../mints/description/metadata.evpack")]
struct Metadata {
    kind: EntityId,
    records: Vec<u8>,
}

fn limits() -> Limits {
    Limits {
        frame_bytes: MAX_DESCRIPTION,
        total_bytes: MAX_DESCRIPTION as u64,
        entities: 2048,
        components: 2048,
        properties: 8192,
        signatures: 1,
        definitions: 256,
    }
}

fn spelling(t: ValueType) -> &'static str {
    use ValueType::*;
    match t {
        I16 => "i16",
        I32 => "i32",
        I64 => "i64",
        F64 => "f64",
        Bool => "bool",
        String => "string",
        Ref => "entityid",
        Object => "object",
        Binary => "binary",
        Json => "json",
    }
}

impl Description {
    /// The key signs the inner Stream. Publisher trust is checked separately
    /// over the entire release, including these exact bytes.
    pub fn document(&self, key: &SigningKey) -> ExtensionResult<Document> {
        self.validate(&self.requires)?;
        ready(async {
            let writer = Writer::in_memory(key).with_limits(limits())?;
            writer.insert_entry_point(Catalog { version: i64::from(self.version), instance: self.instance }).await?;
            for &capability in &self.requires {
                writer.insert(Requirement { capability }).await?;
            }
            for (&kind, records) in &self.metadata {
                writer.insert(Metadata { kind, records: records.clone() }).await?;
            }
            for ty in &self.types {
                writer.insert(TypeEntry { kind: ty.id }).await?;
                for verb in &ty.verbs {
                    writer.insert(VerbEntry { verb: verb.id }).await?;
                    for c in [&verb.arguments, &verb.returns] {
                        writer.insert(Shape { contract: c.id, opaque: matches!(c.payload, Payload::Opaque) }).await?;
                        if let Payload::Components(members) = &c.payload {
                            for (&component, member) in members {
                                writer.insert(Member { component, optional: member.optional }).await?;
                                for (&property, f) in &member.properties {
                                    writer
                                        .insert(FieldEntry {
                                            property,
                                            logical_type: spelling(f.value_type).into(),
                                            backend: f.backend.clone(),
                                            optional: f.optional,
                                        })
                                        .await?;
                                }
                            }
                        }
                    }
                }
            }
            let bytes = writer.finish().await.map_err(|e| e.error)?;
            Document::read(&bytes)
        })
    }
}

#[derive(Clone, Debug)]
pub struct Document {
    raw: Vec<u8>,
    graph: Graph,
    order: Vec<(EntityIdentity, EntityId, bool)>,
}

impl Document {
    pub fn bytes(&self) -> &[u8] { &self.raw }

    /// Verify the envelope, bounds and unique, anonymous single-component
    /// records without requiring any knowledge of the description version.
    pub fn read(bytes: &[u8]) -> ExtensionResult<Self> {
        if bytes.len() > MAX_DESCRIPTION {
            return Err(Error::Description("size limit"));
        }
        ready(async {
            let reader = Reader::new(bytes).with_limits(limits())?;
            let mut order = vec![];
            let mut seen = HashSet::new();
            while let Some(event) = reader.events().next().await? {
                match event {
                    Event::Write { entity, entry_point, components }
                        if entity.entity_id().is_none()
                            && entry_point == order.is_empty()
                            && components.len() == 1
                            && seen.insert(entity) =>
                    {
                        order.push((entity, components[0].id, components[0].must_understand));
                    }
                    Event::Signature(_) | Event::Complete(_) => (),
                    _ => return Err(Error::Description("invalid record layout")),
                }
            }
            let (graph, rest) = reader.read_all().await?;
            if order.is_empty() || !rest.is_empty() || !graph.signatures().iter().any(|s| s.boundary().finality) {
                return Err(Error::Description("invalid description boundary"));
            }
            Ok(Self { raw: bytes.to_vec(), graph, order })
        })
    }

    /// Unknown noncritical records can be skipped. Required rules, including
    /// requirements on otherwise familiar descriptions, fail closed.
    pub fn understand(&self, capabilities: &[EntityId]) -> ExtensionResult<Description> {
        let mut rows = VecDeque::new();
        for (index, &(entity, id, required)) in self.order.iter().enumerate() {
            let record = self.graph.resolve(&entity.reference::<()>())?;
            macro_rules! known {
                ($($component:ident),+) => {
                    $(if Some(id) == $component::descriptor().explicit_id {
                        if !required { return Err(Error::Description("downgraded definition")); }
                        rows.push_back(Row::$component(record.get::<$component>()?));
                        continue;
                    })+
                }
            }
            known!(Catalog, Requirement, TypeEntry, VerbEntry, Shape, Member, FieldEntry);
            if Some(id) == Metadata::descriptor().explicit_id && !required {
                rows.push_back(Row::Metadata(record.get::<Metadata>()?));
                continue;
            }
            if index == 0 || required {
                return Err(Error::Unsupported);
            }
        }
        let Some(Row::Catalog(header)) = rows.pop_front() else { return Err(Error::Unsupported) };
        if header.version != 1 {
            return Err(Error::Unsupported);
        }
        let mut desc = Description::new(header.instance, vec![]);
        while let Some(Row::Requirement(rule)) = rows.front() {
            desc.requires.push(rule.capability);
            rows.pop_front();
        }
        while matches!(rows.front(), Some(Row::Metadata(_))) {
            let Some(Row::Metadata(data)) = rows.pop_front() else { unreachable!() };
            if desc.metadata.insert(data.kind, data.records).is_some() {
                return Err(Error::Description("duplicate type metadata"));
            }
        }
        while let Some(row) = rows.pop_front() {
            let Row::TypeEntry(kind) = row else { return Err(Error::Description("expected type")) };
            let mut verbs = vec![];
            while let Some(Row::VerbEntry(method)) = rows.front() {
                let id = method.verb;
                rows.pop_front();
                verbs.push(Verb { id, arguments: contract(&mut rows)?, returns: contract(&mut rows)? });
            }
            desc.types.push(ExtensionType { id: kind.kind, verbs });
        }
        desc.validate(capabilities)?;
        Ok(desc)
    }
}

enum Row {
    Catalog(Catalog),
    Requirement(Requirement),
    Metadata(Metadata),
    TypeEntry(TypeEntry),
    VerbEntry(VerbEntry),
    Shape(Shape),
    Member(Member),
    FieldEntry(FieldEntry),
}

fn contract(rows: &mut VecDeque<Row>) -> ExtensionResult<Contract> {
    let Some(Row::Shape(shape)) = rows.pop_front() else { return Err(Error::Description("missing contract")) };
    if shape.opaque {
        return Ok(Contract::opaque(shape.contract));
    }
    let mut members = BTreeMap::new();
    while let Some(Row::Member(member)) = rows.front() {
        let Member { component, optional } = *member;
        rows.pop_front();
        let mut properties = BTreeMap::new();
        while let Some(Row::FieldEntry(field)) = rows.front() {
            let value_type = ValueType::from_property_str(&field.logical_type).ok_or(Error::Unsupported)?;
            let value = Field { value_type, backend: field.backend.clone(), optional: field.optional };
            if properties.insert(field.property, value).is_some() {
                return Err(Error::Description("duplicate field"));
            }
            rows.pop_front();
        }
        if members.insert(component, Membership { optional, properties }).is_some() {
            return Err(Error::Description("duplicate component"));
        }
    }
    Ok(Contract { id: shape.contract, payload: Payload::Components(members) })
}

#[cfg(test)]
mod tests {
    use super::*;
    // Both futures have a familiar Stream envelope and an unfamiliar rule.
    // The only difference relevant to the older reader is the critical flag.
    #[derive(Debug, Component)]
    #[component(stream_path = "::ankurah_stream", no_ffi, mint = "../mints/format-input.evpack")]
    struct FormatInput {
        text: String,
    }
    #[derive(Debug, Component)]
    #[component(stream_path = "::ankurah_stream", no_ffi, must_understand, mint = "../mints/format-output.evpack")]
    struct FormatOutput {
        formatted: String,
    }

    fn future(version: i64, required: bool, both_sides: bool) -> ExtensionResult<Vec<u8>> {
        ready(async {
            let id = |v| EntityId::from_bytes([v; 32]);
            let w = Writer::in_memory(&SigningKey::from_bytes(&[8; 32]));
            w.insert_entry_point(Catalog { instance: id(1), version }).await?;
            if required {
                w.insert(FormatOutput { formatted: "rule".into() }).await?;
            } else {
                w.insert(FormatInput { text: "hint".into() }).await?;
            }
            w.insert(TypeEntry { kind: id(2) }).await?;
            w.insert(VerbEntry { verb: id(3) }).await?;
            w.insert(Shape { contract: id(4), opaque: true }).await?;
            if both_sides {
                w.insert(Shape { contract: id(5), opaque: true }).await?;
            }
            Ok(w.finish().await.map_err(|e| e.error)?)
        })
    }

    #[test]
    fn unknown_rules_and_future_versions_relay_exactly() -> ExtensionResult<()> {
        for (version, required) in [(1, false), (1, true), (2, false)] {
            let bytes = future(version, required, true)?;
            let doc = Document::read(&bytes)?;
            if version == 1 && !required {
                assert_eq!(doc.understand(&[])?.types[0].verbs[0].returns.id, EntityId::from_bytes([5; 32]));
            } else {
                assert!(matches!(doc.understand(&[]), Err(Error::Unsupported)));
            }
            assert_eq!(doc.bytes(), bytes);
        }
        Ok(())
    }

    #[test]
    fn malformed_or_unfinished_description_cannot_activate() -> ExtensionResult<()> {
        let bytes = future(1, false, false)?;
        assert!(Document::read(&bytes)?.understand(&[]).is_err());
        assert!(Document::read(&bytes[..bytes.len() - 1]).is_err());
        let mut trailing = bytes;
        trailing.push(0);
        assert!(Document::read(&trailing).is_err());
        Ok(())
    }
}
