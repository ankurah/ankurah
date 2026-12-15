//! Writes creation events as a file, in one layout of the many a reader takes.

use std::{collections::HashMap, error::Error, fmt};

use ankurah_core_types::{ComponentId, EntityId, PropertyId, Value};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};

use super::{
    genesis::{BackendOperations, Genesis, LWW},
    naming::{is_backend_key, is_name, label_and_name, Names},
    timestamp,
};

/// The widest line that holds a block's values and memberships together.
const WIDTH: usize = 100;

/// Why events could not be written.
#[derive(Debug)]
pub enum WriteError {
    /// A second genesis of an entity, which a reader refuses.
    SecondGenesis(EntityId),
    /// A timestamp after `timestamp::LAST`, which the one form of a timestamp does not write.
    Timestamp(u64),
    /// A backend's values hold one the text form has no literal for. Whoever can encode the
    /// backend's operation gives its bytes instead.
    NoLiteral { backend: String },
    /// A backend's operation of no bytes, which a block has no token for.
    NoBytes { backend: String },
    /// A backend's name that cannot stand as a key: a reader would take it for one of the
    /// event's own fields, or not for a key at all.
    BackendKey(String),
}

impl fmt::Display for WriteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WriteError::SecondGenesis(entity) => write!(f, "a second genesis of {entity}"),
            WriteError::Timestamp(ms) => write!(f, "the timestamp {ms} falls after the year 9999"),
            WriteError::NoLiteral { backend } => {
                write!(f, "the `{backend}` backend's values hold one the text form has no literal for: give its operation's bytes")
            }
            WriteError::NoBytes { backend } => write!(f, "the `{backend}` backend's operation holds no bytes"),
            WriteError::BackendKey(backend) => write!(f, "`{backend}` cannot be written as a backend's key"),
        }
    }
}

impl Error for WriteError {}

/// The file that states `geneses`, in their order, each under the id it names for its
/// entity. Each block writes a backend's values as text, or its operation's bytes; and it
/// writes `$name` for an id of an entity in `geneses` that answers to that name alone.
pub fn write(geneses: &[Genesis]) -> Result<String, WriteError> {
    let mut places = HashMap::with_capacity(geneses.len());
    for (place, genesis) in geneses.iter().enumerate() {
        if places.insert(genesis.entity, place).is_some() {
            return Err(WriteError::SecondGenesis(genesis.entity));
        }
    }
    let mut names = Names::default();
    let mut named = Vec::with_capacity(geneses.len());
    for (place, genesis) in geneses.iter().enumerate() {
        let (label, name) = match genesis.operations.backends.get(LWW) {
            Some(BackendOperations::Values(values)) => label_and_name(values.iter().map(|(property, value)| (property, value))),
            _ => (None, None),
        };
        names.add(place, label, name);
        named.push([label, name]);
    }
    let writer = Writer { places, names, named };
    let mut text = String::new();
    for genesis in geneses {
        if !text.is_empty() {
            text.push('\n');
        }
        writer.block(&mut text, genesis)?;
    }
    Ok(text)
}

/// What the writer knows of the file's entities.
struct Writer<'g> {
    places: HashMap<EntityId, usize>,
    names: Names<'g>,
    /// The label and the name each entity's `lww` text holds, the names it may be written by.
    named: Vec<[Option<&'g str>; 2]>,
}

/// One field of a block after its nonce and timestamp.
struct Field {
    /// The field on one line.
    line: String,
    /// A backend's values with one entry to a line, when they are text.
    lines: Option<Vec<String>>,
    /// Whether the field holds an id or a name, which reads better alone on its line.
    refers: bool,
}

impl Writer<'_> {
    fn block(&self, text: &mut String, genesis: &Genesis) -> Result<(), WriteError> {
        let timestamp = timestamp::format(genesis.timestamp).ok_or(WriteError::Timestamp(genesis.timestamp))?;
        text.push_str(&format!("[{}]\nnonce: {}, timestamp: {timestamp}\n", genesis.entity, EntityId::from_bytes(genesis.nonce)));
        let mut fields = Vec::new();
        for (backend, operations) in &genesis.operations.backends {
            if !is_backend_key(backend) {
                return Err(WriteError::BackendKey(backend.clone()));
            }
            fields.push(match operations {
                BackendOperations::Values(values) if values.iter().all(|(_, value)| has_literal(value)) => self.values(backend, values),
                BackendOperations::Values(_) => return Err(WriteError::NoLiteral { backend: backend.clone() }),
                BackendOperations::Bytes(bytes) if bytes.is_empty() => return Err(WriteError::NoBytes { backend: backend.clone() }),
                BackendOperations::Bytes(bytes) => {
                    Field { line: format!("{backend}: {}", URL_SAFE_NO_PAD.encode(bytes)), lines: None, refers: false }
                }
            });
        }
        for model in &genesis.operations.memberships {
            let model = match model {
                ComponentId::EntityId(id) => self.reference(*id),
                ComponentId::System(_) => model.to_string(),
            };
            fields.push(Field { line: format!("member: {model}"), lines: None, refers: false });
        }
        if fields.is_empty() {
            return Ok(());
        }
        let line = fields.iter().map(|field| field.line.as_str()).collect::<Vec<_>>().join(", ");
        if line.len() <= WIDTH && !fields.iter().any(|field| field.refers) {
            text.push_str(&line);
            text.push('\n');
            return Ok(());
        }
        for field in fields {
            for line in field.lines.unwrap_or_else(|| vec![field.line]) {
                text.push_str(&line);
                text.push('\n');
            }
        }
        Ok(())
    }

    fn values(&self, backend: &str, values: &[(PropertyId, Option<Value>)]) -> Field {
        let entries: Vec<String> = values
            .iter()
            .map(|(property, value)| {
                let property = match property {
                    PropertyId::EntityId(id) => self.reference(*id),
                    _ => property.to_string(),
                };
                let value = match value {
                    None => "none".to_owned(),
                    Some(Value::Bool(value)) => value.to_string(),
                    Some(Value::String(text)) => quoted(text),
                    Some(Value::Ref(id)) => self.reference(*id),
                    Some(_) => unreachable!("only values with a literal are written as text"),
                };
                format!("{property}: {value}")
            })
            .collect();
        let refers =
            values.iter().any(|(property, value)| matches!(property, PropertyId::EntityId(_)) || matches!(value, Some(Value::Ref(_))));
        if entries.is_empty() {
            return Field { line: format!("{backend}: {{}}"), lines: None, refers };
        }
        let lines =
            [format!("{backend}: {{")].into_iter().chain(entries.iter().map(|entry| format!("    {entry}"))).chain(["}".to_owned()]);
        Field { line: format!("{backend}: {{ {} }}", entries.join(", ")), lines: Some(lines.collect()), refers }
    }

    /// `$name` when `id` is an entity of the file and `name`, its label or else its name, is a
    /// name that resolves to that entity alone; the id otherwise.
    fn reference(&self, id: EntityId) -> String {
        let name = self.places.get(&id).and_then(|&place| {
            self.named[place].into_iter().flatten().find(|&name| is_name(name) && self.names.resolve(name) == Ok(place))
        });
        match name {
            Some(name) => format!("${name}"),
            None => id.to_base64(),
        }
    }
}

/// Whether the text form writes `value`.
fn has_literal(value: &Option<Value>) -> bool { matches!(value, None | Some(Value::Bool(_) | Value::String(_) | Value::Ref(_))) }

fn quoted(text: &str) -> String {
    let mut quoted = String::with_capacity(text.len() + 2);
    quoted.push('"');
    for character in text.chars() {
        match character {
            '"' => quoted.push_str("\\\""),
            '\\' => quoted.push_str("\\\\"),
            '\n' => quoted.push_str("\\n"),
            _ => quoted.push(character),
        }
    }
    quoted.push('"');
    quoted
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{read, sample, Operations};
    use ankurah_core_types::{SystemComponent, SystemProperty};
    use std::{collections::BTreeMap, path::Path};

    /// A genesis whose `lww` values are `values`, a member of no model. `byte` fills its
    /// nonce and the id it names, which nothing here checks against its event.
    fn genesis(byte: u8, values: Vec<(PropertyId, Option<Value>)>) -> Genesis {
        let backends = BTreeMap::from([(LWW.to_owned(), BackendOperations::Values(values))]);
        let operations = Operations { backends, memberships: Vec::new() };
        Genesis { entity: EntityId::from_bytes([byte; 32]), nonce: [byte; 32], timestamp: 0, operations }
    }

    fn named(text: &str) -> (PropertyId, Option<Value>) { (PropertyId::System(SystemProperty::Name), Some(Value::String(text.to_owned()))) }

    /// The geneses the text written of some reads as.
    fn read_back(text: &str) -> Vec<Genesis> {
        let blocks = read(&[(Path::new("example.evpack"), text)]).unwrap().remove(0);
        blocks.into_iter().map(|block| block.genesis).collect()
    }

    #[test]
    fn the_sample_is_written_as_the_writer_lays_it_out_with_names_for_the_files_ids() {
        assert_eq!(write(&sample::geneses()).unwrap(), sample::TEXT);
    }

    #[test]
    fn values_with_no_literal_are_refused_and_bytes_are_written_as_they_are() {
        let mut count = genesis(1, vec![named("count"), (PropertyId::System(SystemProperty::Label), Some(Value::I64(3)))]);
        assert!(matches!(write(std::slice::from_ref(&count)), Err(WriteError::NoLiteral { backend }) if backend == LWW));

        count.operations.backends.insert(LWW.to_owned(), BackendOperations::Bytes(vec![1, 2, 3]));
        let text = write(std::slice::from_ref(&count)).unwrap();
        assert_eq!(text.lines().nth(2), Some("lww: AQID"));
        assert_eq!(read_back(&text), [count.clone()]);

        count.operations.backends.insert(LWW.to_owned(), BackendOperations::Bytes(Vec::new()));
        assert!(matches!(write(&[count]), Err(WriteError::NoBytes { backend }) if backend == LWW));
    }

    #[test]
    fn text_with_quotes_backslashes_and_line_breaks_reads_back_as_itself() {
        let geneses = [genesis(1, vec![named("a \"b\" \\ c\nd")])];
        let text = write(&geneses).unwrap();
        assert!(text.contains(r#"lww: { name: "a \"b\" \\ c\nd" }"#), "{text}");
        assert_eq!(read_back(&text), geneses);
    }

    /// Two entities named `title`, one named `a b`, which is no name, and one that refers
    /// to each of them.
    #[test]
    fn an_id_is_written_where_its_entity_answers_to_no_one_name_it_could_be_written_by() {
        let mut geneses = vec![genesis(1, vec![named("title")]), genesis(2, vec![named("title")]), genesis(3, vec![named("a b")])];
        let ids: Vec<EntityId> = geneses.iter().map(|genesis| genesis.entity).collect();
        let refers = ids.iter().map(|&id| (PropertyId::EntityId(id), Some(Value::Bool(true)))).collect();
        geneses.push(genesis(4, refers));
        let text = write(&geneses).unwrap();
        assert!(!text.contains('$'), "{text}");
        assert!(ids.iter().all(|id| text.contains(&format!("    {id}: true"))), "{text}");
        assert_eq!(read_back(&text), geneses);
    }

    fn labelled(text: &str) -> (PropertyId, Option<Value>) {
        (PropertyId::System(SystemProperty::Label), Some(Value::String(text.to_owned())))
    }

    /// The text of `geneses` and one more that refers to each of them, which reads back as
    /// the same geneses.
    fn referred(mut geneses: Vec<Genesis>) -> String {
        let refers = geneses.iter().map(|genesis| (PropertyId::EntityId(genesis.entity), Some(Value::Bool(true)))).collect();
        geneses.push(genesis(9, refers));
        let text = write(&geneses).unwrap();
        assert_eq!(read_back(&text), geneses);
        text
    }

    /// An entity whose label can stand as no name, or is shared, is written by its name.
    #[test]
    fn an_entity_is_written_by_its_name_where_its_label_cannot_stand_for_it() {
        let text = referred(vec![genesis(1, vec![labelled("no name"), named("first")])]);
        assert!(text.contains("    $first: true"), "{text}");
        let text =
            referred(vec![genesis(1, vec![labelled("shared"), named("first")]), genesis(2, vec![labelled("shared"), named("second")])]);
        assert!(text.contains("    $first: true\n    $second: true"), "{text}");
    }

    /// Written as it is, the one would read as a membership and the other as no key at all.
    #[test]
    fn a_backend_whose_name_cannot_stand_as_a_key_is_refused() {
        for name in ["member", "two words"] {
            let mut stated = genesis(1, vec![named("thing")]);
            let operations = stated.operations.backends.remove(LWW).unwrap();
            stated.operations.backends.insert(name.to_owned(), operations);
            assert!(matches!(write(&[stated]), Err(WriteError::BackendKey(backend)) if backend == name));
        }
    }

    #[test]
    fn a_second_genesis_of_an_entity_is_refused() {
        let once = genesis(1, vec![named("thing")]);
        let entity = once.entity;
        assert!(matches!(write(&[once.clone(), once]), Err(WriteError::SecondGenesis(id)) if id == entity));
    }

    #[test]
    fn values_that_would_not_fit_in_a_line_take_a_line_for_each_entry() {
        let long = "x".repeat(WIDTH);
        let mut geneses = vec![genesis(1, vec![named(&long)])];
        geneses[0].operations.memberships.push(ComponentId::System(SystemComponent::Model));
        let text = write(&geneses).unwrap();
        assert!(text.ends_with(&format!("lww: {{\n    name: \"{long}\"\n}}\nmember: system:model\n")), "{text}");
        assert_eq!(read_back(&text), geneses);
    }

    #[test]
    fn a_timestamp_after_the_year_9999_is_refused() {
        let mut late = genesis(1, Vec::new());
        late.timestamp = timestamp::LAST + 1;
        assert!(matches!(write(&[late]), Err(WriteError::Timestamp(ms)) if ms == timestamp::LAST + 1));
    }
}
