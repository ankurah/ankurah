//! The derive reads the component's `.evpack` file at compile time to check its fields,
//! assign its label and IDs, and bundle the creation events for local installation.
//! Only locally defined and linked properties supply field metadata; other creation events
//! travel with the mint without becoming fields of this struct.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

use ankurah_core_types::{ComponentId, EntityId, PropertyId, SystemComponent, SystemProperty, Value};
use ankurah_evpack::{BackendOperations, Block, Genesis, LWW};

mod events;

/// What a struct takes from its mint.
pub struct Mint {
    /// The default filename or the path supplied by the component.
    pub file: String,
    /// Absolute input path, also emitted as a compiler dependency.
    pub path: PathBuf,
    /// The model's label.
    pub label: String,
    pub model: EntityId,
    /// The properties the file defines and gives the model, by their names.
    pub properties: BTreeMap<String, MintedProperty>,
    /// The events the file states, in its order, each the entity its block's header names, as
    /// the bincode of a `Vec<Event>`: what a node loads of the component.
    pub events: Vec<u8>,
}

/// A property as a mint defines it and gives it to the model.
pub struct MintedProperty {
    pub id: EntityId,
    /// Whether an entity of the model may lack the property.
    pub optional: bool,
    pub value_type: Option<String>,
    pub backend: Option<String>,
}

fn read_file(file: &str, declared_in: &Path, missing: impl FnOnce(&Path) -> String) -> Result<(PathBuf, String), String> {
    let path = std::path::absolute(declared_in.parent().unwrap_or(Path::new("")).join(file)).map_err(|error| error.to_string())?;
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Err(missing(&path)),
        Err(error) => return Err(format!("{}: {error}", path.display())),
    };
    Ok((path, text))
}

/// Read one independently minted entity without requiring a model definition.
pub(crate) fn minted_id(file: &syn::LitStr) -> Result<proc_macro2::TokenStream, String> {
    let source = proc_macro::Span::call_site().local_file().ok_or("cannot locate the source file referencing this mint")?;
    let name = file.value();
    let (path, text) = read_file(&name, &source, |path| format!("there is no file {}", path.display()))?;
    let id = single_id(&name, &text)?;
    let bytes = id.to_bytes();
    let path = path.to_str().ok_or("the mint's path is not valid UTF-8")?;
    Ok(quote::quote!({
        let _ = ::core::include_bytes!(#path);
        ::ankurah::EntityId::from_bytes([#(#bytes),*])
    }))
}

fn single_id(file: &str, text: &str) -> Result<EntityId, String> {
    let blocks = ankurah_evpack::read(&[(Path::new(file), text)]).map_err(|error| error.to_string())?.remove(0);
    let events = events::events(file, &blocks)?;
    let [event] = events.as_slice() else {
        return Err(format!("{file} must contain exactly one creation event, found {}", events.len()));
    };
    Ok(event.entity_id)
}

impl Mint {
    /// Reads `file`, which stands beside the source file `declared_in`.
    pub fn read(file: &str, declared_in: &Path, missing: impl FnOnce(&Path) -> String) -> Result<Self, String> {
        let (path, text) = read_file(file, declared_in, missing)?;
        Self::from_text(file, path, &text)
    }

    /// The mint that `text`, the content of `file`, states.
    fn from_text(file: &str, path: PathBuf, text: &str) -> Result<Self, String> {
        let blocks = ankurah_evpack::read(&[(Path::new(file), text)]).map_err(|error| error.to_string())?.remove(0);
        let events = events::serialized(file, &blocks)?;
        let Defined { label, model, properties } = defined(file, &blocks)?;
        Ok(Self { file: file.to_owned(), path, label, model, properties, events })
    }
}

/// What a mint defines: one model, by its label and its id, and each property the file both
/// defines and links to that model, by its name.
struct Defined {
    label: String,
    model: EntityId,
    properties: BTreeMap<String, MintedProperty>,
}

/// What `blocks`, those of `file`, define.
fn defined(file: &str, blocks: &[Block]) -> Result<Defined, String> {
    // Count memberships before inspecting values so opaque or mixed catalog rows cannot
    // hide another model from the one-component check.
    let models = blocks
        .iter()
        .flat_map(|block| &block.genesis.operations.memberships)
        .filter(|model| **model == ComponentId::System(SystemComponent::Model))
        .count();
    if models != 1 {
        return Err(format!("{file} defines {models} models, and a mint defines one"));
    }
    let mut definitions = Vec::new();
    for block in blocks {
        let definition = Definition::from_genesis(&block.genesis).map_err(|reason| format!("{file}:{}: {reason}", block.line))?;
        if let Some(definition) = definition {
            definitions.push(definition);
        }
    }
    let members_of = |model| definitions.iter().filter(move |definition| definition.member_of == model);
    let model = members_of(SystemComponent::Model).next().expect("one inspected model definition");
    // A model's definition that lacks either is one no catalog reads.
    let (Some(label), Some(_name)) = (model.text(SystemProperty::Label), model.text(SystemProperty::Name)) else {
        return Err(format!("{file} does not state both the label and the name of its model"));
    };

    let defined: BTreeMap<EntityId, &Definition> =
        members_of(SystemComponent::Property).map(|property| (property.entity, property)).collect();
    let mut properties = BTreeMap::new();
    let links = members_of(SystemComponent::ModelProperty).filter(|link| link.entity(SystemProperty::Model) == Some(model.entity));
    for link in links {
        // A property that another file defines has no name here, so no field takes it from this file.
        let Some(property) = link.entity(SystemProperty::Property).and_then(|id| defined.get(&id)) else { continue };
        let (Some(name), Some(optional)) = (property.text(SystemProperty::Name), link.flag(SystemProperty::Optional)) else {
            let property = property.entity;
            return Err(format!("{file} does not state both the name of the property {property} and whether it is optional"));
        };
        let minted = MintedProperty {
            id: property.entity,
            optional,
            value_type: property.text(SystemProperty::ValueType).map(str::to_owned),
            backend: property.text(SystemProperty::Backend).map(str::to_owned),
        };
        if properties.insert(name.to_owned(), minted).is_some() {
            return Err(format!("{file} gives its model two properties named `{name}`"));
        }
    }
    Ok(Defined { label: label.to_owned(), model: model.entity, properties })
}

/// A block that defines something of the catalog: the system's model it is a member of, and
/// the values it states.
struct Definition<'g> {
    entity: EntityId,
    member_of: SystemComponent,
    values: &'g [(PropertyId, Option<Value>)],
}

impl<'g> Definition<'g> {
    fn from_genesis(genesis: &'g Genesis) -> Result<Option<Self>, &'static str> {
        if !genesis.operations.memberships.iter().any(|model| {
            matches!(model, ComponentId::System(SystemComponent::Model | SystemComponent::Property | SystemComponent::ModelProperty))
        }) {
            return Ok(None);
        }
        let [ComponentId::System(member_of)] = genesis.operations.memberships[..] else {
            return Err("a catalog definition must have exactly one system membership");
        };
        let Some(BackendOperations::Values(values)) = genesis.operations.backends.get(LWW) else {
            return Err("a catalog definition must state its lww values as text");
        };
        Ok(Some(Self { entity: genesis.entity, member_of, values }))
    }

    fn value(&self, property: SystemProperty) -> Option<&'g Value> {
        self.values.iter().find(|(stated, _)| *stated == PropertyId::System(property)).and_then(|(_, value)| value.as_ref())
    }

    fn text(&self, property: SystemProperty) -> Option<&'g str> {
        match self.value(property)? {
            Value::String(text) => Some(text),
            _ => None,
        }
    }

    fn entity(&self, property: SystemProperty) -> Option<EntityId> {
        match self.value(property)? {
            Value::Ref(id) => Some(*id),
            _ => None,
        }
    }

    fn flag(&self, property: SystemProperty) -> Option<bool> {
        match self.value(property)? {
            Value::Bool(flag) => Some(*flag),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An id that nothing derives: `first` and then zeros.
    fn id(first: char) -> String { format!("{first}{}", "A".repeat(42)) }

    fn block(id: &str, values: &str, member: &str) -> String {
        format!("[{id}]\nnonce: {id}, timestamp: 2026-11-30T00:00:00.000Z\nlww: {{ {values} }}, member: system:{member}\n")
    }

    fn model(first: char) -> String { block(&id(first), r#"label: "example.album", name: "Album""#, "model") }

    /// The definition of a property and the link that gives it to the model `M`.
    fn property(first: char, name: &str, optional: bool) -> String {
        let (property, link, model) = (id(first), id(first.to_ascii_uppercase()), id('M'));
        let defined = block(&property, &format!(r#"name: "{name}", backend: "lww", value_type: "string""#), "property");
        let linked = block(&link, &format!("model: {model}, property: {property}, optional: {optional}"), "model-property");
        format!("{defined}\n{linked}")
    }

    /// What the blocks define. Their headers are made up, so they would build into other
    /// entities: building the events is tested in `events`.
    fn mint(blocks: &[String]) -> Result<Defined, String> {
        let text = blocks.join("\n");
        defined(
            "album.evpack",
            &ankurah_evpack::read(&[(Path::new("album.evpack"), text.as_str())]).map_err(|error| error.to_string())?.remove(0),
        )
    }

    #[test]
    fn a_struct_takes_from_its_mint_the_label_the_models_id_and_each_property_by_its_name() {
        let mint = mint(&[model('M'), property('t', "title", false), property('y', "year", true)]).unwrap();
        assert_eq!((mint.label.as_str(), mint.model.to_base64()), ("example.album", id('M')));
        let stated = |name: &str| {
            let property = &mint.properties[name];
            (property.id.to_base64(), property.optional)
        };
        assert_eq!(stated("title"), (id('t'), false));
        assert_eq!(stated("year"), (id('y'), true));
        assert_eq!(mint.properties["title"].value_type.as_deref(), Some("string"));
        assert_eq!(mint.properties.len(), 2);
    }

    #[test]
    fn a_file_that_defines_no_model_or_several_is_no_mint() {
        let none = mint(&[property('t', "title", false)]).err().unwrap();
        assert_eq!(none, "album.evpack defines 0 models, and a mint defines one");
        let two = mint(&[model('M'), model('N')]).err().unwrap();
        assert_eq!(two, "album.evpack defines 2 models, and a mint defines one");
    }

    #[test]
    fn opaque_or_mixed_memberships_cannot_hide_a_second_model() {
        let text = [model('M'), model('N')].join("\n");
        let blocks = ankurah_evpack::read(&[(Path::new("album.evpack"), text.as_str())]).unwrap().remove(0);
        let mut opaque = blocks.clone();
        opaque[1].genesis.operations.backends.insert(LWW.to_owned(), BackendOperations::Bytes(vec![0]));
        let mut mixed = blocks;
        mixed[1].genesis.operations.memberships.push(ComponentId::System(SystemComponent::Property));
        for blocks in [opaque, mixed] {
            let error = defined("album.evpack", &blocks).err().unwrap();
            assert_eq!(error, "album.evpack defines 2 models, and a mint defines one");
        }
    }

    #[test]
    fn uninspectable_catalog_definitions_are_refused_instead_of_ignored() {
        let text = [model('M'), property('t', "title", false)].join("\n");
        let blocks = ankurah_evpack::read(&[(Path::new("album.evpack"), text.as_str())]).unwrap().remove(0);
        for index in 0..blocks.len() {
            let mut opaque = blocks.clone();
            opaque[index].genesis.operations.backends.insert(LWW.to_owned(), BackendOperations::Bytes(vec![0]));
            let error = defined("album.evpack", &opaque).err().unwrap();
            assert_eq!(error, format!("album.evpack:{}: a catalog definition must state its lww values as text", blocks[index].line));

            let mut mixed = blocks.clone();
            mixed[index].genesis.operations.memberships.push(ComponentId::EntityId(EntityId::from_base64(&id('X')).unwrap()));
            let error = defined("album.evpack", &mixed).err().unwrap();
            assert_eq!(error, format!("album.evpack:{}: a catalog definition must have exactly one system membership", blocks[index].line));
        }
    }

    /// A link may give the model a property that another file defines. It has no name in
    /// this file, so no field takes it from here.
    #[test]
    fn a_property_that_another_file_defines_is_none_of_the_mints() {
        let link = block(&id('L'), &format!("model: {}, property: {}, optional: false", id('M'), id('x')), "model-property");
        let mint = mint(&[model('M'), property('t', "title", false), link]).unwrap();
        assert_eq!(mint.properties.keys().collect::<Vec<_>>(), ["title"]);
    }

    #[test]
    fn a_model_that_states_no_name_is_refused() {
        let nameless = block(&id('M'), r#"label: "example.album""#, "model");
        assert_eq!(mint(&[nameless]).err().unwrap(), "album.evpack does not state both the label and the name of its model");
    }

    #[test]
    fn two_properties_of_one_name_are_refused() {
        let twice = mint(&[model('M'), property('t', "title", false), property('u', "title", false)]).err().unwrap();
        assert_eq!(twice, "album.evpack gives its model two properties named `title`");
    }

    #[test]
    fn a_file_that_does_not_read_is_refused_naming_the_place() {
        let unread =
            Mint::from_text("album.evpack", "album.evpack".into(), &[model('M'), "[not an id]\n".to_owned()].join("\n")).err().unwrap();
        assert!(unread.starts_with("album.evpack:5: "), "{unread}");
    }
}
