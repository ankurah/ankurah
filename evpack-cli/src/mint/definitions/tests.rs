use super::*;
use ankurah_core::BaseComponent;
use ankurah_core::{
    node::Node,
    policy::{PermissiveAgent, DEFAULT_CONTEXT},
    property::backend::PropertyBackend,
    proto::{EntityId, PropertyId, SystemProperty},
    schema::ComponentStructDescriptor,
    value::Value,
};
use ankurah_storage_sled::SledStorageEngine;
use std::sync::Arc;

type TestNode = Node<SledStorageEngine, PermissiveAgent>;

/// A model with a property in each backend, and one that an entity may lack.
#[derive(ankurah::Component, Debug)]
#[component(no_ffi)]
pub struct Album {
    #[active_type(LWW)]
    pub title: String,
    pub notes: String,
    #[active_type(LWW)]
    pub year: Option<i64>,
}

/// The properties `descriptor`'s struct declares, as a person would state them to be minted.
fn declared(descriptor: &ComponentStructDescriptor) -> Vec<PropertyDeclaration<'static>> {
    let declare = |property: &ankurah_core::schema::StructProperty| PropertyDeclaration {
        name: property.name,
        backend: property.backend,
        value_type: property.value_type,
        optional: property.optional,
    };
    descriptor.properties.iter().map(declare).collect()
}

/// Newly minted definitions of `Album`.
fn minted() -> Vec<Genesis> {
    let descriptor = Album::descriptor();
    definitions(&ModelDeclaration { label: descriptor.label, name: descriptor.name, properties: &declared(descriptor) }).unwrap()
}

/// A durable node with its system root, whose catalog holds no definition.
async fn node() -> anyhow::Result<TestNode> {
    let node = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), PermissiveAgent::new());
    node.system.create().await?;
    node.wait_ready().await?;
    Ok(node)
}

/// One of `Album`'s properties as definitions give it to the model, ids aside: whether the
/// property's definition and its link name the model and the property they should stands in
/// for the ids.
#[derive(Debug, PartialEq)]
struct Given {
    name: String,
    backend: String,
    value_type: String,
    target_model: Option<EntityId>,
    optional: bool,
    names_its_own: bool,
}

/// What a node's catalog holds of `Album`: its label, its name and each property it is given.
fn held(node: &TestNode) -> anyhow::Result<(String, String, Vec<Given>)> {
    let (model, row) = node.catalog.model_by_label(Album::descriptor().label)?.expect("the model's definition");
    let mut properties = Vec::new();
    for declared in Album::descriptor().properties {
        let (id, property) = node.catalog.property_by_name(&model, declared.name)?.expect("the property's definition");
        let (_, link) = node.catalog.membership(&model, &id)?.expect("the link's definition");
        let names_its_own = property.minted_for == Some(model) && link.model == model && link.property == id;
        let SysPropertyRow { name, backend, value_type, target_model, .. } = property;
        properties.push(Given { name, backend, value_type, target_model, optional: link.optional, names_its_own });
    }
    Ok((row.label, row.name, properties))
}

/// What `minted`, the definitions of `Album`, state, as `held` reads them from a catalog.
fn stated(minted: &[Genesis]) -> (String, String, Vec<Given>) {
    let [model, properties @ ..] = minted else { panic!("no definition was minted") };
    assert_eq!(model.operations.memberships, [ComponentId::System(SystemComponent::Model)]);
    let names =
        |definition: &Genesis, property: SystemProperty, entity: &Genesis| value(definition, property) == Some(Value::Ref(entity.entity));
    let mut given = Vec::new();
    // After the model's definition, each property's is followed by its link's.
    for pair in properties.chunks(2) {
        let [property, link] = pair else { panic!("a property's definition without its link") };
        assert_eq!(property.operations.memberships, [ComponentId::System(SystemComponent::Property)]);
        assert_eq!(link.operations.memberships, [ComponentId::System(SystemComponent::ModelProperty)]);
        let names_its_own = names(property, SystemProperty::MintedFor, model)
            && names(link, SystemProperty::Model, model)
            && names(link, SystemProperty::Property, property);
        let target_model = value(property, SystemProperty::TargetModel).map(|target| match target {
            Value::Ref(target) => target,
            other => panic!("a target that is no entity: {other:?}"),
        });
        let Some(Value::Bool(optional)) = value(link, SystemProperty::Optional) else { panic!("a link that states no optionality") };
        given.push(Given {
            name: text(property, SystemProperty::Name),
            backend: text(property, SystemProperty::Backend),
            value_type: text(property, SystemProperty::ValueType),
            target_model,
            optional,
            names_its_own,
        });
    }
    (text(model, SystemProperty::Label), text(model, SystemProperty::Name), given)
}

/// The value a definition states for one of the system's properties.
fn value(definition: &Genesis, property: SystemProperty) -> Option<Value> {
    let Some(BackendOperations::Values(values)) = definition.operations.backends.get(LWW) else { return None };
    values.iter().find(|(stated, _)| *stated == PropertyId::System(property)).and_then(|(_, value)| value.clone())
}

/// The text a definition states for one of the system's properties.
fn text(definition: &Genesis, property: SystemProperty) -> String {
    match value(definition, property) {
        Some(Value::String(text)) => text,
        other => panic!("{property:?} is no text: {other:?}"),
    }
}

/// Minting `Album` states the definitions that registering it writes, but for the ids.
#[tokio::test]
async fn minted_definitions_hold_what_registering_the_struct_writes_but_for_the_ids() -> anyhow::Result<()> {
    let registrar = node().await?;
    registrar.context_async(DEFAULT_CONTEXT).await?.resolve_model_id::<Album>().await?;
    assert_eq!(stated(&minted()), held(&registrar)?);
    Ok(())
}

#[test]
fn a_declaration_minted_twice_is_two_models() {
    assert_ne!(minted()[0].entity, minted()[0].entity);
}

#[test]
fn a_declaration_that_no_struct_could_make_or_no_node_could_keep_is_refused() {
    let property = |name, backend, value_type| PropertyDeclaration { name, backend, value_type, optional: false };
    let refused =
        |label, properties: &[PropertyDeclaration]| definitions(&ModelDeclaration { label, name: "Example", properties }).unwrap_err();

    assert!(matches!(refused("_ankurah_example", &[]), MintError::ReservedLabel(label) if label == "_ankurah_example"));
    let twice = [property("title", "lww", "string"), property("title", "yrs", "string")];
    assert!(matches!(refused("example", &twice), MintError::RepeatedProperty(name) if name == "title"));
    let unknown = refused("example", &[property("title", "crdt", "string")]);
    assert!(matches!(&unknown, MintError::UnknownBackend { property, backend } if property == "title" && backend == "crdt"), "{unknown}");
    let unknown = refused("example", &[property("title", "lww", "text")]);
    assert!(
        matches!(&unknown, MintError::UnknownValueType { property, value_type } if property == "title" && value_type == "text"),
        "{unknown}"
    );
}

/// A minted definition states as `.evpack` values what it reads from the entity's `LWWBackend`, so
/// the backend that text gives values for is that backend.
#[test]
fn the_backend_evpack_text_gives_values_for_is_the_lww_backend() {
    assert_eq!(LWW, LWWBackend::property_backend_name());
}
