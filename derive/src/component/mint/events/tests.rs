use super::*;
use ankurah_core_types::{ComponentId, EntityId, SystemComponent, SystemProperty, Value};
use ankurah_proto::{AuthorId, EventBody};
use std::path::Path;

/// A kept file, minted by Ankurah's own code: the definitions of a model, of its `title` and of
/// its optional `year`, each property's followed by its link's. Their headers stand on lines
/// 1, 5, 16, 25 and 36.
const ALBUM: &str = r#"[WvcpyLR_a3jGrw9RGQDT4gWgbYBEqWFsIjAsDErDeek]
nonce: h485BSF77pZZDsTYRncKVJJn8IlgU6pXV1_Z7elj1mY, timestamp: 2026-11-30T20:29:45.830Z
lww: { label: "example.album", name: "Album" }, member: system:model

[TjFOKYu8Cqrjj8ZpVWaGsbBmSbd0_yJW-7sVqZuU7xk]
nonce: AU62d7Ce27pCOmY6lwSXFgrmxL2Kz96-WvfWS71oNtk, timestamp: 2026-11-30T20:29:45.831Z
lww: {
    name: "title"
    backend: "lww"
    value_type: "string"
    minted_for: $example.album
    target_model: none
}
member: system:property

[zxZVqcj7cDzJSmSSpTGM8ayvIYe4ZBFZ2PI5M6of7Y0]
nonce: nzopBxKxegMJm96XaQHoNBLepwyyLXMhB6QrbMdYVp0, timestamp: 2026-11-30T20:29:45.831Z
lww: {
    model: $example.album
    property: $title
    optional: false
}
member: system:model-property

[dKLsZX7_Xmxe9khTjxelzIU_P1tKT3LB_dF_p9m2eQ4]
nonce: LvW_AGjEc5iSnRNGjv11SlXAeoMxRy37K-iTrzkDaNo, timestamp: 2026-11-30T20:29:45.831Z
lww: {
    name: "year"
    backend: "lww"
    value_type: "i64"
    minted_for: $example.album
    target_model: none
}
member: system:property

[_FXP4FDeOxsHa7SQmd3qHZs-Cua6VhRfpJB6-fkLY6w]
nonce: DYuiSDOohpgiVxN3tHtnU0Wb85mAivvx4hyZwjc5Gxs, timestamp: 2026-11-30T20:29:45.831Z
lww: {
    model: $example.album
    property: $year
    optional: true
}
member: system:model-property
"#;

const FILE: &str = "example/album.evpack";

fn build(text: &str) -> Result<Vec<Event>, String> {
    let blocks = ankurah_evpack::read(&[(Path::new(FILE), text)]).unwrap().remove(0);
    events(FILE, &blocks)
}

fn id(base64: &str) -> EntityId { EntityId::from_base64(base64).unwrap() }

/// A change in how an event's id derives, or in how `lww` encodes its operation, would make
/// every kept file state other entities than its headers name, and fails here.
#[test]
fn each_block_of_a_kept_file_builds_into_the_entity_its_header_names() {
    let events = build(ALBUM).unwrap();
    let headers = ALBUM.lines().filter_map(|line| line.strip_prefix('[')?.strip_suffix(']')).map(id);
    assert_eq!(events.iter().map(|event| event.entity_id).collect::<Vec<_>>(), headers.collect::<Vec<_>>());
    assert_eq!(events.len(), 5);
    let rootless = |event: &Event| matches!(event.body, EventBody::Genesis { system: None, author: AuthorId::Unknown, .. });
    assert!(events.iter().all(rootless), "a block's event names no system root and no author");
}

/// The bytes are what the node decodes when the component is first used.
#[test]
fn the_events_are_serialized_as_bincode_in_the_files_order() {
    let blocks = ankurah_evpack::read(&[(Path::new(FILE), ALBUM)]).unwrap().remove(0);
    let decoded: Vec<Event> = bincode::deserialize(&serialized(FILE, &blocks).unwrap()).unwrap();
    assert_eq!(decoded, build(ALBUM).unwrap());
}

#[test]
fn a_block_whose_event_is_another_entity_than_its_header_names_is_refused_naming_its_line() {
    let error = build(&ALBUM.replacen("\"Album\"", "\"Albums\"", 1)).unwrap_err();
    let refused = format!("{FILE}:1: the block's event is the entity ");
    assert!(
        error.starts_with(&refused) && error.ends_with(", not WvcpyLR_a3jGrw9RGQDT4gWgbYBEqWFsIjAsDErDeek, which its header names"),
        "{error}"
    );
}

/// A name reads as the id in its block's header, so a block may name itself, which no event
/// can: its id would be among the operations the id derives from.
#[test]
fn a_block_that_refers_to_itself_is_refused_as_another_entity_than_its_header_names() {
    let error = build(&ALBUM.replacen("minted_for: $example.album", "minted_for: $title", 1)).unwrap_err();
    assert!(error.starts_with(&format!("{FILE}:5: the block's event is the entity ")), "{error}");
}

#[test]
fn a_block_whose_operations_do_not_build_is_refused_naming_its_line() {
    let error = build(&ALBUM.replacen("optional: false", "optional: false\n    optional: true", 1)).unwrap_err();
    assert_eq!(error, format!("{FILE}:16: the block's operations do not build: the values set `optional` twice"));
}

fn values(values: Vec<(PropertyId, Option<Value>)>) -> Operations {
    Operations { backends: BTreeMap::from([(LWW.to_owned(), BackendOperations::Values(values))]), memberships: Vec::new() }
}

fn label(text: &str) -> (PropertyId, Option<Value>) { (PropertyId::System(SystemProperty::Label), Some(Value::String(text.to_owned()))) }

/// The values build the operation that writes them and the bytes go as they are, each
/// backend's in the order of the backends' names; the memberships follow in the order stated,
/// which here is not the order of their ids.
#[test]
fn backend_operations_precede_memberships_in_the_order_stated() {
    let lww = vec![BackendOperation { diff: lww_diff(&BTreeMap::from([label("example.album")])) }];
    let models = vec![ComponentId::System(SystemComponent::Property), ComponentId::System(SystemComponent::Model)];

    let mut operations = values(vec![label("example.album")]);
    operations.backends.insert("yrs".to_owned(), BackendOperations::Bytes(vec![1, 2, 3]));
    operations.memberships = models.clone();

    let yrs = vec![BackendOperation { diff: vec![1, 2, 3] }];
    let mut expected = OperationSet::from_backends(BTreeMap::from([("lww".to_owned(), lww), ("yrs".to_owned(), yrs)]));
    for model in models {
        expected.push(Operation::Membership(Membership::Add(model)));
    }
    assert_eq!(operation_set(&operations).unwrap(), expected);
}

#[test]
fn no_values_build_no_operation() {
    assert_eq!(operation_set(&values(Vec::new())).unwrap(), OperationSet::default());
}

#[test]
fn values_the_backend_would_drop_or_overwrite_are_refused() {
    assert_eq!(operation_set(&values(vec![(PropertyId::Id, None)])).unwrap_err(), BuildError::IdProperty);
    let twice = operation_set(&values(vec![label("a"), label("b")])).unwrap_err();
    assert_eq!(twice, BuildError::RepeatedProperty(PropertyId::System(SystemProperty::Label)));
}

#[test]
fn values_for_a_backend_without_a_text_form_are_refused() {
    let mut operations = values(vec![label("a")]);
    let stated = operations.backends.remove(LWW).unwrap();
    operations.backends.insert("yrs".to_owned(), stated);
    assert_eq!(operation_set(&operations).unwrap_err(), BuildError::NoTextForm("yrs".to_owned()));
}
