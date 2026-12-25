use super::*;
use ankurah_core_types::{ComponentId, EntityId, SystemComponent, SystemProperty, Value};
use ankurah_proto::{AuthorId, EventBody};
use std::path::Path;

/// A kept file, minted by Ankurah's own code: the definitions of a model, of its `title` and of
/// its optional `year`, each property's followed by its link's. Their headers stand on lines
/// 1, 5, 16, 25 and 36.
const ALBUM: &str = r#"[SUqzsDle1gQu7f0_BQQiANLt4BJQJrsZdzIuXJ9AMHQ]
nonce: h485BSF77pZZDsTYRncKVJJn8IlgU6pXV1_Z7elj1mY, timestamp: 2026-11-30T20:29:45.830Z
lww: { label: "example.album", name: "Album" }, member: system:model

[QsCRML1GBdMLvAqLYSxkJTLY-rBwx6TFgWx2i7C54x4]
nonce: AU62d7Ce27pCOmY6lwSXFgrmxL2Kz96-WvfWS71oNtk, timestamp: 2026-11-30T20:29:45.831Z
lww: {
    name: "title"
    backend: "lww"
    value_type: "string"
    minted_for: $example.album
    target_model: none
}
member: system:property

[P-nTx5FkXXLEkjN-PjZ_JE54JfPUQpnFazQzSZI0rmQ]
nonce: nzopBxKxegMJm96XaQHoNBLepwyyLXMhB6QrbMdYVp0, timestamp: 2026-11-30T20:29:45.831Z
lww: {
    model: $example.album
    property: $title
    optional: false
}
member: system:model-property

[X9uwn8TRf1GWWQwibzjqJFIuFmdqe5bjBez5CRu5BI4]
nonce: LvW_AGjEc5iSnRNGjv11SlXAeoMxRy37K-iTrzkDaNo, timestamp: 2026-11-30T20:29:45.831Z
lww: {
    name: "year"
    backend: "lww"
    value_type: "i64"
    minted_for: $example.album
    target_model: none
}
member: system:property

[ohiRTUSbaBnj0EDjxYyln-KBci1r_TxGlmqBHMEqhG4]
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

#[test]
fn standalone_id_requires_one_verified_event() {
    use super::super::single_id;
    let first = ALBUM.split_once("\n\n").unwrap().0;
    assert_eq!(single_id(FILE, first).unwrap(), id("SUqzsDle1gQu7f0_BQQiANLt4BJQJrsZdzIuXJ9AMHQ"));
    assert!(single_id(FILE, ALBUM).unwrap_err().contains("exactly one"));
    assert!(single_id(FILE, &first.replace("Album", "Changed")).unwrap_err().contains("not SUqzsDle"));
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
    assert!(events.iter().all(|event| matches!(event.body, EventBody::Genesis { author: AuthorId::Unknown, .. })));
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
        error.starts_with(&refused) && error.ends_with(", not SUqzsDle1gQu7f0_BQQiANLt4BJQJrsZdzIuXJ9AMHQ, which its header names"),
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
