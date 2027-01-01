//! Component descriptors and property conversion with both kinds of views disabled.

use ankurah::{
    types::{LocalRefScope, PropertyError, PropertyReader, PropertyWriter, RefTarget, StructProperty},
    BaseComponent, Component, EntityId, Property, Ref, Value,
};
use std::collections::BTreeMap;

#[derive(Component, Debug, PartialEq)]
#[component(no_core, no_stream, must_understand)]
struct Message {
    text: String,
    title: String,
    reply: Option<Ref<Message>>,
    attempts: i32,
    #[component(ephemeral)]
    cache: bool,
}

#[derive(Component)]
#[component(no_core, no_stream)]
struct Empty {}

#[derive(Component, Debug, PartialEq)]
#[component(no_core, no_stream, mint = "minted/album.evpack")]
struct MintedAlbum {
    title: String,
    year: Option<i64>,
}

#[derive(Default)]
struct Properties(BTreeMap<String, Option<Value>>);

impl PropertyWriter for Properties {
    fn write(&mut self, property: &StructProperty, value: Option<Value>) -> Result<(), PropertyError> {
        self.0.insert(property.name.into(), value);
        Ok(())
    }
}

impl PropertyReader for Properties {
    fn read(&self, property: &StructProperty) -> Result<Option<Value>, PropertyError> { Ok(self.0.get(property.name).cloned().flatten()) }
}

#[test]
fn descriptor_preserves_identity_and_optional_metadata() {
    let descriptor = Message::descriptor();
    assert_eq!(descriptor.label, "portable-message");
    assert!(descriptor.must_understand);
    assert_eq!(descriptor.properties.len(), 4);
    assert!(descriptor.properties[2].optional);
    assert_eq!(descriptor.properties[2].value_type, "entityid");
    assert!(Empty::descriptor().properties.is_empty());
}

#[test]
fn local_and_entity_id_references_round_trip_through_properties() {
    for reply in [
        None,
        Some(Ref::new(EntityId::from_bytes([9; 32]))),
        Some(Ref::from_target(RefTarget::Local { scope: LocalRefScope::new(), index: 7 })),
    ] {
        let message = Message { text: "hello".into(), title: "subject".into(), reply, attempts: 3, cache: false };
        let mut properties = Properties::default();
        message.write_properties(&mut properties).unwrap();
        assert_eq!(Message::read_properties(&properties).unwrap(), message);
        assert_eq!(reply.into_value().unwrap(), reply.map(|r| Value::from(r.target())));
    }
}

#[test]
fn read_reports_missing_required_values_and_invalid_types() {
    let mut properties = Properties::default();
    assert!(matches!(Message::read_properties(&properties), Err(PropertyError::Missing)));
    properties.0.insert("text".into(), Some(Value::Bool(true)));
    assert!(matches!(Message::read_properties(&properties), Err(PropertyError::InvalidVariant { .. })));
}

#[test]
fn minted_properties_preserve_identity_without_a_core_backend() {
    // Without a Core view, the field needs no LWW annotation even though the mint records LWW.
    let album = MintedAlbum { title: "Blue".into(), year: Some(1971) };
    let mut properties = Properties::default();
    album.write_properties(&mut properties).unwrap();
    assert_eq!(MintedAlbum::read_properties(&properties).unwrap(), album);
    assert_eq!(MintedAlbum::descriptor().id().as_entity_id().unwrap().to_base64(), "Pl9-G6fDaYLSP-2tmVyv6nytq6zKTppFqIqVTdBsH8U");
    assert_eq!(MintedAlbum::descriptor().properties[0].id.to_string(), "Z_BdfJV0s3r7RSyUulGg1LrCqWP-tqwLMBklkaXsxvk");
}
