//! Component descriptors and property conversion with both kinds of views disabled.

use ankurah::{
    types::{LocalRefScope, PropertyError, PropertyReader, PropertyWriter, RefTarget, StructProperty},
    BaseComponent, Component, EntityId, Property, Ref, Value,
};
use std::collections::BTreeMap;

#[derive(Component, Debug, PartialEq)]
#[component(no_core, no_stream, label = "portable-message", must_understand)]
#[component(id = "Mh4-PgmUmmO-GFOY-apWR_9dWCS6TLfmEP2rZh9pLkw")]
struct Message {
    #[property(id = "t5glpYoXfsw9osusikY9uM_Gs6AfBkd5k_FogxgNzo0", renamed_from = "body")]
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

#[derive(Component)]
#[component(no_core, no_stream, mint = "minted/album.evpack")]
struct WrongMintedType {
    title: String,
    year: Option<String>,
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
    let catalog = ankurah_tests::catalog_forge::forge_catalog("portable-message", "Message", &[("text", "yrs", "string")], b"explicit-id");
    assert_eq!(descriptor.explicit_id, Some(catalog.model));
    assert!(descriptor.must_understand);
    assert_eq!(descriptor.properties.len(), 4);
    let text = &descriptor.properties[0];
    assert_eq!(text.explicit_id, Some(catalog.properties[0]));
    assert_eq!(text.renamed_from, Some("body"));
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
fn minted_properties_preserve_identity_and_reject_value_type_mismatch_before_output() {
    // Without a Core view, the field needs no LWW annotation even though the mint records LWW.
    let album = MintedAlbum { title: "Blue".into(), year: Some(1971) };
    let mut properties = Properties::default();
    album.write_properties(&mut properties).unwrap();
    assert_eq!(MintedAlbum::read_properties(&properties).unwrap(), album);
    assert_eq!(MintedAlbum::descriptor().explicit_id.unwrap().to_base64(), "e3YTvbpquBXOU666kNgI7Pi7046IrwUAD6J_Vg0iv6E");
    assert_eq!(MintedAlbum::descriptor().properties[0].explicit_id.unwrap().to_base64(), "byCukwZmieht00N8okyxyYHi3EgOANci_YhIHHS1E70");

    let mut empty = Properties::default();
    let wrong_type = WrongMintedType { title: "Blue".into(), year: Some("1971".into()) };
    assert!(matches!(wrong_type.write_properties(&mut empty), Err(PropertyError::InvalidValue { .. })));
    assert!(matches!(WrongMintedType::read_properties(&empty), Err(PropertyError::InvalidValue { .. })));
    assert!(empty.0.is_empty());
}
