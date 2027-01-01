//! Compiled component descriptors and lazy installation of referenced mints.

mod common;
use ankurah::property::{Json, Ref};
use ankurah::{BaseComponent, Component};
use common::*;
use serde::{Deserialize, Serialize};

// A referenced model, so Ref<T> has a target.
#[derive(Component, Debug, Serialize, Deserialize)]
pub struct DescArtist {
    pub name: String,
}

#[derive(Component, Debug)]
pub struct DescRef {
    pub artist: Ref<DescArtist>,
}

#[tokio::test]
async fn reference_get_installs_target_lazily() -> anyhow::Result<()> {
    let server = durable_sled_setup().await?;
    let ctx = server.context(DEFAULT_CONTEXT)?;
    let missing = EntityId::random();
    let trx = ctx.begin();
    let source = trx.create(&DescRef { artist: Ref::new(missing) }).await?.id();
    trx.commit().await?;

    let source = ctx.get::<DescRef>(source).await?;
    let artist_ref = source.artist()?;
    assert!(server.catalog.model_by_label("schema_test_artist")?.is_none());

    assert!(matches!(artist_ref.await, Err(ankurah::error::RetrievalError::EntityNotFound(id)) if id == missing));
    assert!(server.catalog.model_by_label("schema_test_artist")?.is_some());

    let trx = ctx.begin();
    let artist_id = trx.create(&DescArtist { name: "Muse".into() }).await?.id();
    trx.get::<DescRef>(&source.id()).await?.artist()?.set(&Ref::new(artist_id))?;
    trx.commit().await?;
    let artist_ref = source.artist()?;

    assert_eq!(artist_ref.await?.name()?, "Muse");
    assert_eq!(ctx.get::<DescArtist>(artist_id).await?.name()?, "Muse");
    assert_eq!(ctx.fetch::<DescArtist>("true").await?.len(), 1);
    Ok(())
}

/// A model exercising EVERY row of the normative mapping table, plus
/// the attribute surfaces. Field order is meaningful: the schema preserves
/// declaration order.
#[derive(Component, Debug, Serialize, Deserialize)]
pub struct DescAllTypes {
    // String (default YrsString) -> ("yrs", "string")
    pub yrs_name: String,
    // Option<String> -> ("lww", "string", optional): yrs accepts only bare
    // String (`^String$`), and a yrs text cannot represent None as distinct
    // from "".
    pub yrs_opt: Option<String>,
    // #[active_type(LWW)] String -> ("lww", "string")
    #[active_type(LWW)]
    pub lww_str: String,
    // LWW<i16> -> ("lww", "i16")
    pub num_i16: i16,
    // LWW<i32> -> ("lww", "i32")
    pub num_i32: i32,
    // LWW<i64> -> ("lww", "i64")
    pub num_i64: i64,
    // LWW<f64> -> ("lww", "f64")
    pub num_f64: f64,
    // LWW<bool> -> ("lww", "bool")
    pub flag: bool,
    // LWW<Vec<u8>> -> ("lww", "binary")
    pub blob: Vec<u8>,
    // LWW<Json> -> ("lww", "json")
    pub doc: Json,
    // Ref<T> -> ("lww", "entityid")
    pub artist: Ref<DescArtist>,
    // Option<i32> -> ("lww", "i32", optional)
    pub maybe_i32: Option<i32>,
    // Option<Ref<T>> -> ("lww", "entityid", optional)
    pub maybe_artist: Option<Ref<DescArtist>>,
    // An ephemeral field: EXCLUDED from the schema entirely.
    #[component(ephemeral)]
    pub scratch: String,
}

/// Every normative-table row is present with the exact (backend,
/// value_type, optional) descriptor and in declaration order; ephemeral
/// fields are excluded.
#[test]
fn schema_covers_every_normative_row() {
    assert_eq!(DescArtist::descriptor().label, "schema_test_artist");
    assert_eq!(DescArtist::descriptor().properties[0].component_label, "schema_test_artist");
    assert_eq!(DescArtist::descriptor().name, "DescArtist");
    let schema = DescAllTypes::descriptor();
    assert_eq!(schema.label, "descalltypes");
    assert_eq!(schema.name, "DescAllTypes");

    // (field, name, backend, value_type, optional)
    let expected: &[(&str, &str, &str, &str, bool)] = &[
        ("yrs_name", "yrs_name", "yrs", "string", false),
        // Option<String> -> lww (in-tree resolution; see field comment).
        ("yrs_opt", "yrs_opt", "lww", "string", true),
        ("lww_str", "lww_str", "lww", "string", false),
        ("num_i16", "num_i16", "lww", "i16", false),
        ("num_i32", "num_i32", "lww", "i32", false),
        ("num_i64", "num_i64", "lww", "i64", false),
        ("num_f64", "num_f64", "lww", "f64", false),
        ("flag", "flag", "lww", "bool", false),
        ("blob", "blob", "lww", "binary", false),
        ("doc", "doc", "lww", "json", false),
        ("artist", "artist", "lww", "entityid", false),
        ("maybe_i32", "maybe_i32", "lww", "i32", true),
        ("maybe_artist", "maybe_artist", "lww", "entityid", true),
    ];

    assert_eq!(schema.properties.len(), expected.len(), "ephemeral `scratch` must be excluded");
    for (i, (field, name, backend, value_type, optional)) in expected.iter().enumerate() {
        let f = &schema.properties[i];
        assert_eq!(f.component_label, schema.label);
        assert_eq!(f.field, *field, "field[{i}] name");
        assert_eq!(f.name, *name, "field[{i}] display name");
        assert_eq!(f.backend, *backend, "field[{i}] backend");
        assert_eq!(f.value_type, *value_type, "field[{i}] value_type");
        assert_eq!(f.optional, *optional, "field[{i}] optional");
    }

    // The ephemeral field is nowhere in the schema.
    assert!(schema.field_by_name("scratch").is_none());
}
