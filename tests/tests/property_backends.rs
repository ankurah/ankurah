mod common;
use ankurah::{policy::DEFAULT_CONTEXT as c, types::PropertyError, Component, Node, PermissiveAgent, Property, Value};
use ankurah_storage_sled::SledStorageEngine;
use anyhow::Result;

use serde::{Deserialize, Serialize};
use std::sync::Arc;
use wasm_bindgen::prelude::*;

#[derive(Property, Serialize, Deserialize, PartialEq, Eq, Debug)]
#[wasm_bindgen]
pub enum Visibility {
    Public,
    Unlisted,
    Private,
}

#[derive(Component, Debug, Serialize, Deserialize)]
pub struct Video {
    #[active_type(YrsString)]
    pub title: String,
    #[active_type(YrsString)]
    pub description: Option<String>,
    #[active_type(LWW)]
    pub visibility: Visibility,
    #[active_type(LWW)]
    pub attribution: Option<String>,
}

#[tokio::test]
async fn property_backends() -> Result<()> {
    let node = Node::new_durable(Arc::new(SledStorageEngine::new_test().unwrap()), PermissiveAgent::new());
    node.system.create().await?;
    let ctx = node.context_async(c).await?;

    let trx = ctx.begin();
    let cat_video = trx
        .create(&Video {
            title: "Cat video #2918".into(),
            description: Some("Test".into()),
            visibility: Visibility::Public,
            attribution: None,
        })
        .await?;

    let id = cat_video.id();
    cat_video.visibility()?.set(&Visibility::Unlisted)?;
    cat_video.title()?.insert(15, " (Very cute)")?;
    trx.commit().await?;

    let video = ctx.get::<VideoView>(id).await?;
    assert_eq!(video.visibility().unwrap(), Visibility::Unlisted);
    assert_eq!(video.title().unwrap(), "Cat video #2918 (Very cute)");
    assert_eq!(video.description()?, Some("Test".into()));
    assert_eq!(video.attribution()?, None);

    let trx = ctx.begin();
    let video = trx
        .create(&Video { title: "Untitled".into(), description: None, visibility: Visibility::Private, attribution: Some("Author".into()) })
        .await?;
    let id = video.id();
    trx.commit().await?;
    let video = ctx.get::<VideoView>(id).await?;
    assert_eq!(video.description()?, None);
    assert_eq!(video.attribution()?, Some("Author".into()));

    Ok(())
}

#[derive(Debug, PartialEq, Serialize, Deserialize, Property)]
#[property(no_ffi)]
enum State {
    Pending,
    Complete { attempts: u32 },
}

#[test]
fn derived_property_round_trips_as_a_json_string() {
    let state = State::Complete { attempts: 3 };
    let value = state.into_value().unwrap();
    assert_eq!(value, Some(Value::String(r#"{"Complete":{"attempts":3}}"#.into())));
    assert_eq!(State::from_value(value).unwrap(), state);
    assert!(matches!(State::from_value(None), Err(PropertyError::Missing)));
    assert!(matches!(State::from_value(Some(Value::Bool(false))), Err(PropertyError::InvalidVariant { .. })));
    assert!(matches!(State::from_value(Some(Value::String("invalid".into()))), Err(PropertyError::DeserializeError(_))));
}
