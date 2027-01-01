mod common;

use ankurah::{Component, Node, Ref};
use ankurah_core::{error::RetrievalError, schema::catalog::SysModelRow};
use ankurah_jwt_auth::{JwtAgent, JwtContext};
use ankurah_storage_sled::SledStorageEngine;
use std::sync::Arc;

type TestNode = Node<SledStorageEngine, JwtAgent>;

#[derive(Component, Debug, serde::Serialize, serde::Deserialize)]
pub struct RegistrationOwner {
    pub name: String,
}

#[derive(Component, Debug, serde::Serialize, serde::Deserialize)]
pub struct RegistrationRecord {
    pub owner: Ref<RegistrationOwner>,
    pub body: String,
}

async fn setup() -> anyhow::Result<TestNode> {
    let agent = JwtAgent::new_durable(common::test_keys(), common::blog_config_path())?;
    let node = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), agent.clone());
    agent.set_policy(&node, &agent.config()).await?;
    node.wait_ready().await?;
    Ok(node)
}

#[tokio::test]
async fn catalog_read_exemption_does_not_cover_a_resident_application_entity() -> anyhow::Result<()> {
    let node = setup().await?;
    let root = node.context_async(JwtContext::system()).await?;
    let id = {
        let trx = root.begin();
        let owner = trx.create(&RegistrationOwner { name: "Owner".into() }).await?;
        let id = trx.create(&RegistrationRecord { owner: owner.id().into(), body: "private".into() }).await?.id();
        trx.commit().await?;
        id
    };
    let resident = root.get::<RegistrationRecord>(id).await?;
    let anonymous = node.context_async(JwtContext::NoUser).await?;
    assert!(matches!(anonymous.get::<RegistrationRecord>(id).await, Err(RetrievalError::AccessDenied(_))));
    assert!(matches!(anonymous.get::<SysModelRow>(id).await, Err(RetrievalError::AccessDenied(_))));
    let model_id = node.catalog.model_by_label("registrationrecord").unwrap().expect("installed model").0;
    assert_eq!(anonymous.get::<SysModelRow>(model_id).await?.id(), model_id);
    assert_eq!(resident.id(), id, "keep the inaccessible entity resident through the mismatched read");
    Ok(())
}
