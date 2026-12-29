//! Local two-node walkthrough. Only disposable test identities are used.
//! Run `bash extensions/jwt-auth/check-extension.sh demo` from the workspace.
#[allow(dead_code)]
#[path = "../tests/common.rs"]
mod common;
use ankurah::{signals::Wait, stream::SigningKey, Component, Node};
use ankurah_connector_local_process::LocalProcessConnection;
use ankurah_core::error::MutationError;
use ankurah_extensions::package;
use ankurah_jwt_auth::{
    extension::{self, Provider},
    JwtAgent, JwtContext,
};
use ankurah_storage_sled::SledStorageEngine;
use std::sync::Arc;

#[derive(Component, Debug, serde::Serialize, serde::Deserialize)]
pub struct Post {
    #[active_type(LWW)]
    pub title: String,
    #[active_type(LWW)]
    pub body: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> { tokio::time::timeout(std::time::Duration::from_secs(90), walkthrough()).await? }

async fn walkthrough() -> anyhow::Result<()> {
    // This demo signs the just-built guest locally. A real consumer pins a
    // publisher and release independently and receives the signed bytes.
    let path = std::env::var_os("JWT_EXTENSION_WASM").ok_or_else(|| anyhow::anyhow!("run extensions/jwt-auth/check-extension.sh demo"))?;
    let wasm = std::fs::read(path)?;
    let publisher = SigningKey::from_bytes(&[42; 32]); // public test fixture
    let document = extension::description()?.document(&publisher)?;
    let bytes = package::pack(&document, &wasm, &publisher)?;
    let verified = package::verify(&bytes, &publisher.verifying_key())?;
    let guest = Provider::from_verified(&verified)?;
    println!("Verified {} Wasm bytes in a {} byte signed Stream.", wasm.len(), bytes.len());

    let keys = common::test_keys();
    let policy = JwtAgent::new_durable(keys.clone(), common::blog_config_path())?;
    let server = Node::new_durable(Arc::new(SledStorageEngine::new_test()?), policy.clone());
    policy.set_policy(&server, &policy.config()).await?;
    server.context_async(JwtContext::system()).await?.resolve_model_id::<Post>().await?;
    println!("Native node published the blog policy.");

    let replica = JwtAgent::new_ephemeral().with_extension(guest)?;
    let client = Node::new(Arc::new(SledStorageEngine::new_test()?), replica.clone());
    let _connection = LocalProcessConnection::new(&server, &client).await?;
    client.wait_ready().await?;
    anyhow::ensure!(replica.policy_ready() && replica.signing_keys().is_none());
    println!("Wasm replica loaded policy through nine live queries and has only the verification key.");

    let actor = |role: &str| {
        let claims = common::make_claims("demo-user", &[role], "demo@example.org");
        let token = common::sign_token(&keys, &claims);
        JwtContext::from_claims(claims, token)
    };
    let editor = client.context_async(actor("Editor")).await?;
    let reader = client.context_async(actor("Reader")).await?;
    let post = Post { title: "First post".into(), body: "Published by the editor".into() };
    let tx = editor.begin();
    tx.create(&post).await?;
    tx.commit().await?;
    anyhow::ensure!(editor.fetch::<Post>("true").await?.len() == 1);
    println!("Editor created a post and fetched it.");
    let denial = reader.begin().create(&post).await.err();
    anyhow::ensure!(matches!(denial, Some(MutationError::AccessDenied(_))), "expected reader policy denial, got {denial:?}");
    println!("Reader write denied.");

    policy.set_policy(&server, &common::load_minimal_config()).await?;
    replica.state_handle().wait_for(|s| s.config.collections.is_empty().then_some(())).await;
    // Reuse the original editor context after the policy update.
    let denial = editor.begin().create(&post).await.err();
    anyhow::ensure!(matches!(denial, Some(MutationError::AccessDenied(_))), "expected editor policy denial, got {denial:?}");
    println!("Live policy replacement revoked the editor's grant without restarting either node.");
    Ok(())
}
