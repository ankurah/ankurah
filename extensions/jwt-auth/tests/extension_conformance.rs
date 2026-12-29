//! Re-run the original suites without changing their agent constructors.
//! Run with ./extensions/jwt-auth/check-extension.sh.
#![allow(dead_code)]
#[cfg(feature = "extension-wasmtime")]
mod common;
#[cfg(feature = "extension-wasmtime")]
mod wasm {
    use ankurah::stream::SigningKey;
    use ankurah_extensions::package;
    use ankurah_jwt_auth::extension::{self, Provider};
    use std::sync::OnceLock;

    pub(super) fn test_provider() -> Provider {
        static PROVIDER: OnceLock<Provider> = OnceLock::new();
        PROVIDER
            .get_or_init(|| {
                let path = std::env::var_os("JWT_EXTENSION_WASM").expect("run extensions/jwt-auth/check-extension.sh to build the guest");
                let code = std::fs::read(path).expect("load compiled JWT guest");
                // This disposable publisher exists only inside this test binary.
                let key = SigningKey::from_bytes(&[42; 32]);
                let document = extension::description().unwrap().document(&key).unwrap();
                let bytes = package::pack(&document, &code, &key).unwrap();
                let checked = package::verify(&bytes, &key.verifying_key()).unwrap();
                let provider = Provider::from_verified(&checked).unwrap();
                assert_eq!(provider.release(), Some(checked.release()));
                provider
            })
            .clone()
    }

    #[ctor::ctor]
    fn select_wasm() { Provider::set_test_factory(test_provider); }

    #[test]
    fn selected_provider_is_the_signed_module() {
        let agent = ankurah_jwt_auth::JwtAgent::new_ephemeral();
        assert_eq!(agent.extension_release(), test_provider().release());
    }
}

#[path = "adversarial_rbac_tests.rs"]
mod adversarial_rbac_tests;
#[path = "adversarial_tests.rs"]
mod adversarial_tests;
#[path = "config_tests.rs"]
mod config_tests;
#[path = "context_tests.rs"]
mod context_tests;
#[path = "filter_predicate_custom_tests.rs"]
mod filter_predicate_custom_tests;
#[path = "filter_predicate_tests.rs"]
mod filter_predicate_tests;
#[path = "keys_tests.rs"]
mod keys_tests;
#[path = "membership_permissions.rs"]
mod membership_permissions;
#[path = "node_policy_sync_tests.rs"]
mod node_policy_sync_tests;
#[path = "node_tests.rs"]
mod node_tests;
#[path = "nonid_subject_tests.rs"]
mod nonid_subject_tests;
#[path = "policy_binding.rs"]
mod policy_binding;
#[path = "policy_bootstrap.rs"]
mod policy_bootstrap;
#[path = "retrieval_privilege_tests.rs"]
mod retrieval_privilege_tests;
#[path = "schema_registration_tests.rs"]
mod schema_registration_tests;
#[path = "scope_rule_ops_tests.rs"]
mod scope_rule_ops_tests;
#[path = "scoped_fetch_repro.rs"]
mod scoped_fetch_repro;
#[path = "scoped_live_update_tests.rs"]
mod scoped_live_update_tests;

// Opt in with JWT_TIMING=1. Measure warm calls through the public PolicyAgent
// surface including Stream encoding, validation and decoding in both directions.
#[cfg(feature = "extension-wasmtime")]
#[test]
fn warm_policy_calls() -> anyhow::Result<()> {
    if std::env::var_os("JWT_TIMING").is_none() {
        return Ok(());
    }
    use ankurah_core::policy::PolicyAgent;
    use ankurah_jwt_auth::{extension::Provider, JwtAgent, JwtContext};
    use std::{hint::black_box, time::Instant};
    fn sample(label: &str, mut work: impl FnMut()) {
        for _ in 0..16 {
            work()
        }
        let mut us = Vec::new();
        for _ in 0..512 {
            let start = Instant::now();
            work();
            us.push(start.elapsed().as_secs_f64() * 1e6);
        }
        us.sort_by(f64::total_cmp);
        println!("{label} n={} median={:.1}us p95={:.1}us p99={:.1}us", us.len(), us[255], us[486], us[506]);
    }
    let actor = JwtContext::from_claims(common::make_claims("author-42", &["Author"], "author@example.org"), String::new());
    for (label, provider) in [("native", Provider::native()?), ("wasm", wasm::test_provider())] {
        let agent = JwtAgent::new_ephemeral().with_extension(provider)?;
        agent.update_config(common::load_blog_config());
        let model = common::policy_models(&agent, &["post", "comment", "tag", "user"]).id("post");
        sample(&format!("{label} model"), || {
            agent.can_access_model(black_box(&actor), black_box(&model)).unwrap();
        });
        sample(&format!("{label} scoped query"), || {
            black_box(agent.query_predicate(black_box(&actor)).unwrap());
        });
    }
    Ok(())
}
