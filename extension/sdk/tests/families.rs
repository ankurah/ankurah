#![cfg(all(feature = "host", not(target_arch = "wasm32")))]
use ankurah::{stream::SigningKey, EntityId};
use ankurah_extension_sdk::{
    host::Target,
    id as mint, peering,
    peering::*,
    policy,
    policy::*,
    render,
    render::*,
    runtime::{
        guest::{Request, Step},
        host::{Caller, Registry},
        wire, Description,
    },
    Error, ExtensionResult, Operation,
};
use std::time::{Duration, Instant};

#[path = "../examples/album.rs"]
mod album;
#[path = "../examples/app_managed_node.rs"]
mod app_managed_node;
#[path = "../examples/workspace_policy.rs"]
mod workspace_policy;

fn id(n: u8) -> EntityId { EntityId::from_bytes([n; 32]) }
fn deadline() -> Instant { Instant::now() + Duration::from_secs(5) }

struct Host {
    registry: Registry,
    key: SigningKey,
    wasm: bool,
}
impl Host {
    fn new(wasm: bool) -> Self { Self { wasm, registry: Registry::default(), key: SigningKey::from_bytes(&[5; 32]) } }

    fn install(&self, name: &str, description: Description, handler: fn(Request<'_>) -> ExtensionResult<Step>) -> ExtensionResult<Target> {
        let doc = description.document(&self.key)?;
        assert_eq!(doc.understand(&[])?, description);
        let target = Target {
            installation: self.registry.install_native(description.clone(), handler)?,
            instance: description.instance,
            scope: id(1),
            pin: None,
        };
        if self.wasm {
            #[cfg(feature = "runtime-tests")]
            {
                use ankurah_extension_sdk::runtime::package;
                let dir = std::path::PathBuf::from(std::env::var_os("SDK_GUESTS").expect("run extension/sdk/check.sh"));
                let wasm = std::fs::read(dir.join(format!("{name}.wasm"))).unwrap();
                let artifact = package::pack(&doc, &wasm, &self.key)?;
                let verified = package::verify(&artifact, &self.key.verifying_key())?;
                assert_eq!(verified.document().understand(&[])?, description);
                assert_eq!(verified.code(), wasm);
                let installation = self.registry.install_wasm(&verified)?;
                println!("{name} module={}B description={}B signed_package={}B", wasm.len(), doc.bytes().len(), artifact.len());
                return Ok(Target { installation, pin: Some(verified.release()), ..target });
            }
            #[cfg(not(feature = "runtime-tests"))]
            panic!("enable runtime-tests for {name}");
        }
        Ok(target)
    }

    fn render(&self) -> ExtensionResult<()> {
        let target = self.install("album", album::description()?, album::handle)?;
        let d = album::description()?.document(&self.key)?.understand(&[])?;
        let metadata = Declaration::inspect(&d)?;
        assert_eq!(metadata.variants.iter().map(|v| v.key.as_str()).collect::<Vec<_>>(), ["rich", "compact"]);
        assert_eq!(metadata.interests.len(), 3);
        let hint = album::target();
        let hint = wire::decode(&wire::encode(&self.key, (hint,))?)?.entry_point()?.get::<RenderTarget>()?;
        assert!(hint.matches(target.instance, &[mint::<album::Album>()], "compact"));
        assert!(!hint.matches(target.instance, &[id(2)], "compact"));
        let client = render::Client::bind(&self.registry, &target, &self.key, &())?;
        let present = client.present.grant(7)?;
        let projection =
            wire::encode(&self.key, (album::Album { title: "Moonglow".into(), artist: Some("June".into()), cover: Some(id(2)) },))?;
        let input = RenderRequest { entity: id(55), occurrence: 3, revision: 11, label: "cover".into(), projection };
        let first = present.call(input.clone(), deadline())?;
        assert_eq!(
            first,
            Presentation { heading: "Moonglow".into(), detail: Some("June".into()), image: Some(id(2)), occurrence: 3, revision: 11 }
        );
        let second = present.call(RenderRequest { occurrence: 4, label: "compact".into(), ..input.clone() }, deadline())?;
        assert_eq!(second.occurrence, 4);
        assert_eq!(second.image, None);
        assert!(matches!(input.check_output(&second), Err(Error::Stale)));
        if !cfg!(debug_assertions) {
            let mut us = vec![];
            for _ in 0..100 {
                let start = Instant::now();
                let output = present.call(input.clone(), deadline())?;
                us.push(start.elapsed().as_micros());
                assert_eq!(output, first);
            }
            us.sort_unstable();
            println!(
                "album {} 100 warm typed calls, prepared projection, p50={}us p95={}us p99={}us",
                if self.wasm { "wasm" } else { "native" },
                us[49],
                us[94],
                us[98]
            );
        }
        self.batch(&client)?;
        self.registry.revoke(Caller::Host, 7);
        assert!(matches!(present.call(input, deadline()), Err(Error::Denied)));
        Ok(())
    }

    fn batch(&self, client: &render::Client<'_>) -> ExtensionResult<()> {
        let call = client.present_batch.grant(8)?;
        let album = album::Album { title: "Northern Rooms".into(), artist: Some("June".into()), cover: None };
        let data = Some(wire::encode(&self.key, (album,))?);
        let entity = id(55);
        let slot = album::cover_slot(entity);
        let rich = Appearance { request: 1, entity, label: "by artist".into(), variant: "rich".into(), name_only: false };
        let compact = Appearance { request: 2, label: "by tag".into(), variant: "compact".into(), ..rich.clone() };
        let input = Batch {
            locale: "en".into(),
            entities: vec![Projection { entity, data }],
            requests: vec![rich.clone(), compact],
            media: vec![slot.clone()],
            missing: vec![],
        };
        let reply = call.call(input.clone(), deadline())?;
        let [Answer::Presented(a), Answer::Presented(b)] = reply.answers.as_slice() else { panic!("expected two cards") };
        assert_eq!(a.name, "Northern Rooms");
        assert_eq!(a.name, b.name);
        assert_eq!(a.media_property, Some(slot.property));
        assert_eq!(b.media_property, None);
        assert_eq!(reply.lines.len(), 2);
        assert!(matches!(reply.lines[1].1, Line::Rule));
        assert!(matches!(Batch { media: vec![], ..input.clone() }.check_output(&reply), Err(Error::Denied)));
        let mut bad = reply.clone();
        bad.answers[1] = bad.answers[0].clone();
        assert!(input.check_output(&bad).is_err());
        let mut partial = input.clone();
        partial.entities.push(Projection { entity: id(56), data: None });
        partial.missing.push(Missing { entity: id(56), component: mint::<album::Album>(), reason: "not-held-here".into() });
        partial.requests.push(Appearance { request: 3, entity: id(56), ..rich.clone() });
        let three = call.call(partial, deadline())?;
        assert_eq!(three.answers[2], Answer::Declined(Declined { request: 3, reason: "not-held-here".into() }));
        let names = call.call(Batch { requests: vec![Appearance { name_only: true, ..rich }], ..input.clone() }, deadline())?;
        assert!(names.lines.is_empty());
        assert!(matches!(&names.answers[0], Answer::Presented(Shown { under_name: None, media_component: None, .. })));
        if !cfg!(debug_assertions) {
            let mut us = vec![];
            for _ in 0..100 {
                let start = Instant::now();
                let value = call.call(input.clone(), deadline())?;
                us.push(start.elapsed().as_micros());
                assert_eq!(value, reply);
            }
            us.sort_unstable();
            println!(
                "batch {} 100 warm calls, 1 prepared projection, 2 appearances, p50={}us p95={}us p99={}us",
                if self.wasm { "wasm" } else { "native" },
                us[49],
                us[94],
                us[98]
            );
        }
        Ok(())
    }

    fn peering(&self) -> ExtensionResult<()> {
        let target = self.install("app_managed_node", app_managed_node::description()?, app_managed_node::handle)?;
        let client = peering::Client::bind(&self.registry, &target, &self.key, &())?;
        let presence = client.provide_presence.grant(4)?;
        let check = client.before_registration.grant(5)?;
        let local = Some(b"host-approved attestation bytes".to_vec());
        assert_eq!(presence.call(PresenceRequest { local: local.clone() }, deadline())?.payload, local);
        assert_eq!(presence.call(PresenceRequest { local: None }, deadline())?.payload, None);
        let obs = PeerObservation { peer: id(77), trusted: true, local_seed: None, verified_seed: Some(id(9)) };
        let proposed = check.call(obs.clone(), deadline())?;
        assert_eq!(proposed.proposed_seed, Some(id(9)));
        let same = PeerObservation { local_seed: Some(id(9)), ..obs.clone() };
        assert!(same.check_output(&proposed).is_err());
        let pass = PeerAssessment { refusal: None, proposed_seed: None };
        assert_eq!(check.call(same, deadline())?, pass);
        assert_eq!(check.call(PeerObservation { trusted: false, verified_seed: None, ..obs.clone() }, deadline())?, pass);
        assert!(matches!(check.call(PeerObservation { trusted: false, ..obs.clone() }, deadline()), Err(Error::Denied)));
        let mismatch = check.call(PeerObservation { local_seed: Some(id(10)), ..obs }, deadline())?;
        assert!(mismatch.refusal.is_some() && mismatch.proposed_seed.is_none());
        Ok(())
    }

    fn policy(&self) -> ExtensionResult<()> {
        use workspace_policy::*;
        let mut target = self.install("workspace_policy", workspace_policy::description()?, workspace_policy::handle)?;
        let component = mint::<album::Album>();
        let config = |peer, editor| -> ExtensionResult<_> {
            Ok(PolicyContext { peer, revision: 4, parameters: wire::encode(&self.key, (WorkspaceRules { editor, component },))? })
        };
        target.scope = id(10);
        let a = policy::Client::bind(&self.registry, &target, &self.key, &config(id(10), id(1))?)?;
        target.scope = id(11);
        let b = policy::Client::bind(&self.registry, &target, &self.key, &config(id(11), id(2))?)?;
        let at_a = a.predict_edit.grant(1)?;
        let at_b = b.predict_edit.grant(2)?;
        let replicate = a.predict_replication.grant(3)?;
        let change = wire::encode(&self.key, (WorkspaceEdit { component },))?;
        let proposal = EditProposal {
            peer: id(10),
            revision: 4,
            actor: id(1),
            entity: id(55),
            change: change.clone(),
            evidence: Some(wire::encode(&self.key, (MembershipProof { member: true },))?),
        };
        assert!(matches!(at_b.call(proposal.clone(), deadline()), Err(Error::Denied)));
        assert!(matches!(at_a.call(EditProposal { revision: 5, ..proposal.clone() }, deadline()), Err(Error::Stale)));
        let yes = at_a.call(proposal.clone(), deadline())?.likely_accept;
        let no = at_b.call(EditProposal { peer: id(11), ..proposal.clone() }, deadline())?.likely_accept;
        let unknown = at_a.call(EditProposal { evidence: None, ..proposal }, deadline())?.likely_accept;
        assert_eq!((yes, no, unknown), (Some(true), Some(false), None));
        assert_eq!(decide(true, [(Weight::Required, yes), (Weight::Advisory, no)]), LocalDecision::Warn);
        assert_eq!(decide(true, [(Weight::Required, unknown)]), LocalDecision::Defer);
        assert_eq!(decide(true, [(Weight::Required, no), (Weight::Advisory, yes)]), LocalDecision::Block);
        assert_eq!(decide(false, [(Weight::Advisory, yes)]), LocalDecision::Block);
        let candidate = ReplicationCandidate { peer: id(10), revision: 4, entity: id(55), projection: Some(change) };
        assert_eq!(replicate.call(candidate.clone(), deadline())?.likely_wanted, Some(true));
        let other = wire::encode(&self.key, (WorkspaceEdit { component: id(7) },))?;
        assert_eq!(
            replicate.call(ReplicationCandidate { projection: Some(other), ..candidate.clone() }, deadline())?.likely_wanted,
            Some(false)
        );
        assert_eq!(replicate.call(ReplicationCandidate { projection: None, ..candidate }, deadline())?.likely_wanted, None);
        Ok(())
    }
}

#[test]
fn album_renderer() -> ExtensionResult<()> { Host::new(false).render() }
#[test]
fn app_managed_peering() -> ExtensionResult<()> { Host::new(false).peering() }
#[test]
fn peer_specific_predictions() -> ExtensionResult<()> { Host::new(false).policy() }

#[cfg(feature = "runtime-tests")]
#[test]
#[ignore = "run extension/sdk/check.sh to build all guests"]
fn signed_guests_run_the_same_cases() -> ExtensionResult<()> {
    let host = Host::new(true);
    host.render()?;
    host.peering()?;
    host.policy()
}
