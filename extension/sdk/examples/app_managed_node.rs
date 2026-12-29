//! A seed-aware peering guest. Only a successful host registration may commit adoption.
use ankurah::Component;
use ankurah_extension_sdk::{self as sdk, peering::*, ExtensionResult};
#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../mints/examples/app-managed-node.evpack")]
pub struct AppManagedNode {}

impl PeerHooks for AppManagedNode {
    fn provide_presence(&mut self, request: &PresenceRequest, _: &()) -> ExtensionResult<PresenceData> {
        Ok(PresenceData { payload: request.local.clone() })
    }

    fn before_registration(&mut self, obs: &PeerObservation, _: &()) -> ExtensionResult<PeerAssessment> {
        let mut assessment = PeerAssessment { refusal: None, proposed_seed: None };
        if let (true, Some(remote)) = (obs.trusted, obs.verified_seed) {
            match obs.local_seed {
                None => assessment.proposed_seed = Some(remote),
                Some(local) if local != remote => assessment.refusal = Some("different application seed".into()),
                Some(_) => (),
            }
        }
        Ok(assessment)
    }
}
sdk::export!(peering, AppManagedNode, AppManagedNode {});
