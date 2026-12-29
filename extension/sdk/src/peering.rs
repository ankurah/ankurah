//! Peering hooks. Verification, registration, persistence and reset stay in the node.
use crate::{Error, ExtensionResult};
use ankurah::{Component, EntityId};
#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../mints/peering/peering.evpack")]
pub struct Peering {}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../mints/peering/provide-presence.evpack")]
pub struct ProvidePresence {}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../mints/peering/before-registration.evpack")]
pub struct BeforeRegistration {}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../mints/peering/presence-request.evpack")]
pub struct PresenceRequest {
    pub local: Option<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../mints/peering/presence-data.evpack")]
pub struct PresenceData {
    pub payload: Option<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../mints/peering/peer-observation.evpack")]
pub struct PeerObservation {
    pub peer: EntityId,
    pub trusted: bool,
    pub local_seed: Option<EntityId>,
    pub verified_seed: Option<EntityId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../mints/peering/peer-assessment.evpack")]
pub struct PeerAssessment {
    pub refusal: Option<String>,
    pub proposed_seed: Option<EntityId>,
}

fn check_presence(input: &PresenceRequest, output: &PresenceData) -> ExtensionResult<()> {
    // This profile can forward or withhold a host-approved attestation, never substitute one.
    if output.payload.is_some() && output.payload != input.local {
        return Err(Error::Denied);
    }
    Ok(())
}
fn check_observation(input: &PeerObservation, _: &()) -> ExtensionResult<()> {
    if !input.trusted && input.verified_seed.is_some() {
        return Err(Error::Denied);
    }
    Ok(())
}
fn check_assessment(input: &PeerObservation, output: &PeerAssessment) -> ExtensionResult<()> {
    if output.proposed_seed.is_some()
        && (!input.trusted || input.local_seed.is_some() || input.verified_seed != output.proposed_seed || output.refusal.is_some())
    {
        return Err(Error::Denied);
    }
    Ok(())
}

extension_type! {
    PeerHooks, Peering, (),
    provide_presence: ProvidePresence(PresenceRequest) -> PresenceData, output = check_presence;
    before_registration: BeforeRegistration(PeerObservation) -> PeerAssessment, input = check_observation, output = check_assessment;
}
