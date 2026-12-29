//! One stateless implementation, reusable with a distinct configuration for each peer.
use ankurah::{Component, EntityId};
use ankurah_extension_sdk::{self as sdk, policy::*, runtime::wire, ExtensionResult};
#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../mints/examples/workspace-policy.evpack")]
pub struct WorkspacePolicy {}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../mints/examples/workspace-rules.evpack")]
pub struct WorkspaceRules {
    pub editor: EntityId,
    pub component: EntityId,
}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../mints/examples/workspace-edit.evpack")]
pub struct WorkspaceEdit {
    pub component: EntityId,
}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../mints/examples/membership-proof.evpack")]
pub struct MembershipProof {
    pub member: bool,
}

impl Policy for WorkspacePolicy {
    fn predict_edit(&mut self, input: &EditProposal, config: &PolicyContext) -> ExtensionResult<EditForecast> {
        let rules = wire::decode(&config.parameters)?.entry_point()?.get::<WorkspaceRules>()?;
        let edit = wire::decode(&input.change)?.entry_point()?.get::<WorkspaceEdit>()?;
        let (likely_accept, reason) = if edit.component != rules.component || input.actor != rules.editor {
            (Some(false), "outside the configured editor or component")
        } else if let Some(bytes) = &input.evidence {
            let proof = wire::decode(bytes)?.entry_point()?.get::<MembershipProof>()?;
            (Some(proof.member), "local membership snapshot")
        } else {
            (None, "no local membership evidence")
        };
        Ok(EditForecast { likely_accept, reason: reason.into() })
    }

    fn predict_replication(&mut self, input: &ReplicationCandidate, config: &PolicyContext) -> ExtensionResult<ReplicationForecast> {
        let rules = wire::decode(&config.parameters)?.entry_point()?.get::<WorkspaceRules>()?;
        let Some(data) = &input.projection else {
            return Ok(ReplicationForecast { likely_wanted: None, reason: "projection unavailable".into() });
        };
        let entity = wire::decode(data)?.entry_point()?.get::<WorkspaceEdit>()?;
        Ok(ReplicationForecast { likely_wanted: Some(entity.component == rules.component), reason: "peer component filter".into() })
    }
}
sdk::export!(policy, WorkspacePolicy, WorkspacePolicy {});
