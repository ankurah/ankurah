//! Evaluation is local to one peer and configuration revision. Only the remote
//! node can tell you what it actually accepted.
use crate::{runtime::wire, Configuration, Error, ExtensionResult};
use ankurah::{stream::SigningKey, Component, EntityId};
#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../mints/policy/policy-agent.evpack")]
pub struct PolicyAgent {}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../mints/policy/predict-edit.evpack")]
pub struct PredictEdit {}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../mints/policy/predict-replication.evpack")]
pub struct PredictReplication {}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../mints/policy/policy-context.evpack")]
pub struct PolicyContext {
    pub peer: EntityId,
    pub revision: i64,
    pub parameters: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../mints/policy/edit-proposal.evpack")]
pub struct EditProposal {
    pub peer: EntityId,
    pub revision: i64,
    pub actor: EntityId,
    pub entity: EntityId,
    pub change: Vec<u8>,
    pub evidence: Option<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../mints/policy/edit-forecast.evpack")]
pub struct EditForecast {
    pub likely_accept: Option<bool>,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../mints/policy/replication-candidate.evpack")]
pub struct ReplicationCandidate {
    pub peer: EntityId,
    pub revision: i64,
    pub entity: EntityId,
    pub projection: Option<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Component)]
#[component(no_core, no_ffi, mint = "../mints/policy/replication-forecast.evpack")]
pub struct ReplicationForecast {
    pub likely_wanted: Option<bool>,
    pub reason: String,
}

impl Configuration for PolicyContext {
    fn encode(&self, key: &SigningKey) -> ExtensionResult<Vec<u8>> { wire::encode(key, (self.clone(),)) }
    fn decode(data: &[u8]) -> ExtensionResult<Self> { Ok(wire::decode(data)?.entry_point()?.get::<Self>()?) }
}

fn edit_scope(input: &EditProposal, config: &PolicyContext) -> ExtensionResult<()> { scope(input.peer, input.revision, config) }
fn replication_scope(input: &ReplicationCandidate, config: &PolicyContext) -> ExtensionResult<()> {
    scope(input.peer, input.revision, config)
}
fn scope(peer: EntityId, revision: i64, config: &PolicyContext) -> ExtensionResult<()> {
    if config.peer != peer {
        return Err(Error::Denied);
    }
    if config.revision != revision {
        return Err(Error::Stale);
    }
    Ok(())
}

extension_type! {
    Policy, PolicyAgent, PolicyContext,
    predict_edit: PredictEdit(EditProposal) -> EditForecast, input = edit_scope;
    predict_replication: PredictReplication(ReplicationCandidate) -> ReplicationForecast, input = replication_scope;
}

/// A host choice per relationship. Never supplied by a downloaded provider.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Weight {
    Advisory,
    Required,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum LocalDecision {
    Proceed,
    Warn,
    Defer,
    Block,
}

/// A conservative default. Keep each forecast and reason for the UI. A missing,
/// failed or stale forecast contributes None. Only a local rule can require it.
pub fn decide(local_allowed: bool, results: impl IntoIterator<Item = (Weight, Option<bool>)>) -> LocalDecision {
    use LocalDecision::*;
    if !local_allowed {
        return Block;
    }
    results
        .into_iter()
        .map(|result| match result {
            (_, Some(true)) => Proceed,
            (Weight::Required, Some(false)) => Block,
            (Weight::Required, None) => Defer,
            (Weight::Advisory, _) => Warn,
        })
        .max()
        .unwrap_or(Proceed)
}
