use std::collections::{BTreeMap, BTreeSet};

use ankql::ast::{Parsed, Predicate};
use ankurah::core::component::View;
use ankurah::proto::{ComponentId, EntityId};
use ankurah::signals::{Get, Subscribe, SubscriptionGuard};
use ankurah::{BaseComponent, Context, LiveQuery};

use crate::model::*;

/// Every stored policy record, keyed by entity ID.
#[derive(Default)]
pub(crate) struct PolicyGraph {
    pub roles: BTreeMap<EntityId, Role>,
    pub privileges: BTreeMap<EntityId, Privilege>,
    pub grants: BTreeMap<EntityId, RolePrivilege>,
    pub models: BTreeMap<EntityId, ModelPolicy>,
    pub properties: BTreeMap<EntityId, PolicyProperty>,
    pub scopes: BTreeMap<EntityId, PolicyScope>,
    pub resolved_scopes: BTreeMap<EntityId, ResolvedPolicyScope>,
    pub parameters: BTreeMap<EntityId, ClaimParameter>,
    pub keys: BTreeMap<EntityId, JwtVerificationKey>,
}

impl PolicyGraph {
    /// Fetch every policy record.
    pub async fn fetch(context: &Context) -> anyhow::Result<Self> {
        let args = || Predicate::<Parsed>::True;
        Ok(Self {
            roles: decode(context.fetch::<Role>(args()).await?)?,
            privileges: decode(context.fetch::<Privilege>(args()).await?)?,
            grants: decode(context.fetch::<RolePrivilege>(args()).await?)?,
            models: decode(context.fetch::<ModelPolicy>(args()).await?)?,
            properties: decode(context.fetch::<PolicyProperty>(args()).await?)?,
            scopes: decode(context.fetch::<PolicyScope>(args()).await?)?,
            resolved_scopes: decode(context.fetch::<ResolvedPolicyScope>(args()).await?)?,
            parameters: decode(context.fetch::<ClaimParameter>(args()).await?)?,
            keys: decode(context.fetch::<JwtVerificationKey>(args()).await?)?,
        })
    }
}

/// One livequery per policy model; `snapshot` combines their current results into a `PolicyGraph`.
pub(crate) struct PolicyQueries {
    roles: LiveQuery<RoleView>,
    privileges: LiveQuery<PrivilegeView>,
    grants: LiveQuery<RolePrivilegeView>,
    models: LiveQuery<ModelPolicyView>,
    properties: LiveQuery<PolicyPropertyView>,
    scopes: LiveQuery<PolicyScopeView>,
    resolved_scopes: LiveQuery<ResolvedPolicyScopeView>,
    parameters: LiveQuery<ClaimParameterView>,
    keys: LiveQuery<JwtVerificationKeyView>,
}

impl PolicyQueries {
    pub fn new(context: &Context) -> anyhow::Result<Self> {
        Ok(Self {
            roles: context.query::<Role>("true")?,
            privileges: context.query::<Privilege>("true")?,
            grants: context.query::<RolePrivilege>("true")?,
            models: context.query::<ModelPolicy>("true")?,
            properties: context.query::<PolicyProperty>("true")?,
            scopes: context.query::<PolicyScope>("true")?,
            resolved_scopes: context.query::<ResolvedPolicyScope>("true")?,
            parameters: context.query::<ClaimParameter>("true")?,
            keys: context.query::<JwtVerificationKey>("true")?,
        })
    }

    pub async fn wait_initialized(&self) -> anyhow::Result<()> {
        futures::try_join!(
            self.roles.wait_initialized(),
            self.privileges.wait_initialized(),
            self.grants.wait_initialized(),
            self.models.wait_initialized(),
            self.properties.wait_initialized(),
            self.scopes.wait_initialized(),
            self.resolved_scopes.wait_initialized(),
            self.parameters.wait_initialized(),
            self.keys.wait_initialized(),
        )?;
        Ok(())
    }

    pub fn snapshot(&self) -> anyhow::Result<PolicyGraph> {
        Ok(PolicyGraph {
            roles: decode(self.roles.get())?,
            privileges: decode(self.privileges.get())?,
            grants: decode(self.grants.get())?,
            models: decode(self.models.get())?,
            properties: decode(self.properties.get())?,
            scopes: decode(self.scopes.get())?,
            resolved_scopes: decode(self.resolved_scopes.get())?,
            parameters: decode(self.parameters.get())?,
            keys: decode(self.keys.get())?,
        })
    }

    pub fn subscribe(&self, changed: impl Fn() + Clone + Send + Sync + 'static) -> Vec<SubscriptionGuard> {
        vec![
            self.roles.subscribe({
                let changed = changed.clone();
                move |_| changed()
            }),
            self.privileges.subscribe({
                let changed = changed.clone();
                move |_| changed()
            }),
            self.grants.subscribe({
                let changed = changed.clone();
                move |_| changed()
            }),
            self.models.subscribe({
                let changed = changed.clone();
                move |_| changed()
            }),
            self.properties.subscribe({
                let changed = changed.clone();
                move |_| changed()
            }),
            self.scopes.subscribe({
                let changed = changed.clone();
                move |_| changed()
            }),
            self.resolved_scopes.subscribe({
                let changed = changed.clone();
                move |_| changed()
            }),
            self.parameters.subscribe({
                let changed = changed.clone();
                move |_| changed()
            }),
            self.keys.subscribe(move |_| changed()),
        ]
    }
}

fn decode<V: View>(views: Vec<V>) -> anyhow::Result<BTreeMap<EntityId, V::Model>> {
    views.into_iter().map(|view| Ok((view.id(), view.to_model()?))).collect()
}

/// Policy queries must be able to install their own components before policy is available.
pub(crate) fn policy_models() -> BTreeSet<ComponentId> {
    [
        Role::descriptor().id(),
        Privilege::descriptor().id(),
        RolePrivilege::descriptor().id(),
        ModelPolicy::descriptor().id(),
        PolicyProperty::descriptor().id(),
        ResolvedPolicyScope::descriptor().id(),
        PolicyScope::descriptor().id(),
        ClaimParameter::descriptor().id(),
        JwtVerificationKey::descriptor().id(),
    ]
    .into_iter()
    .collect()
}
