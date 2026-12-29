use super::messages::*;
use crate::{bound_policy::WriteTarget, JwtClaims, JwtContext};
#[cfg(feature = "extension")]
use ankurah::BaseComponent;
use ankurah_core::{
    policy::AccessDenied,
    selection::filter::{self, Filterable},
};
use ankurah_core_types::{ComponentId, PropertyId, Value};
use ankurah_extensions::{wire, Error, Result as ExtResult};
use bincode::Options;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

// Authority is granted per invocation. These numbers are local service slots.
use ankurah_extensions::task::Service;
pub(super) const WATCH: Service<WatchPolicy, Ready> = Service::new(1);
pub(super) const FETCH: Service<FetchPolicy, PolicyRows> = Service::new(2);
pub(super) const VERIFY: Service<VerifyTokens, VerifiedPrincipals> = Service::new(3);

pub(super) use ankurah_extension_sdk::codec_key as codec;
#[cfg(feature = "extension")]
pub(super) fn send<C: BaseComponent>(value: C) -> ExtResult<Vec<u8>> { wire::encode(&codec(), (value,)) }
#[cfg(feature = "extension")]
pub(super) fn receive<C: BaseComponent>(bytes: &[u8]) -> ExtResult<C> { Ok(wire::decode(bytes)?.entry_point()?.get::<C>()?) }

/// Typed guest facade. Only the corresponding operation is granted to
/// each invocation. No raw context pointer or bearer credentials cross.
pub(super) trait JwtServices {
    async fn watch_policy(&mut self) -> ExtResult<Ready>;
    async fn fetch_policy(&mut self) -> ExtResult<crate::graph::PolicyGraph>;
    async fn verify_principals(&mut self) -> ExtResult<Vec<JwtContext>>;
}

impl JwtServices for ankurah_extension_sdk::tasks::ExtensionContext {
    async fn watch_policy(&mut self) -> ExtResult<Ready> { WATCH.call(self, &codec(), WatchPolicy {}).await }
    async fn fetch_policy(&mut self) -> ExtResult<crate::graph::PolicyGraph> {
        let rows = FETCH.call(self, &codec(), FetchPolicy {}).await?;
        unpack(&rows.records)
    }
    async fn verify_principals(&mut self) -> ExtResult<Vec<JwtContext>> {
        let verified = VERIFY.call(self, &codec(), VerifyTokens {}).await?;
        Principal::contexts(&verified.principals)
    }
}

// The minted Stream fields whose contents are nested Ankurah types (such
// as Resolved predicates) pin this bounded binary profile for this prototype.
fn options() -> impl Options {
    bincode::DefaultOptions::new().with_fixint_encoding().with_limit(wire::MAX_MESSAGE as u64).reject_trailing_bytes()
}
pub(super) fn pack<T: Serialize>(value: &T) -> ExtResult<Vec<u8>> {
    options().serialize(value).map_err(|_| Error::Message("could not encode JWT field"))
}
pub(super) fn unpack<T: DeserializeOwned>(bytes: &[u8]) -> ExtResult<T> {
    if bytes.len() > wire::MAX_MESSAGE {
        return Err(Error::Budget);
    }
    options().deserialize(bytes).map_err(|_| Error::Message("invalid JWT field"))
}

/// A missing binding remains an error in every copy of the executable rules.
pub(crate) mod scope {
    use crate::bound_predicate::BoundPredicate;
    use ankurah_core::policy::AccessDenied;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    pub fn serialize<S: Serializer>(result: &Result<BoundPredicate, AccessDenied>, s: S) -> Result<S::Ok, S::Error> {
        result.as_ref().ok().serialize(s)
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Result<BoundPredicate, AccessDenied>, D::Error> {
        Ok(Option::<BoundPredicate>::deserialize(d)?.ok_or(AccessDenied::ByPolicy("policy scope binding has not arrived")))
    }
}

/// Carries the claim values the evaluator understands. No bearer tokens,
/// privileged context variant or key material exist in the guest protocol.
#[derive(Serialize, Deserialize)]
pub(super) struct Principal {
    sub: String,
    email: String,
    name: Option<String>,
    roles: Vec<String>,
    custom: BTreeMap<String, Option<String>>,
}
impl Principal {
    #[cfg(feature = "extension")]
    pub fn project(context: &JwtContext) -> ExtResult<Option<Self>> {
        match context {
            JwtContext::NoUser => Ok(None),
            JwtContext::Root => Err(Error::Denied),
            JwtContext::User { claims, .. } => Ok(Some(Self {
                sub: claims.sub.clone(),
                email: claims.email.clone(),
                name: claims.name.clone(),
                roles: claims.roles.clone(),
                custom: claims.custom.iter().map(|(k, v)| (k.clone(), v.as_str().map(str::to_owned))).collect(),
            })),
        }
    }
    pub fn context(value: Option<Self>) -> JwtContext {
        match value {
            None => JwtContext::NoUser,
            Some(p) => JwtContext::from_claims(
                JwtClaims {
                    sub: p.sub,
                    email: p.email,
                    name: p.name,
                    roles: p.roles,
                    custom: p.custom.into_iter().map(|(k, v)| (k, v.into())).collect(),
                },
                String::new(),
            ),
        }
    }
    pub fn contexts(bytes: &[u8]) -> ExtResult<Vec<JwtContext>> {
        Ok(unpack::<Vec<Option<Self>>>(bytes)?.into_iter().map(Self::context).collect())
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct Image {
    pub models: BTreeSet<ComponentId>,
    pub fields: BTreeMap<PropertyId, Value>,
}
impl WriteTarget for Image {
    fn memberships(&self) -> BTreeSet<ComponentId> { self.models.clone() }
    fn has_membership(&self, id: &ComponentId) -> bool { self.models.contains(id) }
}
impl Filterable for Image {
    fn value(&self, property: &PropertyId) -> Option<Value> { self.fields.get(property).cloned() }
    fn is_member_of(&self, id: &ComponentId) -> Result<bool, filter::Error> { Ok(self.models.contains(id)) }
}

impl Decision {
    pub(super) fn from_result(result: Result<(), AccessDenied>) -> ExtResult<Self> {
        let mut decision = Self { allowed: result.is_ok(), model: None, reason: None };
        match result {
            Ok(()) => (),
            Err(AccessDenied::ModelDenied(id)) => decision.model = Some(pack(&id)?),
            Err(AccessDenied::ByPolicy(message)) => decision.reason = Some(message.into()),
            Err(_) => decision.reason = Some("JWT policy rejected the request".into()),
        }
        Ok(decision)
    }
}
impl SchemaRequest {
    pub(super) fn check(&self) -> Result<(), AccessDenied> {
        if self.anonymous && !self.noop {
            Err(AccessDenied::ByPolicy("Anonymous contexts cannot change the catalog"))
        } else if self.protected {
            Err(AccessDenied::ByPolicy("Only privileged contexts may change JWT policy schema"))
        } else {
            Ok(())
        }
    }
}
