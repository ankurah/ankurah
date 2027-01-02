//! A policy whose restricted contexts may neither write nor read one hidden entity.
// Each test file uses part of this fixture.
#![allow(dead_code)]
use ankurah::core::{entity::Entity, node::ContextData, node::NodeInner, storage::StorageEngine, util::Iterable};
use ankurah::error::ValidationError;
use ankurah::policy::{AccessDenied, FetchAuthorization, PolicyAgent};
use ankurah::{proto, EntityId, Node};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub enum Access {
    Full,
    Restricted,
}
impl ContextData for Access {}

#[derive(Clone, Default)]
pub struct AccessAgent {
    hidden: Arc<Mutex<Option<EntityId>>>,
    revoke_after_read: Arc<Mutex<Option<EntityId>>>,
    whole_list: bool,
    deny_history: bool,
    deny_fetch: Arc<std::sync::atomic::AtomicBool>,
    fetch_lengths: Arc<Mutex<Vec<usize>>>,
}

impl AccessAgent {
    pub fn deny_fetch(&self, deny: bool) { self.deny_fetch.store(deny, std::sync::atomic::Ordering::Relaxed); }
    pub fn state_only() -> Self { Self { deny_history: true, ..Self::default() } }
    pub fn whole_list() -> Self { Self { whole_list: true, ..Self::default() } }
    pub fn fetch_lengths(&self) -> Vec<usize> { self.fetch_lengths.lock().unwrap().clone() }
    fn record_fetch(&self, request: &proto::NodeRequest) {
        if let proto::NodeRequestBody::Fetch { known_matches, .. } = &request.body {
            self.fetch_lengths.lock().unwrap().push(known_matches.len());
        }
    }

    /// Grant one more restricted read so delivery must recheck the reactor's decision.
    pub fn revoke_after_read(&self, id: EntityId) { *self.revoke_after_read.lock().unwrap() = Some(id); }

    /// Hide `id` from restricted contexts.
    pub fn hide(&self, id: EntityId) { *self.hidden.lock().unwrap() = Some(id); }
}

fn restricted<C: Iterable<Access>>(data: &C) -> bool { data.iterable().any(|access| *access == Access::Restricted) }

#[async_trait::async_trait]
impl PolicyAgent for AccessAgent {
    fn fetch_authorization(&self) -> FetchAuthorization {
        if self.whole_list {
            FetchAuthorization::Complete
        } else {
            FetchAuthorization::Selection
        }
    }

    type ContextData = Access;

    fn sign_request<SE: StorageEngine, C>(
        &self,
        _: &NodeInner<SE, Self>,
        data: &C,
        request: &proto::NodeRequest,
    ) -> Result<Vec<proto::AuthData>, AccessDenied>
    where
        C: Iterable<Access>,
    {
        self.record_fetch(request);
        Ok(data.iterable().map(|access| proto::AuthData(vec![u8::from(*access == Access::Restricted)])).collect())
    }

    async fn check_request<SE: StorageEngine, A>(
        &self,
        _: &Node<SE, Self>,
        auth: &A,
        request: &proto::NodeRequest,
    ) -> Result<Vec<Access>, ValidationError>
    where
        A: Iterable<proto::AuthData> + Send + Sync,
    {
        self.record_fetch(request);
        if matches!(request.body, proto::NodeRequestBody::Fetch { .. }) && self.deny_fetch.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(ValidationError::ValidationFailed("fetch refused".into()));
        }
        Ok(auth.iterable().map(|token| if token.0 == [1] { Access::Restricted } else { Access::Full }).collect())
    }

    fn check_write_event<SE: StorageEngine>(
        &self,
        _: &Node<SE, Self>,
        _: &Access,
        _: &Entity,
        _: &Entity,
        _: &proto::Event,
    ) -> Result<Option<proto::Attestation>, AccessDenied> {
        Ok(None)
    }

    fn validate_received_event<SE: StorageEngine>(
        &self,
        _: &Node<SE, Self>,
        _: &EntityId,
        _: &proto::Attested<proto::Event>,
    ) -> Result<(), AccessDenied> {
        Ok(())
    }

    fn attest_state<SE: StorageEngine>(&self, _: &Node<SE, Self>, _: &proto::EntityState) -> Option<proto::Attestation> { None }

    fn validate_received_state<SE: StorageEngine>(
        &self,
        _: &Node<SE, Self>,
        _: &EntityId,
        _: &proto::Attested<proto::EntityState>,
    ) -> Result<(), AccessDenied> {
        Ok(())
    }

    fn query_predicate<C>(&self, _: &C) -> Result<ankql::ast::Predicate<ankql::ast::Resolved>, AccessDenied>
    where C: Iterable<Access> {
        Ok(ankql::ast::Predicate::True)
    }

    fn check_reads<C>(&self, data: &C, states: &[(&EntityId, &proto::State)]) -> HashMap<EntityId, AccessDenied>
    where C: Iterable<Access> {
        let hidden = *self.hidden.lock().unwrap();
        if restricted(data) {
            let mut revoke = self.revoke_after_read.lock().unwrap();
            if let Some(id) = *revoke {
                if states.iter().any(|(row, _)| **row == id) {
                    self.hide(id);
                    *revoke = None;
                }
            }
        }
        states
            .iter()
            .filter(|(id, _)| restricted(data) && Some(**id) == hidden)
            .map(|(id, _)| (**id, AccessDenied::ByPolicy("hidden from restricted contexts")))
            .collect()
    }

    fn check_read_event<C: Iterable<Access>>(&self, data: &C, _: &proto::Attested<proto::Event>) -> Result<(), AccessDenied> {
        if self.deny_history && restricted(data) {
            return Err(AccessDenied::ByPolicy("state only"));
        }
        Ok(())
    }

    fn check_write(&self, data: &Access, _: &Entity, _: Option<&proto::Event>) -> Result<(), AccessDenied> {
        match data {
            Access::Full => Ok(()),
            Access::Restricted => Err(AccessDenied::ByPolicy("restricted contexts are read-only")),
        }
    }

    fn validate_causal_assertion<SE: StorageEngine>(
        &self,
        _: &Node<SE, Self>,
        _: &EntityId,
        _: &proto::CausalAssertion,
    ) -> Result<(), AccessDenied> {
        Ok(())
    }
}
