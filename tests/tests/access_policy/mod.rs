//! A policy whose restricted contexts may neither write nor read one hidden entity.
// Each test file uses part of this fixture.
#![allow(dead_code)]
use ankurah::core::{entity::Entity, node::ContextData, node::NodeInner, storage::StorageEngine, util::Iterable};
use ankurah::error::ValidationError;
use ankurah::policy::{AccessDenied, PolicyAgent};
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
pub struct AccessAgent(Arc<Mutex<Option<EntityId>>>);

impl AccessAgent {
    /// Hide `id` from restricted contexts.
    pub fn hide(&self, id: EntityId) { *self.0.lock().unwrap() = Some(id); }
}

fn restricted<C: Iterable<Access>>(data: &C) -> bool { data.iterable().any(|access| *access == Access::Restricted) }

#[async_trait::async_trait]
impl PolicyAgent for AccessAgent {
    type ContextData = Access;

    fn sign_request<SE: StorageEngine, C>(
        &self,
        _: &NodeInner<SE, Self>,
        data: &C,
        _: &proto::NodeRequest,
    ) -> Result<Vec<proto::AuthData>, AccessDenied>
    where
        C: Iterable<Access>,
    {
        Ok(data.iterable().map(|access| proto::AuthData(vec![u8::from(*access == Access::Restricted)])).collect())
    }

    async fn check_request<SE: StorageEngine, A>(
        &self,
        _: &Node<SE, Self>,
        auth: &A,
        _: &proto::NodeRequest,
    ) -> Result<Vec<Access>, ValidationError>
    where
        A: Iterable<proto::AuthData> + Send + Sync,
    {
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
        let hidden = *self.0.lock().unwrap();
        states
            .iter()
            .filter(|(id, _)| restricted(data) && Some(**id) == hidden)
            .map(|(id, _)| (**id, AccessDenied::ByPolicy("hidden from restricted contexts")))
            .collect()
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
