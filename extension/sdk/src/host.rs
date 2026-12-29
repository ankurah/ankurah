//! Typed invocation with explicit, independently revocable method grants.
use crate::{
    id,
    runtime::{
        host::{Binding, Caller, Installation, Registry, Selection},
        package::Release,
        wire,
    },
    Configuration, ExtensionResult, Operation,
};
use ankurah::{stream::SigningKey, EntityId};
use std::time::Instant;

pub struct Target {
    pub installation: Installation,
    pub instance: EntityId,
    pub scope: EntityId,
    pub pin: Option<Release>,
}

pub struct Endpoint<'a, I: Operation> {
    registry: &'a Registry,
    key: &'a SigningKey,
    binding: Binding,
    config: I::Config,
}

impl<'a, I: Operation> Endpoint<'a, I> {
    /// Bind a single method without instantiating the rest of a type.
    pub fn bind(registry: &'a Registry, target: &Target, key: &'a SigningKey, config: &I::Config) -> ExtensionResult<Self> {
        let binding = registry.bind(
            target.installation,
            Selection {
                kind: id::<I::Kind>(),
                expected: &I::verb()?,
                instance: Some(target.instance),
                scope: target.scope,
                pin: target.pin,
                config: config.encode(key)?,
            },
        )?;
        Ok(Self { registry, key, binding, config: config.clone() })
    }
    pub fn binding(&self) -> Binding { self.binding }
    /// A slot is local to this registry. Reusing it replaces the previous edge.
    pub fn grant(&self, slot: u32) -> ExtensionResult<Granted<'_, 'a, I>> {
        self.registry.grant(Caller::Host, slot, self.binding)?;
        Ok(Granted { endpoint: self, slot })
    }
}
impl<I: Operation> Drop for Endpoint<'_, I> {
    fn drop(&mut self) { self.registry.unbind(self.binding); }
}

pub struct Granted<'e, 'r, I: Operation> {
    endpoint: &'e Endpoint<'r, I>,
    slot: u32,
}
impl<I: Operation> Granted<'_, '_, I> {
    pub fn call(&self, input: I, deadline: Instant) -> ExtensionResult<I::Output> {
        let ep = self.endpoint;
        input.check_input(&ep.config)?;
        let bytes = wire::encode(ep.key, (input.clone(),))?;
        let reply = ep.registry.invoke(self.slot, ep.binding, &bytes, deadline)?;
        let output = wire::decode(&reply)?.entry_point()?.get::<I::Output>()?;
        input.check_output(&output)?;
        Ok(output)
    }
}
