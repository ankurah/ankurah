//! Typed invocation with explicit, independently revocable method grants.
use crate::{
    id,
    runtime::{
        host::{Binding, Caller, Installation, Registry, Selection},
        package::Release,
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
        let bytes = crate::write(ep.key, input.clone())?;
        let reply = ep.registry.invoke(self.slot, ep.binding, &bytes, deadline)?;
        let output = crate::read::<I::Output>(&reply)?;
        input.check_output(&output)?;
        Ok(output)
    }
}

impl<I: Operation> Granted<'_, '_, I> {
    /// Run a fresh guest future with a host-chosen service table. Dropping
    /// this future cancels the guest and drops the service table.
    pub async fn call_async(
        &self,
        input: I,
        services: impl crate::runtime::host::TaskServices,
        max_calls: usize,
    ) -> ExtensionResult<I::Output> {
        let ep = self.endpoint;
        input.check_input(&ep.config)?;
        let bytes = crate::write(ep.key, input.clone())?;
        let reply = ep.registry.invoke_task(self.slot, ep.binding, bytes, services, max_calls).await?;
        let output = crate::read::<I::Output>(&reply)?;
        input.check_output(&output)?;
        Ok(output)
    }

    /// Require exactly one successful service call. The callback returns
    /// (guest reply, retained host value). The latter may own a query or
    /// credential. Neither it nor a typed host error crosses into the guest.
    pub async fn call_with<A, O, T, E, F>(
        &self,
        input: I,
        service: crate::tasks::Service<A, O>,
        operation: impl FnOnce(A) -> F + Send,
    ) -> Result<(I::Output, T), E>
    where
        A: ankurah::BaseComponent + Send,
        O: ankurah::BaseComponent + Send,
        T: Send,
        E: From<crate::Error> + Send,
        F: std::future::Future<Output = Result<(O, T), E>> + Send,
    {
        let mut retained = None;
        let out = &mut retained;
        let grant = service.once(self.endpoint.key, move |args| async move {
            match operation(args).await {
                Ok((value, local)) => {
                    *out = Some(Ok(local));
                    Ok(value)
                }
                Err(error) => {
                    *out = Some(Err(error));
                    Err(crate::Error::Denied)
                }
            }
        });
        let answer = self.call_async(input, grant, 1).await;
        let local = match retained {
            Some(result) => result?,
            None => return Err(answer.err().unwrap_or(crate::Error::Denied).into()),
        };
        Ok((answer?, local))
    }
}
