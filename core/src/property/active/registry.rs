//! Optional helper for [`ActiveValues`](super::ActiveValues) implementations that dispatch by backend name.

use super::ActiveProperty;
use crate::{error::MutationError, property::ActiveType};
use std::collections::HashMap;

/// One factory per backend. Use the property's logical type and optionality
/// to choose the concrete accessor. A backend with several accessors can
/// return its own enum.
pub trait ActiveValueFactory: ActiveType + Sized {
    fn open(property: ActiveProperty<'_>) -> Result<Self, MutationError>;
}

type Factory<T> = Box<dyn Fn(ActiveProperty<'_>) -> Result<T, MutationError> + Send + Sync>;

/// An optional lookup table for [`ActiveValues`](super::ActiveValues) implementations.
/// Each backend name maps to a factory that returns the application's active value type.
pub struct ActiveValueRegistry<T> {
    factories: HashMap<&'static str, Factory<T>>,
}

impl<T> ActiveValueRegistry<T> {
    /// Start without any factories.
    pub fn empty() -> Self { Self { factories: HashMap::new() } }

    /// Install or replace a backend's factory in this registry. An enum constructor
    /// such as `AppValue::Text` supplies both the factory type and its conversion.
    pub fn register<A: ActiveValueFactory>(&mut self, wrap: impl Fn(A) -> T + Send + Sync + 'static) {
        self.factories.insert(A::BACKEND, Box::new(move |property| A::open(property).map(&wrap)));
    }

    /// Invoke the factory registered for this property's backend.
    pub fn open(&self, property: ActiveProperty<'_>) -> Result<T, MutationError> {
        self.open_or_else(property, |property| Err(property.unsupported()))
    }

    /// Use the fallback only when the backend has no registered factory.
    pub fn open_or_else<'a>(
        &self,
        property: ActiveProperty<'a>,
        fallback: impl FnOnce(ActiveProperty<'a>) -> Result<T, MutationError>,
    ) -> Result<T, MutationError> {
        match self.factories.get(property.definition.backend.as_str()) {
            Some(factory) => factory(property),
            None => fallback(property),
        }
    }
}
