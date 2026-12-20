use super::{ActiveProperty, ActiveValueRegistry, ActiveValues};
use crate::{
    error::MutationError,
    property::{LWWValue, YrsStringMut},
};
use std::sync::LazyLock;

/// The accessors supported by the built-in registry.
///
/// An application can delegate to this type for backends it doesn't handle.
///
/// ```
/// # use ankurah_core::{error::MutationError, property::{ActiveProperty, ActiveValueRegistry, ActiveValues, BuiltinActiveValue, YrsStringMut}};
/// enum AppValue { BuiltIn(BuiltinActiveValue), Text(YrsStringMut<String>) }
///
/// # fn open(property: ActiveProperty<'_>) -> Result<AppValue, MutationError> {
/// let mut registry = ActiveValueRegistry::empty();
/// registry.register(AppValue::Text);
/// registry.open_or_else(property, |p| BuiltinActiveValue::open(p).map(AppValue::BuiltIn))
/// # }
/// ```
#[derive(Clone, Debug)]
pub enum BuiltinActiveValue {
    LWW(LWWValue),
    YrsString(YrsStringMut<String>),
}

impl ActiveValues for BuiltinActiveValue {
    fn open(property: ActiveProperty<'_>) -> Result<Self, MutationError> {
        static BUILTINS: LazyLock<ActiveValueRegistry<BuiltinActiveValue>> = LazyLock::new(register_builtins);
        BUILTINS.open(property)
    }
}

fn register_builtins() -> ActiveValueRegistry<BuiltinActiveValue> {
    let mut registry = ActiveValueRegistry::empty();
    registry.register(BuiltinActiveValue::LWW);
    registry.register(BuiltinActiveValue::YrsString);
    registry
}
