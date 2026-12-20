mod active;
pub mod backend;
pub mod traits;
pub mod value;

pub use active::{ActiveProperty, ActiveValueFactory, ActiveValueRegistry, ActiveValues, BuiltinActiveValue};
pub use traits::{ActiveType, FromLocalTrxEntity, InitializeWith, PropertyAccessError};
pub use value::{Json, LWWValue, Ref, YrsStringMut};

use crate::value::Value;

pub use ankurah_core_types::{Property, PropertyError};
pub use ankurah_proto::PropertyId;

#[cfg(test)]
mod tests {
    use super::backend::{LWWBackend, PropertyBackend, YrsBackend};
    use super::value::{LWWMut, YrsStringMut};
    use super::ActiveType;

    /// The active types' declared backend names must match the names those
    /// backends register at runtime; a mismatch would compile descriptors
    /// naming a backend the registry cannot construct.
    #[test]
    fn active_type_backend_names_match_the_registry() {
        assert_eq!(<LWWMut<String> as ActiveType>::BACKEND, LWWBackend::property_backend_name());
        assert_eq!(<YrsStringMut<String> as ActiveType>::BACKEND, YrsBackend::property_backend_name());
    }
}
