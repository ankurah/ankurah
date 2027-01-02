//! Portable property conversions, independent of nodes and transaction backends.

use crate::{CastError, EntityId, LocalReferenceError, Ref, RefTarget, Value};

/// A conversion failure; database lookup and transaction failures belong to Core.
#[derive(Debug, thiserror::Error)]
#[cfg_attr(feature = "uniffi", derive(uniffi::Error))]
#[cfg_attr(feature = "uniffi", uniffi(flat_error))]
pub enum PropertyError {
    /// A required value is absent.
    #[error("property is missing")]
    Missing,
    /// A custom property could not produce its representation.
    #[error("serialization error: {0}")]
    SerializeError(Box<dyn std::error::Error + Send + Sync>),
    /// A custom property could not read its representation.
    #[error("deserialization error: {0}")]
    DeserializeError(Box<dyn std::error::Error + Send + Sync>),
    /// The stored variant does not match the property's type.
    #[error("invalid variant `{given}` for `{ty}`")]
    InvalidVariant {
        /// The received value.
        given: Value,
        /// The expected Rust type.
        ty: String,
    },
    /// The representation fails the property's value constraints.
    #[error("invalid value `{value}` for `{ty}`")]
    InvalidValue {
        /// The rejected representation.
        value: String,
        /// The expected type or constraint.
        ty: String,
    },
    /// A value could not be converted between persistent types.
    #[error("cast error: {0}")]
    CastError(#[from] CastError),
    /// A graph-local reference was used without a graph-aware destination.
    #[error(transparent)]
    LocalReference(#[from] LocalReferenceError),
}

impl PartialEq for PropertyError {
    fn eq(&self, other: &Self) -> bool { self.to_string() == other.to_string() }
}
impl From<PropertyError> for std::fmt::Error {
    fn from(_: PropertyError) -> Self { Self }
}
impl From<serde_json::Error> for PropertyError {
    fn from(error: serde_json::Error) -> Self { Self::SerializeError(Box::new(error)) }
}
#[cfg(feature = "wasm")]
impl From<PropertyError> for wasm_bindgen::JsValue {
    fn from(error: PropertyError) -> Self { Self::from_str(&error.to_string()) }
}

/// A field value shared by persistent components and detached representations.
pub trait Property: Sized {
    /// The logical property type recorded by the catalog.
    const VALUE_TYPE: &'static str;
    /// Encode the field for storage or transport.
    #[allow(clippy::wrong_self_convention)] // Preserve the existing borrowed conversion contract.
    fn into_value(&self) -> Result<Option<Value>, PropertyError>;
    /// Transfer a field from a consumed component. This may leave the field
    /// empty, as it does for strings and byte vectors.
    fn take_value(&mut self) -> Result<Option<Value>, PropertyError> { self.into_value() }
    /// Decode a stored or transported field.
    fn from_value(value: Option<Value>) -> Result<Self, PropertyError>;
}

impl<T: Property> Property for Option<T> {
    const VALUE_TYPE: &'static str = T::VALUE_TYPE;
    fn into_value(&self) -> Result<Option<Value>, PropertyError> {
        match self {
            Some(value) => value.into_value(),
            None => Ok(None),
        }
    }
    fn take_value(&mut self) -> Result<Option<Value>, PropertyError> {
        match self {
            Some(value) => value.take_value(),
            None => Ok(None),
        }
    }
    fn from_value(value: Option<Value>) -> Result<Self, PropertyError> {
        match T::from_value(value) {
            Ok(value) => Ok(Some(value)),
            Err(PropertyError::Missing) => Ok(None),
            Err(error) => Err(error),
        }
    }
}

macro_rules! impl_property {
    ($ty:ty => $variant:ident, $value_type:literal $(, $take:ident)?) => {
        impl Property for $ty {
            const VALUE_TYPE: &'static str = $value_type;
            fn into_value(&self) -> Result<Option<Value>, PropertyError> { Ok(Some(Value::$variant(self.clone()))) }
            $(fn $take(&mut self) -> Result<Option<Value>, PropertyError> { Ok(Some(Value::$variant(std::mem::take(self)))) })?
            fn from_value(value: Option<Value>) -> Result<Self, PropertyError> {
                match value {
                    Some(Value::$variant(value)) => Ok(value),
                    Some(given) => Err(PropertyError::InvalidVariant { given, ty: stringify!($ty).into() }),
                    None => Err(PropertyError::Missing),
                }
            }
        }
    };
}
impl_property!(String => String, "string", take_value);
impl_property!(i16 => I16, "i16");
impl_property!(i32 => I32, "i32");
impl_property!(i64 => I64, "i64");
impl_property!(f64 => F64, "f64");
impl_property!(bool => Bool, "bool");
impl_property!(EntityId => Ref, "entityid");
impl_property!(Vec<u8> => Binary, "binary", take_value);

impl<'a> Property for std::borrow::Cow<'a, str> {
    const VALUE_TYPE: &'static str = "string";
    fn into_value(&self) -> Result<Option<Value>, PropertyError> { Ok(Some(Value::String(self.to_string()))) }
    fn take_value(&mut self) -> Result<Option<Value>, PropertyError> { Ok(Some(Value::String(std::mem::take(self).into_owned()))) }
    fn from_value(value: Option<Value>) -> Result<Self, PropertyError> { String::from_value(value).map(Self::Owned) }
}

impl<T> Property for Ref<T> {
    const VALUE_TYPE: &'static str = "entityid";
    fn into_value(&self) -> Result<Option<Value>, PropertyError> { Ok(Some(self.target().into())) }
    fn from_value(value: Option<Value>) -> Result<Self, PropertyError> {
        let target = match value.ok_or(PropertyError::Missing)? {
            Value::String(text) => {
                text.parse().map_err(|error| PropertyError::InvalidValue { value: text, ty: format!("Ref ({error})") })?
            }
            value => RefTarget::try_from(value).map_err(|given| PropertyError::InvalidVariant { given, ty: "Ref".into() })?,
        };
        Ok(Self::from_target(target))
    }
}

impl From<crate::ValueParseError> for PropertyError {
    fn from(error: crate::ValueParseError) -> Self {
        match error {
            crate::ValueParseError::Json(error) => Self::SerializeError(Box::new(error)),
            crate::ValueParseError::InvalidVariant { given, ty } => Self::InvalidVariant { given, ty },
            crate::ValueParseError::InvalidValue { value, ty } => Self::InvalidValue { value, ty },
        }
    }
}

#[cfg(test)]
mod reference_compatibility_tests {
    use super::*;

    // Dummy model for testing
    struct TestComponent;

    #[test]
    fn test_ref_roundtrip() {
        let id = EntityId::random();
        let r: Ref<TestComponent> = Ref::new(id);
        let value = r.into_value().unwrap().unwrap();
        assert_eq!(value, Value::Ref(id));
        assert_eq!(id.into_value().unwrap(), Some(value.clone()));
        assert_eq!(EntityId::from_value(Some(value.clone())).unwrap(), id);

        let recovered: Ref<TestComponent> = Ref::from_value(Some(value)).unwrap();
        assert_eq!(recovered.id(), Ok(id));
    }

    #[test]
    fn test_ref_from_entity_id() {
        let id = EntityId::random();
        let r: Ref<TestComponent> = id.into();
        assert_eq!(r.id(), Ok(id));
    }

    #[test]
    fn test_ref_into_entity_id() {
        let id = EntityId::random();
        let r: Ref<TestComponent> = Ref::new(id);
        let recovered: EntityId = r.try_into().unwrap();
        assert_eq!(recovered, id);
    }

    #[test]
    fn test_ref_missing() {
        let result: Result<Ref<TestComponent>, _> = Ref::from_value(None);
        assert!(matches!(result, Err(PropertyError::Missing)));
    }

    #[test]
    fn test_ref_invalid_string() {
        // Invalid base64 string should return InvalidValue (backwards compat path tries to parse)
        let result: Result<Ref<TestComponent>, _> = Ref::from_value(Some(Value::String("not an id".to_string())));
        assert!(matches!(result, Err(PropertyError::InvalidValue { .. })));
    }

    #[test]
    fn test_ref_invalid_variant() {
        // Completely wrong type should return InvalidVariant
        let result: Result<Ref<TestComponent>, _> = Ref::from_value(Some(Value::I64(42)));
        assert!(matches!(result, Err(PropertyError::InvalidVariant { .. })));
    }
}
