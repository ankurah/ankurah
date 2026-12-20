use std::{marker::PhantomData, sync::Arc};

use crate::{
    entity::LocalTrxEntity,
    error::MutationError,
    property::{
        backend::{LWWBackend, PropertyBackend},
        ActiveProperty, ActiveType, ActiveValueFactory, FromLocalTrxEntity, InitializeWith, Json, Property, PropertyAccessError,
        PropertyError, PropertyId, Value,
    },
    value::ValueType,
    EntityId,
};

use ankurah_signals::{
    signal::{Listener, ListenerGuard},
    Signal,
};

#[derive(Clone)]
pub struct LWWMut<T: Property> {
    pub property: PropertyId,
    pub backend: Arc<LWWBackend>,
    pub entity: LocalTrxEntity,
    phantom: PhantomData<T>,
}

impl<T: Property> std::fmt::Debug for LWWMut<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LWWMut").field("property", &self.property).finish()
    }
}

impl<T: Property> LWWMut<T> {
    pub fn set(&self, value: &T) -> Result<(), PropertyAccessError> {
        self.entity.check_open()?;
        let value = value.into_value()?;
        self.backend.set(self.property.clone(), value);
        self.entity.notify_changed();
        Ok(())
    }

    pub fn get(&self) -> Result<T, PropertyAccessError> {
        let value = self.get_value();
        T::from_value(value).map_err(Into::into)
    }

    pub fn get_value(&self) -> Option<Value> { self.backend.get(&self.property) }
}

impl<T: Property> ActiveType for LWWMut<T> {
    const BACKEND: &'static str = LWWValue::BACKEND;
}

// TODO: Revisit whether Object and Binary need distinct semantics. Both carry bytes and have separate wire tags.
/// Opaque object bytes retain their object tag when edited through an entity.
#[derive(Clone, Debug, PartialEq)]
pub struct ObjectBytes(pub Vec<u8>);

impl Property for ObjectBytes {
    const VALUE_TYPE: &'static str = "object";
    fn into_value(&self) -> Result<Option<Value>, PropertyError> { Ok(Some(Value::Object(self.0.clone()))) }
    fn from_value(value: Option<Value>) -> Result<Self, PropertyError> {
        match value.ok_or(PropertyError::Missing)? {
            Value::Object(bytes) => Ok(Self(bytes)),
            given => Err(PropertyError::InvalidVariant { given, ty: Self::VALUE_TYPE.into() }),
        }
    }
}

// Keep the Rust accessor types and the catalog dispatch in a single exhaustive table.
macro_rules! lww_values {
    ($($kind:ident, $optional:ident => $ty:ty),+ $(,)?) => {
        /// Native LWW accessors selected by logical type and component declarations.
        /// Only optional variants accept `set(&None)`.
        #[derive(Clone, Debug)]
        pub enum LWWValue {
            $($kind(LWWMut<$ty>), $optional(LWWMut<Option<$ty>>)),+
        }

        impl ActiveValueFactory for LWWValue {
            fn open(property: ActiveProperty<'_>) -> Result<Self, MutationError> {
                let ty = ValueType::from_property_str(&property.definition.value_type).ok_or_else(|| property.unsupported())?;
                Ok(match (ty, property.optional) {
                    $((ValueType::$kind, false) => Self::$kind(LWWMut::from_local_entity(property.id, property.entity)?),
                      (ValueType::$kind, true) => Self::$optional(LWWMut::from_local_entity(property.id, property.entity)?)),+
                })
            }
        }
    };
}

lww_values! {
    I16, OptionalI16 => i16,
    I32, OptionalI32 => i32,
    I64, OptionalI64 => i64,
    F64, OptionalF64 => f64,
    Bool, OptionalBool => bool,
    String, OptionalString => String,
    Ref, OptionalRef => EntityId,
    Object, OptionalObject => ObjectBytes,
    Binary, OptionalBinary => Vec<u8>,
    Json, OptionalJson => Json,
}

impl ActiveType for LWWValue {
    const BACKEND: &'static str = "lww";
}

impl<T: Property> FromLocalTrxEntity for LWWMut<T> {
    fn from_local_entity(property: PropertyId, entity: &LocalTrxEntity) -> Result<Self, PropertyAccessError> {
        let backend = entity.get_backend::<LWWBackend>()?;
        Ok(Self { property, backend, entity: entity.clone(), phantom: PhantomData })
    }
}

impl<T: Property> InitializeWith<T> for LWWMut<T> {
    type Prepared = Option<Value>;
    fn prepare(value: &T) -> Result<Self::Prepared, crate::property::PropertyError> { value.into_value() }
    fn initialize_with(entity: &LocalTrxEntity, property: PropertyId, value: Self::Prepared) -> Result<(), PropertyAccessError> {
        entity.check_open()?;
        let backend = entity.get_backend::<LWWBackend>()?;
        backend.set(property, value);
        Ok(())
    }
}

impl<T: Property> ankurah_signals::Signal for LWWMut<T> {
    fn listen(&self, listener: Listener) -> ListenerGuard { self.backend.listen_field(&self.property, listener) }

    fn broadcast_id(&self) -> ankurah_signals::broadcast::BroadcastId { self.backend.field_broadcast_id(&self.property) }
}

impl<T: Property> ankurah_signals::Subscribe<T> for LWWMut<T>
where T: Clone + Send + Sync + 'static
{
    fn subscribe<F>(&self, listener: F) -> ankurah_signals::SubscriptionGuard
    where F: ankurah_signals::subscribe::IntoSubscribeListener<T> {
        let listener = listener.into_subscribe_listener();
        let lww = self.clone();
        let subscription = self.listen(Arc::new(move |_| {
            // Get current value when the broadcast fires
            if let Ok(current_value) = lww.get() {
                listener(current_value);
            }
        }));
        ankurah_signals::SubscriptionGuard::new(subscription)
    }
}

#[cfg(any(feature = "wasm", feature = "uniffi"))]
pub mod ffi {
    //! FFI wrapper types for LWW backend (WASM and UniFFI)
    use crate::property::Json;
    #[cfg(feature = "wasm")]
    use ::wasm_bindgen::prelude::*;
    use ankurah_derive::impl_provided_wrapper_types;
    impl_provided_wrapper_types!("src/property/value/lww.ron");
}
#[cfg(any(feature = "wasm", feature = "uniffi"))]
pub use ffi::*;
