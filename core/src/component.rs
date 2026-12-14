mod component_views;
mod components;
pub mod tsify;
#[cfg(feature = "wasm")]
pub mod wasm;

pub use component_views::ComponentViews;
pub use components::Components;

use std::sync::Arc;

use ankurah_proto::{ComponentId, EntityId, State};

use crate::entity::{Entity, EntityAndContext, LocalTrxEntity};
use crate::error::{MutationError, RetrievalError, StateError};
use crate::transaction::Transaction;

use crate::property::PropertyAccessError;

use anyhow::Result;

#[cfg(feature = "wasm")]
use js_sys;
#[cfg(feature = "wasm")]
use wasm_bindgen;

/// A Rust struct whose fields represent one component of an entity.
/// Its descriptor binds the struct and its fields to catalog model and property identities.
pub trait Component: ankurah_core_types::BaseComponent {
    type View: View<Component = Self>;
    type Mutable: Mutable;

    /// Materialize this component from an entity without requiring a context.
    /// References remain unresolved. Ephemeral fields start with their default values.
    fn from_entity(entity: &Entity) -> Result<Self, RetrievalError>;

    /// Check every field and return the writes to apply after all components have prepared.
    #[doc(hidden)]
    fn prepare_fields(
        &self,
        epoch: crate::schema::NodeEpoch,
    ) -> Result<impl FnOnce(&LocalTrxEntity) -> Result<(), PropertyAccessError>, PropertyAccessError>;

    /// Stage membership in `model_id` and the initial field values using this epoch's property bindings.
    /// The first id demand or commit preparation freezes these into the genesis event.
    #[doc(hidden)]
    fn initialize_new_entity(
        &self,
        entity: &LocalTrxEntity,
        component_id: ComponentId,
        epoch: crate::schema::NodeEpoch,
    ) -> Result<(), PropertyAccessError> {
        self.prepare_fields(epoch)?(entity)?;
        entity.add_membership(component_id)
    }
}

/// A model exported through UniFFI, whose generated Ref object carries a `Ref` to it across the
/// bindings; the derive names that object through this trait wherever a model holds such a `Ref`.
#[cfg(feature = "uniffi")]
pub trait UniffiComponent: Component {
    type RefObject: Clone + From<crate::property::Ref<Self>> + Into<crate::property::Ref<Self>>;
}

/// A read-only view of an entity with typed accessors. Generated views retain
/// the originating context and keep its node alive for reference traversal.
pub trait View {
    type Component: Component;
    type Mutable: Mutable;
    fn id(&self) -> EntityId { self.entity().id() }

    fn entity(&self) -> &Entity;
    /// Construct a view from an entity and its context. Use `entity.cast(&ctx)` to start from a bare entity.
    fn from_entity(entity: EntityAndContext) -> Result<Self, RetrievalError>
    where Self: Sized;
    /// Materialize the current field values, including this view's ephemeral fields.
    fn to_component(&self) -> Result<Self::Component, PropertyAccessError>;
}

/// A mutable component borrowed from a transaction.
pub struct MutableBorrow<'rec, T: Mutable> {
    mutable: T,
    transaction: &'rec Transaction,
}

impl<T: Mutable + std::fmt::Debug> std::fmt::Debug for MutableBorrow<'_, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { self.mutable.fmt(f) }
}

impl<'rec, T: Mutable> MutableBorrow<'rec, T> {
    pub(crate) fn new(transaction: &'rec Transaction, entity: LocalTrxEntity) -> Result<Self, RetrievalError> {
        let mutable = T::new(EntityAndContext::new(entity, transaction.context()))?;
        Ok(Self { mutable, transaction })
    }

    /// Add one component or a tuple of components to this entity.
    /// A single component returns one mutable borrow. A tuple returns one borrow
    /// per component, in order. A component cannot be added twice, and initial
    /// values cannot overlap each other or overwrite an existing value.
    pub async fn add_components<C: Components>(&self, components: C) -> Result<C::Mutables<'rec>, MutationError> {
        self.transaction.add_components(self.mutable.entity(), &components).await?;
        Ok(C::mutables(self.transaction, self.mutable.entity())?)
    }

    /// Extract the core mutable (for WASM usage)
    pub fn into_core(self) -> T { self.mutable }
}

impl<'rec, T: Mutable> std::ops::Deref for MutableBorrow<'rec, T> {
    type Target = T;
    fn deref(&self) -> &Self::Target { &self.mutable }
}

impl<'rec, T: Mutable> std::ops::DerefMut for MutableBorrow<'rec, T> {
    fn deref_mut(&mut self) -> &mut Self::Target { &mut self.mutable }
}

/// A mutable component instance for an Entity with typed accessors.
/// It is associated with a transaction, and may not outlive said transaction.
pub trait Mutable {
    type Component: Component;
    type View: View;
    fn id(&self) -> EntityId { self.entity().id() }

    fn entity(&self) -> &LocalTrxEntity;
    fn new(entity: EntityAndContext<LocalTrxEntity>) -> Result<Self, RetrievalError>
    where Self: Sized;

    fn state(&self) -> Result<State, StateError> { self.entity().to_state() }

    /// Fails with `TransactionClosed` once a creation's transaction rolls back.
    fn read(&self) -> Result<Self::View, RetrievalError>;
}

// Add field and component names to errors from generated WASM accessors.
#[doc(hidden)]
#[cfg(feature = "wasm")]
pub fn wasm_prop<T>(
    result: Result<T, PropertyAccessError>,
    property: &'static str,
    model: &'static str,
) -> Result<T, wasm_bindgen::JsValue> {
    result.map_err(|err| match err {
        PropertyAccessError::Property(ankurah_core_types::PropertyError::Missing) => {
            wasm_bindgen::JsValue::from_str(&format!("property '{}' is missing in model '{}'", property, model))
        }
        _ => wasm_bindgen::JsValue::from_str(&err.to_string()),
    })
}

// Helper function for Subscribe implementations in generated Views
// don't document this
#[doc(hidden)]
pub fn view_subscribe<V, F>(view: &V, listener: F) -> ankurah_signals::SubscriptionGuard
where
    V: ankurah_signals::Signal + View + Clone + Send + Sync + 'static,
    F: ankurah_signals::subscribe::IntoSubscribeListener<V>,
{
    let listener = listener.into_subscribe_listener();
    let view_clone = view.clone();
    let subscription = view.listen(Arc::new(move |_| {
        // Call the listener with the current view when the broadcast fires
        listener(view_clone.clone());
    }));
    ankurah_signals::SubscriptionGuard::new(subscription)
}

#[doc(hidden)]
pub fn view_subscribe_no_clone<V, F>(view: &V, listener: F) -> ankurah_signals::SubscriptionGuard
where
    V: ankurah_signals::Signal + View + Send + Sync + 'static,
    F: ankurah_signals::subscribe::IntoSubscribeListener<()>,
{
    let listener = listener.into_subscribe_listener();
    let subscription = view.listen(Arc::new(move |_| {
        listener(());
    }));
    ankurah_signals::SubscriptionGuard::new(subscription)
}

/// Extract the same target from a generated reference, a view, an ID or a string.
/// A slot-backed wrapper can supply its target even though its ID getter throws.
#[doc(hidden)]
#[cfg(feature = "wasm")]
pub fn js_ref_target(value: &wasm_bindgen::JsValue) -> Result<ankurah_core_types::RefTarget, wasm_bindgen::JsValue> {
    use ankurah_core_types::RefTarget;
    use wasm_bindgen::JsValue;

    if let Some(text) = value.as_string() {
        return text.parse::<RefTarget>().map_err(|e| JsValue::from_str(&e.to_string()));
    }
    if let Some(crate::value::Value::Ref(id)) = js_id_value(value) {
        return Ok(RefTarget::Entity(id));
    }
    if let Some(text) = js_sys::Reflect::get(value, &JsValue::from_str("refTarget"))?.as_string() {
        return text.parse::<RefTarget>().map_err(|e| JsValue::from_str(&e.to_string()));
    }
    let id = js_sys::Reflect::get(value, &JsValue::from_str("id"))?;
    match js_id_value(&id) {
        Some(crate::value::Value::Ref(id)) => Ok(RefTarget::Entity(id)),
        _ => Err(JsValue::from_str("Expected a View, Ref, EntityId or reference string")),
    }
}

#[doc(hidden)]
#[cfg(feature = "wasm")]
pub fn js_preprocess_ref_field(obj: &wasm_bindgen::JsValue, field_name: &str) -> Result<(), wasm_bindgen::JsValue> {
    use wasm_bindgen::JsValue;
    let key = JsValue::from_str(field_name);
    let value = js_sys::Reflect::get(obj, &key)?;
    if !value.is_undefined() && !value.is_null() && !value.is_string() {
        let target = js_ref_target(&value)?;
        js_sys::Reflect::set(obj, &key, &JsValue::from_str(&target.to_string()))?;
    }
    Ok(())
}

// Populate AnkQL placeholders from variadic JS substitution values, mapping
// EntityId and NodeId instances to typed literals so Ref-field comparisons
// collate consistently across fetch and live-update paths
// (https://github.com/ankurah/ankurah/issues/259), and a NodeId argument stays
// a node id. Other values use the standard JsValue conversion (string/bool/number).
#[doc(hidden)]
#[cfg(feature = "wasm")]
pub fn js_populate_predicate(
    predicate: ankql::ast::Predicate<ankql::ast::Parsed>,
    substitution_values: &wasm_bindgen::JsValue,
) -> Result<ankql::ast::Predicate<ankql::ast::Parsed>, wasm_bindgen::JsValue> {
    let args_array: js_sys::Array =
        substitution_values.clone().try_into().map_err(|_| wasm_bindgen::JsValue::from_str("Invalid arguments array"))?;

    let exprs = args_array
        .iter()
        .map(|value| match js_id_value(&value) {
            Some(id) => Ok(ankql::ast::Expr::Literal(id)),
            None => ankql::ast::Expr::try_from(value),
        })
        .collect::<Result<Vec<_>, ankql::error::ParseError>>()
        .map_err(|e| wasm_bindgen::JsValue::from_str(&e.to_string()))?;

    predicate.populate(exprs).map_err(|e| wasm_bindgen::JsValue::from_str(&e.to_string()))
}

// Recognizes a WASM EntityId or NodeId instance and returns the id it holds as a typed value. Both classes
// have a `to_base64` method, so the object's prototype tells an entity id from a node id.
#[cfg(feature = "wasm")]
fn js_id_value(value: &wasm_bindgen::JsValue) -> Option<crate::value::Value> {
    use crate::value::Value;
    use wasm_bindgen::{JsCast, JsValue};
    thread_local! {
        // One object of each class, made once per thread, gives that class's prototype.
        static PROTOTYPES: (js_sys::Object, js_sys::Object) = (
            js_sys::Object::get_prototype_of(&JsValue::from(EntityId::from_bytes([0; 32]))),
            js_sys::Object::get_prototype_of(&JsValue::from(ankurah_proto::NodeId::from_bytes([0; 32]))),
        );
    }
    if !value.is_object() {
        return None;
    }
    // Reflect catches an exception from a proxy's getPrototypeOf trap, which leaves the value unrecognized.
    let prototype = js_sys::Reflect::get_prototype_of(value).ok()?;
    let text = || {
        let to_base64 = js_sys::Reflect::get(value, &JsValue::from_str("to_base64")).ok()?;
        to_base64.dyn_ref::<js_sys::Function>()?.call0(value).ok()?.as_string()
    };
    PROTOTYPES.with(|(entity_id, node_id)| {
        if js_sys::Object::is(&prototype, entity_id) {
            EntityId::from_base64(text()?).ok().map(Value::Ref)
        } else if js_sys::Object::is(&prototype, node_id) {
            ankurah_proto::NodeId::from_base64(text()?).ok().map(Value::NodeId)
        } else {
            None
        }
    })
}

// Helper function for map implementations in generated WASM ResultSet wrappers
// don't document this
#[doc(hidden)]
#[cfg(feature = "wasm")]
pub fn js_resultset_map<V>(resultset: &crate::resultset::ResultSet<V>, callback: &js_sys::Function) -> js_sys::Array
where V: View + Clone + 'static + Into<wasm_bindgen::JsValue> {
    use ankurah_signals::Get;
    let items = resultset.get();
    let result_array = js_sys::Array::new();

    for item in items {
        let js_item = item.into();
        if let Ok(mapped_value) = callback.call1(&wasm_bindgen::JsValue::NULL, &js_item) {
            result_array.push(&mapped_value);
        }
    }

    result_array
}

// Helper function for subscribe implementations in generated WASM LiveQuery wrappers
#[doc(hidden)]
#[cfg(feature = "wasm")]
pub fn js_livequery_subscribe<V, W, F>(
    livequery: &crate::livequery::LiveQuery<V>,
    callback: js_sys::Function,
    immediate: bool,
    wrap_changeset: F,
) -> ankurah_signals::SubscriptionGuard
where
    V: View + Clone + Send + Sync + 'static,
    W: Into<wasm_bindgen::JsValue>,
    F: Fn(crate::changes::ChangeSet<V>) -> W + Send + Sync + 'static,
{
    use ankurah_signals::{Peek, Subscribe};

    // If immediate, call the callback with current state first
    if immediate {
        let current_items = livequery.peek();
        let changes = current_items.into_iter().map(|item| crate::changes::ItemChange::Add { item, events: vec![] }).collect();
        let initial_changeset = crate::changes::ChangeSet { resultset: livequery.resultset(), changes };
        let wrapped = wrap_changeset(initial_changeset);
        let _ = callback.call1(&wasm_bindgen::JsValue::NULL, &wrapped.into());
    }

    // Set up the subscription for future changes
    let callback = ::send_wrapper::SendWrapper::new(callback);
    livequery.subscribe(move |changeset: crate::changes::ChangeSet<V>| {
        let wrapped_changeset = wrap_changeset(changeset);
        let _ = callback.call1(&wasm_bindgen::JsValue::NULL, &wrapped_changeset.into());
    })
}
