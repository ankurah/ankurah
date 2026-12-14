use ankurah_proto::{ComponentId, PropertyId};

/// Read-only catalog hints for storage planning and physical names.
#[async_trait::async_trait]
pub trait CatalogResolver: Send + Sync {
    /// Return a known type without waiting for the catalog to load.
    fn property_value_type(&self, _property: &PropertyId) -> Option<ankurah_core_types::ValueType> { None }

    /// Best-effort model label; None after a bounded wait if unavailable. Engines persist their own fallback name.
    async fn get_model_label(&self, model: &ComponentId) -> Option<String>;

    /// Best-effort property label; None after a bounded wait if unavailable. Engines persist their own fallback name.
    async fn get_property_label(&self, property: &PropertyId) -> Option<String>;
}
