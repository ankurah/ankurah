use super::Component;
use crate::property::Ref;

/// A model exported to JavaScript with a concrete reference wrapper.
pub trait WasmComponent: Component {
    type RefWrapper: From<Ref<Self>> + Into<Ref<Self>>;
}
