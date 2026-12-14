use ankurah_core_types::{Property, PropertyError, Value};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Item {
    /// The genesis clock for the system - this serves as the root of the clock tree for all entities in the system
    SysRoot,
    Collection {
        name: String,
    },
    #[serde(other)]
    Other,
}

impl Property for Item {
    const VALUE_TYPE: &'static str = "string";

    fn into_value(&self) -> Result<Option<Value>, PropertyError> {
        Ok(Some(Value::String(
            serde_json::to_string(self).map_err(|_| PropertyError::InvalidValue { value: "".to_string(), ty: "sys::Item".to_string() })?,
        )))
    }

    fn from_value(value: Option<Value>) -> Result<Self, PropertyError> {
        if let Some(Value::String(string)) = value {
            serde_json::from_str(&string).map_err(|_| PropertyError::InvalidValue { value: "".to_string(), ty: "sys::Item".to_string() })
        } else {
            Err(PropertyError::InvalidValue { value: "".to_string(), ty: "sys::Item".to_string() })
        }
    }
}
