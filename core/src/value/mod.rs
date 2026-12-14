mod ext;

pub use ankurah_core_types::{CastError, Value, ValueParseError, ValueType};
pub use ext::ValueExt;

impl From<CastError> for crate::property::PropertyAccessError {
    fn from(error: CastError) -> Self { Self::Property(error.into()) }
}
impl From<ValueParseError> for crate::property::PropertyAccessError {
    fn from(error: ValueParseError) -> Self { Self::Property(error.into()) }
}
