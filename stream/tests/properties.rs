mod support;
use ankurah_core_types::{BaseComponent, ComponentStructDescriptor, Property, PropertyError, PropertyReader, PropertyWriter, Value};
use ankurah_stream::{Error, Reader, Writer};
use futures::{executor::block_on, io::Cursor};
use std::sync::OnceLock;
use support::*;

#[derive(Debug, PartialEq)]
struct Json(serde_json::Value);
impl Property for Json {
    const VALUE_TYPE: &'static str = "json";
    fn into_value(&self) -> Result<Option<Value>, PropertyError> { Ok(Some(Value::Json(self.0.clone()))) }
    fn from_value(value: Option<Value>) -> Result<Self, PropertyError> {
        match value {
            Some(Value::Json(value)) => Ok(Self(value)),
            Some(given) => Err(PropertyError::InvalidVariant { given, ty: "Json".into() }),
            None => Err(PropertyError::Missing),
        }
    }
}
#[derive(Debug, PartialEq)]
struct Document(Json);
impl BaseComponent for Document {
    fn descriptor() -> &'static ComponentStructDescriptor {
        static DESCRIPTOR: OnceLock<ComponentStructDescriptor> = OnceLock::new();
        DESCRIPTOR.get_or_init(|| descriptor("Document", 70, 71, "json", false, false))
    }
    fn write_properties(&self, writer: &mut dyn PropertyWriter) -> Result<(), PropertyError> {
        writer.write(&Self::descriptor().properties[0], self.0.into_value()?)
    }
    fn read_properties(reader: &dyn PropertyReader) -> Result<Self, PropertyError> {
        Ok(Self(Json::from_value(reader.read(&Self::descriptor().properties[0])?)?))
    }
}
#[test]
fn custom_component_can_replace_a_field_and_read_it_twice() {
    struct Twice(String);
    impl BaseComponent for Twice {
        fn descriptor() -> &'static ComponentStructDescriptor { Text::descriptor() }
        fn write_properties(&self, writer: &mut dyn PropertyWriter) -> Result<(), PropertyError> {
            let property = &Self::descriptor().properties[0];
            writer.write(property, Some(Value::String("first".into())))?;
            writer.write(property, self.0.into_value()?)
        }
        fn read_properties(reader: &dyn PropertyReader) -> Result<Self, PropertyError> {
            let property = &Self::descriptor().properties[0];
            let first = reader.read(property)?;
            let second = reader.read(property)?;
            assert_eq!(first, second);
            Ok(Self(String::from_value(second)?))
        }
    }
    block_on(async {
        let writer = Writer::new(Vec::new());
        writer.set_id(ankurah_stream::StreamId::random()).await.unwrap();
        writer.insert(Twice("last".into())).await.unwrap();
        let bytes = writer.finish().await.unwrap();
        let mut list = ankurah_stream::ListReader::unsigned(bytes.as_slice(), Default::default());
        let view = list.next().await.unwrap().unwrap();
        assert_eq!(view.get::<Twice>().unwrap().0, "last");
        assert_eq!(view.into_components::<Twice>().unwrap().0, "last");
        assert!(list.next().await.unwrap().is_none());
    });
}

async fn roundtrip(value: serde_json::Value) -> serde_json::Value {
    let stream = Writer::in_memory(&key(1));
    stream.insert_entry_point(Document(Json(value))).await.unwrap();
    let bytes = stream.finish().await.unwrap();
    let (graph, _) = Reader::new(Cursor::new(bytes)).read_all().await.unwrap();
    graph.entry_point().unwrap().get::<(Document,)>().unwrap().0 .0 .0
}
#[test]
fn custom_json_property_round_trips_difficult_floats_and_sorted_objects() {
    block_on(async {
        let values = [0.9092974268256817, f64::MIN_POSITIVE, f64::MAX, f64::from_bits(1), -0.0];
        for value in values {
            let result = roundtrip(serde_json::json!(value)).await;
            assert_eq!(result.as_f64().unwrap().to_bits(), value.to_bits());
        }
        let value = serde_json::json!({"z": [true, null, 42], "a": {"b":"escaped\nvalue", "a":"unicode λ"}});
        assert_eq!(roundtrip(value.clone()).await, value);
    });
}
#[test]
fn maximum_json_container_nesting_is_identical_for_writing_and_reading() {
    block_on(async {
        for leaf in [serde_json::json!(42), serde_json::Value::Array(vec![]), serde_json::json!({})] {
            let mut value = leaf;
            let wraps = if value.is_array() || value.is_object() { 63 } else { 64 };
            for _ in 0..wraps {
                value = serde_json::Value::Array(vec![value]);
            }
            assert_eq!(roundtrip(value.clone()).await, value);
            let too_deep = serde_json::Value::Array(vec![value]);
            let stream = Writer::in_memory(&key(1));
            assert!(matches!(stream.insert_entry_point(Document(Json(too_deep))).await, Err(Error::Limit("JSON depth"))));
        }
    });
}
