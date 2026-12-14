// use tokio_postgres::types::ToSql;

use ankurah_core::value::Value;

#[derive(Clone, Debug)]
pub enum PGValue {
    Bytea(Vec<u8>),
    CharacterVarying(String),
    SmallInt(i16),
    Integer(i32),
    BigInt(i64),
    DoublePrecision(f64),
    Boolean(bool),
    /// JSON value - stored as PostgreSQL's native jsonb type for query support.
    /// Uses serde_json::Value for proper type conversion via tokio-postgres.
    Jsonb(serde_json::Value),
}

impl PGValue {
    pub fn postgres_type(&self) -> &'static str {
        match *self {
            PGValue::CharacterVarying(_) => "varchar",
            PGValue::SmallInt(_) => "int2",
            PGValue::Integer(_) => "int4",
            PGValue::BigInt(_) => "int8",
            PGValue::DoublePrecision(_) => "float8",
            PGValue::Bytea(_) => "bytea",
            PGValue::Boolean(_) => "boolean",
            PGValue::Jsonb(_) => "jsonb",
        }
    }
}

impl From<Value> for PGValue {
    fn from(property: Value) -> Self {
        match property {
            Value::String(string) => PGValue::CharacterVarying(string),
            Value::I16(integer) => PGValue::SmallInt(integer),
            Value::I32(integer) => PGValue::Integer(integer),
            Value::I64(integer) => PGValue::BigInt(integer),
            Value::F64(float) => PGValue::DoublePrecision(float),
            Value::Bool(bool) => PGValue::Boolean(bool),
            Value::Ref(_) | Value::LocalRef { .. } | Value::StreamRef { .. } => PGValue::CharacterVarying(property.to_string()),
            Value::NodeId(node_id) => PGValue::Bytea(node_id.to_bytes().to_vec()),
            Value::Object(items) => PGValue::Bytea(items),
            Value::Binary(items) => PGValue::Bytea(items),
            // Value::Json already contains serde_json::Value
            Value::Json(json) => PGValue::Jsonb(json),
        }
    }
}

// impl ToSql for PGValue {
//     fn to_sql(
//         &self,
//         ty: &tokio_postgres::types::Type,
//         out: &mut tokio_postgres::types::private::BytesMut,
//     ) -> Result<tokio_postgres::types::IsNull, Box<dyn std::error::Error + Sync + Send>>
//     where
//         Self: Sized,
//     {
//         match self {
//             PGValue::CharacterVarying(v) => v.to_sql(ty, out),
//             PGValue::BigInt(v) => v.to_sql(ty, out),
//             PGValue::Bytea(v) => v.to_sql(ty, out),
//         }
//     }

//     fn accepts(ty: &tokio_postgres::types::Type) -> bool
//     where Self: Sized {
//         match self {
//             PGValue::CharacterVarying(v) => v.accepts(ty),
//             PGValue::BigInt(v) => v.accepts(ty),
//             PGValue::Bytea(v) => v.accepts(ty),
//         }
//     }

//     fn to_sql_checked(
//         &self,
//         ty: &tokio_postgres::types::Type,
//         out: &mut tokio_postgres::types::private::BytesMut,
//     ) -> Result<tokio_postgres::types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
//         todo!()
//     }
// }

#[test]
fn reference_columns_preserve_the_target_in_text() {
    use ankurah_core_types::{EntityId, LocalRefScope, RefTarget, StreamId};

    let id = EntityId::from_bytes([23; 32]);
    for target in [
        RefTarget::Entity(id),
        RefTarget::Local { scope: LocalRefScope::new(), index: 3 },
        RefTarget::IdentifiedStream { id: StreamId::random(), index: 3 },
    ] {
        let PGValue::CharacterVarying(text) = PGValue::from(Value::from(target)) else { panic!("expected text") };
        if target == RefTarget::Entity(id) {
            assert_eq!(text, id.to_base64());
        }
        assert_eq!(text.parse::<RefTarget>().unwrap(), target);
    }
}
