//! Filter items based on a predicate. This is necessary for cases where we are scanning over a set of data
//! which has not been pre-filtered by an index search - or to supplement/validate an index search with additional filtering.

use crate::value::Value;
use crate::value::ValueExt;
use ankql::ast::{ComparisonOperator, Expr, Predicate, PropertyId, PropertyPath, Resolved, Stage};
use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq)]
pub enum Error {
    #[error("collection mismatch: expected {expected}, got {actual}")]
    CollectionMismatch { expected: String, actual: String },
    #[error("property not found: {0}")]
    PropertyNotFound(String),
    #[error("Unsupported expression: {0}")]
    UnsupportedExpression(&'static str),
    #[error("Unsupported operator: {0}")]
    UnsupportedOperator(&'static str),
}

#[derive(Debug, Clone, PartialEq)]
pub enum ExprOutput<T> {
    List(Vec<ExprOutput<T>>),
    Value(T),
    None,
}

impl<T: PartialEq> ExprOutput<T> {
    fn as_value(&self) -> Option<&T> {
        match self {
            ExprOutput::Value(v) => Some(v),
            _ => None,
        }
    }

    fn as_list(&self) -> Option<&Vec<ExprOutput<T>>> {
        match self {
            ExprOutput::List(l) => Some(l),
            _ => None,
        }
    }
}

impl ExprOutput<Value> {
    fn is_none(&self) -> bool { matches!(self, ExprOutput::None) }
}

/// An item whose properties can be evaluated by identity.
pub trait Filterable {
    fn value(&self, property: &PropertyId) -> Option<Value>;
    fn is_member_of(&self, _model: &ankurah_proto::ComponentId) -> Result<bool, Error> {
        Err(Error::UnsupportedExpression("model membership is unavailable"))
    }
}

/// Supplies values at a selection stage's paths, for predicate evaluation and sorting.
pub trait ValueLookup<S: Stage> {
    fn value_at(&self, path: &S::Path) -> Option<Value>;
    /// The ordered value, retaining JSON's type distinctions at subpaths.
    fn order_value_at(&self, path: &S::Path) -> Option<Value> { self.value_at(path) }
    fn is_member_of(&self, _model: &S::ComponentId) -> Result<bool, Error> {
        Err(Error::UnsupportedExpression("model membership is unavailable"))
    }
}

impl<T: Filterable> ValueLookup<Resolved> for T {
    fn is_member_of(&self, model: &ankurah_proto::ComponentId) -> Result<bool, Error> { Filterable::is_member_of(self, model) }

    fn value_at(&self, path: &PropertyPath) -> Option<Value> {
        let value = self.value(&path.property_id())?;
        if path.subpath.is_empty() {
            Some(value)
        } else {
            value.extract_at_path(&path.subpath)
        }
    }

    fn order_value_at(&self, path: &PropertyPath) -> Option<Value> {
        let value = self.value(&path.property_id())?;
        if path.subpath.is_empty() {
            Some(value)
        } else {
            value.json_order_at_path(&path.subpath).map(Value::Json)
        }
    }
}

/// The predicate result when membership alone determines it; `None` means
/// property values are still needed. Negation preserves that uncertainty.
pub fn membership_match(predicate: &Predicate<Resolved>, member: &impl Fn(&ankurah_proto::ComponentId) -> bool) -> Option<bool> {
    match predicate {
        Predicate::MemberOf(model) => Some(member(model)),
        Predicate::True => Some(true),
        Predicate::False => Some(false),
        Predicate::Not(inner) => membership_match(inner, member).map(|value| !value),
        Predicate::And(left, right) => match (membership_match(left, member), membership_match(right, member)) {
            (Some(false), _) | (_, Some(false)) => Some(false),
            (Some(true), Some(true)) => Some(true),
            _ => None,
        },
        Predicate::Or(left, right) => match (membership_match(left, member), membership_match(right, member)) {
            (Some(true), _) | (_, Some(true)) => Some(true),
            (Some(false), Some(false)) => Some(false),
            _ => None,
        },
        _ => None,
    }
}

fn evaluate_expr<S: Stage, I: ValueLookup<S>>(item: &I, expr: &Expr<S>) -> Result<ExprOutput<Value>, Error> {
    match expr {
        Expr::Placeholder => Err(Error::UnsupportedExpression("Placeholder values must be replaced before filtering")),
        Expr::Literal(lit) => Ok(ExprOutput::Value(lit.clone())),
        Expr::Path(path) => Ok(ExprOutput::Value(item.value_at(path).ok_or_else(|| Error::PropertyNotFound(path.to_string()))?)),
        Expr::ExprList(exprs) => {
            let mut result = Vec::new();
            for expr in exprs {
                result.push(evaluate_expr(item, expr)?);
            }
            Ok(ExprOutput::List(result))
        }
        _ => Err(Error::UnsupportedExpression("Only literal, property, and list expressions are supported")),
    }
}

fn compare_values_with_cast(left: &Value, right: &Value, op: impl Fn(&Value, &Value) -> bool) -> bool {
    use crate::value::ValueType;

    if ValueType::of(left) == ValueType::of(right) {
        return op(left, right);
    }

    if let Ok(casted_right) = right.cast_to(ValueType::of(left)) {
        return op(left, &casted_right);
    }

    if let Ok(casted_left) = left.cast_to(ValueType::of(right)) {
        return op(&casted_left, right);
    }

    false
}

pub fn evaluate_predicate<S: Stage, I: ValueLookup<S>>(item: &I, predicate: &Predicate<S>) -> Result<bool, Error> {
    match predicate {
        Predicate::Comparison { left, operator, right } => {
            let left_val = evaluate_expr(item, left)?;
            let right_val = evaluate_expr(item, right)?;
            // Values of different types are compared in the left operand's type, so a literal written first is compared
            // as if written second: `5 < x` as `x > 5`
            let (left_val, operator, right_val) = match (left.as_ref(), right.as_ref(), operator.converse()) {
                (Expr::Literal(_), Expr::Path(_), Some(converse)) => (right_val, converse, left_val),
                _ => (left_val, *operator, right_val),
            };

            Ok(match operator {
                ComparisonOperator::Equal => left_val
                    .as_value()
                    .zip(right_val.as_value())
                    .map(|(l, r)| compare_values_with_cast(l, r, |a, b| a == b))
                    .unwrap_or(false),
                ComparisonOperator::NotEqual => left_val
                    .as_value()
                    .zip(right_val.as_value())
                    .map(|(l, r)| compare_values_with_cast(l, r, |a, b| a != b))
                    .unwrap_or(false),
                ComparisonOperator::GreaterThan => left_val
                    .as_value()
                    .zip(right_val.as_value())
                    .map(|(l, r)| compare_values_with_cast(l, r, |a, b| a > b))
                    .unwrap_or(false),
                ComparisonOperator::GreaterThanOrEqual => left_val
                    .as_value()
                    .zip(right_val.as_value())
                    .map(|(l, r)| compare_values_with_cast(l, r, |a, b| a >= b))
                    .unwrap_or(false),
                ComparisonOperator::LessThan => left_val
                    .as_value()
                    .zip(right_val.as_value())
                    .map(|(l, r)| compare_values_with_cast(l, r, |a, b| a < b))
                    .unwrap_or(false),
                ComparisonOperator::LessThanOrEqual => left_val
                    .as_value()
                    .zip(right_val.as_value())
                    .map(|(l, r)| compare_values_with_cast(l, r, |a, b| a <= b))
                    .unwrap_or(false),
                ComparisonOperator::In => {
                    let value =
                        left_val.as_value().ok_or_else(|| Error::UnsupportedExpression("Expected single value for IN left operand"))?;
                    let list = right_val.as_list().ok_or_else(|| Error::UnsupportedExpression("Expected list for IN right operand"))?;
                    list.iter().any(|item| item.as_value().map(|v| compare_values_with_cast(value, v, |a, b| a == b)).unwrap_or(false))
                }
                ComparisonOperator::Between => return Err(Error::UnsupportedOperator("BETWEEN operator not yet supported")),
            })
        }
        // False decides AND even when the other branch has a missing value.
        // Other evaluation errors are not SQL UNKNOWN and must still propagate.
        Predicate::And(left, right) => match evaluate_predicate(item, left) {
            Ok(false) => Ok(false),
            Ok(true) => evaluate_predicate(item, right),
            Err(unknown @ Error::PropertyNotFound(_)) => match evaluate_predicate(item, right) {
                Ok(false) => Ok(false),
                Ok(true) | Err(Error::PropertyNotFound(_)) => Err(unknown),
                Err(error) => Err(error),
            },
            Err(error) => Err(error),
        },
        // A true branch decides OR even when the other branch cannot be evaluated.
        Predicate::Or(left, right) => match evaluate_predicate(item, left) {
            Ok(true) => Ok(true),
            left => match evaluate_predicate(item, right) {
                Ok(true) => Ok(true),
                right => Ok(left? || right?),
            },
        },
        Predicate::Not(pred) => Ok(!evaluate_predicate(item, pred)?),
        // A missing property or JSON path is NULL: IS NULL holds, and a comparison with it is unknown (an error)
        // and never true, even beneath NOT. This is SQL's NULL, which the SQL engines answer, as
        // specs/unified-refs-edges-json/phase-1c-structured-queries.md ("Handle Missing Paths Gracefully") requires.
        Predicate::IsNull(expr) => match &**expr {
            Expr::Path(path) => Ok(item.value_at(path).is_none()),
            expr => Ok(evaluate_expr(item, expr)?.is_none()),
        },
        Predicate::MemberOf(model) => item.is_member_of(model),
        Predicate::True => Ok(true),
        Predicate::False => Ok(false),
        Predicate::Placeholder => Err(Error::UnsupportedExpression("Placeholder must be transformed before filtering")),
    }
}

#[derive(Debug, PartialEq)]
pub enum FilterResult<R> {
    Pass(R),
    Skip(R),
    Error(R, Error),
}

pub struct FilterIterator<I> {
    iter: I,
    predicate: Predicate<Resolved>,
}

impl<I, R> FilterIterator<I>
where
    I: Iterator<Item = R>,
    R: Filterable,
{
    pub fn new(iter: I, predicate: Predicate<Resolved>) -> Self { Self { iter, predicate } }
}

impl<I, R> Iterator for FilterIterator<I>
where
    I: Iterator<Item = R>,
    R: Filterable,
{
    type Item = FilterResult<R>;

    fn next(&mut self) -> Option<Self::Item> {
        self.iter.next().map(|item| match evaluate_predicate(&item, &self.predicate) {
            Ok(true) => FilterResult::Pass(item),
            Ok(false) => FilterResult::Skip(item),
            Err(e) => FilterResult::Error(item, e),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::resolver::{resolve_selection, ModelResolutionError, ModelResolver, ResolvedProperty};
    use crate::value::ValueType;
    use ankql::ast::{Resolved, Selection, SystemProperty};
    use ankql::parser::parse_selection;
    use ankurah_proto::ComponentId;
    use ankurah_proto::EntityId;

    fn prop_id(name: &str) -> PropertyId {
        let mut bytes = [0u8; 32];
        let n = name.as_bytes();
        let len = n.len().min(32);
        bytes[..len].copy_from_slice(&n[..len]);
        PropertyId::EntityId(EntityId::from_bytes(bytes))
    }

    fn model() -> ComponentId { ComponentId::EntityId(EntityId::from_bytes([0x77; 32])) }

    struct FixtureResolver(&'static [(&'static str, ValueType)]);

    impl ModelResolver for FixtureResolver {
        fn resolve_model(&self, name: &str) -> Result<Option<ComponentId>, ModelResolutionError> { Ok((name == "tracks").then(model)) }

        fn resolve_property(&self, _model: &ComponentId, name: &str) -> Result<Option<ResolvedProperty>, ModelResolutionError> {
            let Some((field, value_type)) = self.0.iter().find(|(field, _)| *field == name) else { return Ok(None) };
            Ok(Some(ResolvedProperty { id: prop_id(field), value_type: *value_type }))
        }
    }

    fn resolve(query: &str, fields: &'static [(&'static str, ValueType)]) -> Selection<Resolved> {
        resolve_selection(&model(), &FixtureResolver(fields), parse_selection(query).unwrap()).unwrap()
    }

    const PEOPLE: &[(&str, ValueType)] = &[("name", ValueType::String), ("age", ValueType::String)];

    #[derive(Debug, Clone, PartialEq)]
    struct TestItem {
        name: String,
        age: String,
    }

    impl Filterable for TestItem {
        fn value(&self, property: &PropertyId) -> Option<Value> {
            if *property == prop_id("name") {
                Some(Value::String(self.name.clone()))
            } else if *property == prop_id("age") {
                Some(Value::String(self.age.clone()))
            } else {
                None
            }
        }
    }

    impl TestItem {
        fn new(name: &str, age: &str) -> Self { Self { name: name.to_string(), age: age.to_string() } }
    }

    #[test]
    fn invalid_expressions_are_not_missing_properties() {
        let item = TestItem::new("Alice", "30");
        let scalar = Expr::Literal(Value::I64(1));
        let list = Expr::ExprList(vec![scalar.clone()]);
        let cases = [
            ("predicate placeholder", Predicate::<Resolved>::Placeholder),
            (
                "expression placeholder",
                Predicate::Comparison {
                    left: Box::new(Expr::Placeholder),
                    operator: ComparisonOperator::Equal,
                    right: Box::new(scalar.clone()),
                },
            ),
            (
                "list on the left of IN",
                Predicate::Comparison { left: Box::new(list.clone()), operator: ComparisonOperator::In, right: Box::new(list) },
            ),
            (
                "scalar on the right of IN",
                Predicate::Comparison { left: Box::new(scalar.clone()), operator: ComparisonOperator::In, right: Box::new(scalar) },
            ),
        ];

        for (case, predicate) in cases {
            let result = evaluate_predicate(&item, &predicate);
            assert!(matches!(&result, Err(Error::UnsupportedExpression(_))), "{case}: {result:?}");
        }
    }

    #[test]
    fn nullable_and_preserves_sql_truth_table_under_not() {
        let item = TestItem::new("Alice", "30");
        let missing = Predicate::Comparison {
            left: Box::new(Expr::Path(prop_id("missing").into())),
            operator: ComparisonOperator::Equal,
            right: Box::new(Expr::Literal(Value::Bool(true))),
        };
        let predicate = |truth| match truth {
            Some(true) => Predicate::True,
            Some(false) => Predicate::False,
            None => missing.clone(),
        };
        let cases = [
            (None, Some(false), Some(false)),
            (Some(false), None, Some(false)),
            (None, Some(true), None),
            (Some(true), None, None),
            (None, None, None),
            (Some(false), Some(false), Some(false)),
            (Some(false), Some(true), Some(false)),
            (Some(true), Some(false), Some(false)),
            (Some(true), Some(true), Some(true)),
        ];
        for (left, right, expected) in cases {
            let and = Predicate::<Resolved>::And(Box::new(predicate(left)), Box::new(predicate(right)));
            for negated in [true, false] {
                let expression = if negated { Predicate::Not(Box::new(and.clone())) } else { and.clone() };
                let actual = match evaluate_predicate(&item, &expression) {
                    Ok(value) => Some(value),
                    Err(Error::PropertyNotFound(_)) => None,
                    Err(error) => panic!("unexpected evaluation error: {error}"),
                };
                let expected = expected.map(|value| if negated { !value } else { value });
                assert_eq!(actual, expected, "left={left:?}, right={right:?}, negated={negated}");
            }
        }

        // Only missing values represent UNKNOWN. A malformed expression that
        // is evaluated must remain an error even beside false or UNKNOWN.
        for (left, right) in [(Predicate::Placeholder, Predicate::False), (missing, Predicate::Placeholder)] {
            let and = Predicate::And(Box::new(left), Box::new(right));
            assert!(matches!(evaluate_predicate(&item, &and), Err(Error::UnsupportedExpression(_))));
        }
    }

    #[test]
    fn test_simple_equality() {
        let items = vec![TestItem::new("Alice", "30"), TestItem::new("Bob", "25"), TestItem::new("Charlie", "35")];

        let selection = resolve("name = 'Alice'", PEOPLE);
        let results: Vec<_> = FilterIterator::new(items.into_iter(), selection.predicate).collect();

        assert_eq!(
            results,
            vec![
                FilterResult::Pass(TestItem::new("Alice", "30")),
                FilterResult::Skip(TestItem::new("Bob", "25")),
                FilterResult::Skip(TestItem::new("Charlie", "35")),
            ]
        );
    }

    #[test]
    fn test_and_condition() {
        let items = vec![TestItem::new("Alice", "30"), TestItem::new("Bob", "30"), TestItem::new("Charlie", "35")];

        let selection = resolve("name = 'Alice' AND age = '30'", PEOPLE);
        let results: Vec<_> = FilterIterator::new(items.into_iter(), selection.predicate).collect();

        assert_eq!(
            results,
            vec![
                FilterResult::Pass(TestItem::new("Alice", "30")),
                FilterResult::Skip(TestItem::new("Bob", "30")),
                FilterResult::Skip(TestItem::new("Charlie", "35")),
            ]
        );
    }

    #[test]
    fn test_complex_condition() {
        let items = vec![
            TestItem::new("Alice", "20"),
            TestItem::new("Bob", "25"),
            TestItem::new("Charlie", "30"),
            TestItem::new("David", "35"),
            TestItem::new("Eve", "40"),
        ];

        let selection = resolve("(name = 'Alice' OR name = 'Charlie') AND age >= '30' AND age <= '40'", PEOPLE);
        let results: Vec<_> = FilterIterator::new(items.into_iter(), selection.predicate).collect();

        assert_eq!(
            results,
            vec![
                FilterResult::Skip(TestItem::new("Alice", "20")),
                FilterResult::Skip(TestItem::new("Bob", "25")),
                FilterResult::Pass(TestItem::new("Charlie", "30")),
                FilterResult::Skip(TestItem::new("David", "35")),
                FilterResult::Skip(TestItem::new("Eve", "40")),
            ]
        );
    }

    #[test]
    fn and_binds_tighter_than_or_when_filtering() {
        let items =
            vec![TestItem::new("Alice", "20"), TestItem::new("Bob", "25"), TestItem::new("Bob", "30"), TestItem::new("Charlie", "30")];

        // SQL reads both as: name = 'Alice' OR (name = 'Bob' AND age = '30').
        for query in ["name = 'Alice' OR name = 'Bob' AND age = '30'", "name = 'Bob' AND age = '30' OR name = 'Alice'"] {
            let selection = resolve(query, PEOPLE);
            let results: Vec<_> = FilterIterator::new(items.clone().into_iter(), selection.predicate).collect();

            assert_eq!(
                results,
                vec![
                    FilterResult::Pass(TestItem::new("Alice", "20")),
                    FilterResult::Skip(TestItem::new("Bob", "25")),
                    FilterResult::Pass(TestItem::new("Bob", "30")),
                    FilterResult::Skip(TestItem::new("Charlie", "30")),
                ],
                "{query}"
            );
        }
    }

    #[test]
    fn test_in_operator() {
        let items = vec![
            TestItem::new("Alice", "20"),
            TestItem::new("Bob", "25"),
            TestItem::new("Charlie", "30"),
            TestItem::new("David", "35"),
            TestItem::new("Eve", "40"),
        ];

        // Test IN with names
        let selection = resolve("name IN ('Alice', 'Charlie', 'Eve')", PEOPLE);
        let results: Vec<_> = FilterIterator::new(items.clone().into_iter(), selection.predicate).collect();

        assert_eq!(
            results,
            vec![
                FilterResult::Pass(TestItem::new("Alice", "20")),
                FilterResult::Skip(TestItem::new("Bob", "25")),
                FilterResult::Pass(TestItem::new("Charlie", "30")),
                FilterResult::Skip(TestItem::new("David", "35")),
                FilterResult::Pass(TestItem::new("Eve", "40")),
            ]
        );

        // Test IN with ages
        let selection = resolve("age IN ('20', '30', '40')", PEOPLE);
        let results: Vec<_> = FilterIterator::new(items.into_iter(), selection.predicate).collect();

        assert_eq!(
            results,
            vec![
                FilterResult::Pass(TestItem::new("Alice", "20")),
                FilterResult::Skip(TestItem::new("Bob", "25")),
                FilterResult::Pass(TestItem::new("Charlie", "30")),
                FilterResult::Skip(TestItem::new("David", "35")),
                FilterResult::Pass(TestItem::new("Eve", "40")),
            ]
        );
    }

    /// A row carrying a `Ref` field, whose value is an EntityId rather than a
    /// string. Policy filters compare such a field against a claim value, and
    /// the claim value need not be an id at all.
    #[derive(Debug, Clone, PartialEq)]
    struct OwnedItem {
        owner: ankurah_proto::EntityId,
    }

    const RECORDS: &[(&str, ValueType)] = &[("owner", ValueType::Ref)];

    impl Filterable for OwnedItem {
        fn value(&self, property: &PropertyId) -> Option<Value> {
            if *property == prop_id("owner") {
                Some(Value::Ref(self.owner))
            } else {
                None
            }
        }
    }

    /// A non-id string compared with an EntityId field fails canonicalization.
    #[test]
    fn test_entity_id_field_against_a_non_id_string_is_a_type_error() {
        let row = OwnedItem { owner: ankurah_proto::EntityId::random() };

        let error = resolve_selection(&model(), &FixtureResolver(RECORDS), parse_selection("owner = 'guest'").unwrap()).unwrap_err();
        assert!(
            matches!(error, ModelResolutionError::Canonicalization { .. }),
            "a subject that is not an id must fail resolution as a type error, got {error:?}"
        );

        let query = format!("owner = '{}'", row.owner.to_base64());
        let selection = resolve_selection(&model(), &FixtureResolver(RECORDS), parse_selection(&query).unwrap()).unwrap();
        assert_eq!(evaluate_predicate(&row, &selection.predicate), Ok(true), "the row's own id, as a string literal, must still match");
    }

    #[test]
    fn an_absent_property_is_null_and_compares_as_unknown() {
        const NICKNAMED: &[(&str, ValueType)] = &[("nickname", ValueType::String)];
        let item = TestItem::new("Alice", "30");
        let evaluate = |query| evaluate_predicate(&item, &resolve(query, NICKNAMED).predicate);
        assert_eq!(evaluate("nickname IS NULL"), Ok(true));
        assert_eq!(evaluate("nickname IS NOT NULL"), Ok(false));
        assert_eq!(evaluate("nickname = 'Al'"), Err(Error::PropertyNotFound("nickname".into())));
        assert_eq!(evaluate("NOT nickname = 'Al'"), Err(Error::PropertyNotFound("nickname".into())));
    }

    #[test]
    fn id_pseudo_property_resolves_and_answers_the_entity_id() {
        // `id` resolves to PropertyId::Id, and Filterable implementors answer
        // it with the row's own identity.
        struct Row(EntityId);
        impl Filterable for Row {
            fn value(&self, property: &PropertyId) -> Option<Value> { (*property == PropertyId::Id).then(|| Value::Ref(self.0)) }
        }
        let row = Row(EntityId::from_bytes([9u8; 32]));
        let query = format!("id = '{}'", row.0.to_base64());
        let selection = resolve(&query, &[]);
        assert_eq!(evaluate_predicate(&row, &selection.predicate), Ok(true));
    }

    #[test]
    fn system_property_resolves_by_closed_name() {
        // On a system model there is no catalog row to resolve against; the
        // closed SystemProperty vocabulary is the identity.
        struct SysRow;
        impl Filterable for SysRow {
            fn value(&self, property: &PropertyId) -> Option<Value> {
                (*property == PropertyId::System(SystemProperty::Label)).then(|| Value::String("album".into()))
            }
        }
        struct SystemResolver;
        impl ModelResolver for SystemResolver {
            fn resolve_property(&self, _model: &ComponentId, name: &str) -> Result<Option<ResolvedProperty>, ModelResolutionError> {
                Ok(SystemProperty::from_name(name)
                    .map(|system| ResolvedProperty { id: PropertyId::System(system), value_type: ValueType::String }))
            }
        }
        let selection = resolve_selection(&model(), &SystemResolver, parse_selection("label = 'album'").unwrap()).unwrap();
        assert_eq!(evaluate_predicate(&SysRow, &selection.predicate), Ok(true));
    }

    // JSON path traversal tests
    mod json_tests {
        use super::*;

        const TRACKS: &[(&str, ValueType)] = &[("name", ValueType::String), ("licensing", ValueType::Json)];

        /// Test item with a JSON property for testing nested path queries
        #[derive(Debug, Clone, PartialEq)]
        struct TrackItem {
            name: String,
            licensing: Vec<u8>, // JSON stored as binary
        }

        impl TrackItem {
            fn new(name: &str, licensing: serde_json::Value) -> Self {
                Self { name: name.to_string(), licensing: serde_json::to_vec(&licensing).unwrap() }
            }
        }

        impl Filterable for TrackItem {
            fn value(&self, property: &PropertyId) -> Option<Value> {
                if *property == prop_id("name") {
                    Some(Value::String(self.name.clone()))
                } else if *property == prop_id("licensing") {
                    Some(Value::Binary(self.licensing.clone()))
                } else {
                    None
                }
            }
        }

        #[test]
        fn test_simple_json_path() {
            let items = vec![
                TrackItem::new(
                    "Track A",
                    serde_json::json!({
                        "territory": "US",
                        "rights": "exclusive"
                    }),
                ),
                TrackItem::new(
                    "Track B",
                    serde_json::json!({
                        "territory": "UK",
                        "rights": "non-exclusive"
                    }),
                ),
                TrackItem::new(
                    "Track C",
                    serde_json::json!({
                        "territory": "US",
                        "rights": "non-exclusive"
                    }),
                ),
            ];

            // Query: licensing.territory = 'US'
            let selection = resolve("licensing.territory = 'US'", TRACKS);
            let results: Vec<_> = FilterIterator::new(items.into_iter(), selection.predicate).collect();

            assert!(matches!(results[0], FilterResult::Pass(_)));
            assert!(matches!(results[1], FilterResult::Skip(_)));
            assert!(matches!(results[2], FilterResult::Pass(_)));
        }

        #[test]
        fn test_nested_json_path() {
            let items = vec![
                TrackItem::new(
                    "Track A",
                    serde_json::json!({
                        "rights": {
                            "holder": "Label A",
                            "type": "exclusive"
                        }
                    }),
                ),
                TrackItem::new(
                    "Track B",
                    serde_json::json!({
                        "rights": {
                            "holder": "Label B",
                            "type": "non-exclusive"
                        }
                    }),
                ),
            ];

            // Query: licensing.rights.holder = 'Label A'
            let selection = resolve("licensing.rights.holder = 'Label A'", TRACKS);
            let results: Vec<_> = FilterIterator::new(items.into_iter(), selection.predicate).collect();

            assert!(matches!(results[0], FilterResult::Pass(_)));
            assert!(matches!(results[1], FilterResult::Skip(_)));
        }

        #[test]
        fn test_json_path_with_numeric_value() {
            let items = vec![
                TrackItem::new(
                    "Track A",
                    serde_json::json!({
                        "duration": 180,
                        "bpm": 120
                    }),
                ),
                TrackItem::new(
                    "Track B",
                    serde_json::json!({
                        "duration": 240,
                        "bpm": 140
                    }),
                ),
            ];

            // Query: licensing.duration > 200
            let selection = resolve("licensing.duration > 200", TRACKS);
            let results: Vec<_> = FilterIterator::new(items.into_iter(), selection.predicate).collect();

            assert!(matches!(results[0], FilterResult::Skip(_)));
            assert!(matches!(results[1], FilterResult::Pass(_)));
        }

        #[test]
        fn test_json_path_with_boolean() {
            let items = vec![
                TrackItem::new(
                    "Track A",
                    serde_json::json!({
                        "active": true
                    }),
                ),
                TrackItem::new(
                    "Track B",
                    serde_json::json!({
                        "active": false
                    }),
                ),
            ];

            // Query: licensing.active = true
            let selection = resolve("licensing.active = true", TRACKS);
            let results: Vec<_> = FilterIterator::new(items.into_iter(), selection.predicate).collect();

            assert!(matches!(results[0], FilterResult::Pass(_)));
            assert!(matches!(results[1], FilterResult::Skip(_)));
        }

        #[test]
        fn test_json_path_not_found() {
            let items = vec![TrackItem::new(
                "Track A",
                serde_json::json!({
                    "territory": "US"
                }),
            )];

            // Query for non-existent path
            let selection = resolve("licensing.nonexistent = 'value'", TRACKS);
            let results: Vec<_> = FilterIterator::new(items.into_iter(), selection.predicate).collect();

            assert!(matches!(results[0], FilterResult::Error(_, _)));
        }

        #[test]
        fn test_json_path_combined_with_regular_field() {
            let items = vec![
                TrackItem::new(
                    "Track A",
                    serde_json::json!({
                        "territory": "US"
                    }),
                ),
                TrackItem::new(
                    "Track B",
                    serde_json::json!({
                        "territory": "US"
                    }),
                ),
                TrackItem::new(
                    "Track C",
                    serde_json::json!({
                        "territory": "UK"
                    }),
                ),
            ];

            // Query: name = 'Track A' AND licensing.territory = 'US'
            let selection = resolve("name = 'Track A' AND licensing.territory = 'US'", TRACKS);
            let results: Vec<_> = FilterIterator::new(items.into_iter(), selection.predicate).collect();

            assert!(matches!(results[0], FilterResult::Pass(_)));
            assert!(matches!(results[1], FilterResult::Skip(_)));
            assert!(matches!(results[2], FilterResult::Skip(_)));
        }

        #[test]
        fn resolution_rejects_subpaths_on_non_json_properties() {
            let error =
                resolve_selection(&model(), &FixtureResolver(PEOPLE), parse_selection("name.nested = 'value'").unwrap()).unwrap_err();
            assert!(matches!(error, ModelResolutionError::UnsupportedSubpath { .. }));
        }

        #[test]
        fn test_json_path_with_or() {
            let items = vec![
                TrackItem::new("Track A", serde_json::json!({ "status": "active", "region": "US" })),
                TrackItem::new("Track B", serde_json::json!({ "status": "pending", "region": "UK" })),
                TrackItem::new("Track C", serde_json::json!({ "status": "archived", "region": "US" })),
            ];

            // Query: licensing.status = 'active' OR licensing.region = 'UK'
            let selection = resolve("licensing.status = 'active' OR licensing.region = 'UK'", TRACKS);
            let results: Vec<_> = FilterIterator::new(items.into_iter(), selection.predicate).collect();

            assert!(matches!(results[0], FilterResult::Pass(_))); // active
            assert!(matches!(results[1], FilterResult::Pass(_))); // UK
            assert!(matches!(results[2], FilterResult::Skip(_))); // neither
        }

        #[test]
        fn test_json_path_with_in_operator() {
            let items = vec![
                TrackItem::new("Track A", serde_json::json!({ "status": "active" })),
                TrackItem::new("Track B", serde_json::json!({ "status": "pending" })),
                TrackItem::new("Track C", serde_json::json!({ "status": "archived" })),
            ];

            // Query: licensing.status IN ('active', 'pending')
            let selection = resolve("licensing.status IN ('active', 'pending')", TRACKS);
            let results: Vec<_> = FilterIterator::new(items.into_iter(), selection.predicate).collect();

            assert!(matches!(results[0], FilterResult::Pass(_)));
            assert!(matches!(results[1], FilterResult::Pass(_)));
            assert!(matches!(results[2], FilterResult::Skip(_)));
        }

        #[test]
        fn test_collection_qualified_json_path() {
            // Test: tracks.licensing.territory where "tracks" is a model
            // qualifier the resolver recognizes; resolution strips it and
            // binds the remaining path.
            let items = vec![
                TrackItem::new("Track A", serde_json::json!({ "territory": "US" })),
                TrackItem::new("Track B", serde_json::json!({ "territory": "UK" })),
            ];

            // Query with collection prefix: tracks.licensing.territory = 'US'
            let selection = resolve("tracks.licensing.territory = 'US'", TRACKS);
            let results: Vec<_> = FilterIterator::new(items.into_iter(), selection.predicate).collect();

            assert!(matches!(results[0], FilterResult::Pass(_)));
            assert!(matches!(results[1], FilterResult::Skip(_)));
        }

        /// JSON comparisons are canonicalized during resolution and cast by the evaluator.
        mod json_type_casting {
            use super::*;

            #[test]
            fn test_json_numeric_casting_same_type() {
                // JSON numbers matching literal numbers should work
                let items = vec![TrackItem::new("Track A", serde_json::json!({ "count": 42 }))];

                let selection = resolve("licensing.count = 42", TRACKS);
                let results: Vec<_> = FilterIterator::new(items.into_iter(), selection.predicate).collect();

                assert!(matches!(results[0], FilterResult::Pass(_)));
            }

            #[test]
            fn test_json_numeric_casting_float_to_int() {
                // JSON float should match integer literal (numeric family casting)
                let items = vec![TrackItem::new(
                    "Track A",
                    serde_json::json!({ "count": 42.5 }), // Float in JSON
                )];

                // Query with integer - should match via numeric casting
                let selection = resolve("licensing.count > 42", TRACKS);
                let results: Vec<_> = FilterIterator::new(items.into_iter(), selection.predicate).collect();

                assert!(matches!(results[0], FilterResult::Pass(_))); // 42.5 > 42
            }

            #[test]
            fn test_json_string_to_number_no_cast() {
                // JSON string "42" should NOT match integer literal 42
                // (JSON-aware casting only allows numeric family, not string->number)
                let items = vec![TrackItem::new(
                    "Track A",
                    serde_json::json!({ "count": "42" }), // String, not number
                )];

                // Canonicalization converts literal 42 to Json(42) for the sub-path comparison
                let selection = resolve("licensing.count = 42", TRACKS);
                let results: Vec<_> = FilterIterator::new(items.into_iter(), selection.predicate).collect();

                // Should NOT pass - no string->number casting for JSON
                assert!(matches!(results[0], FilterResult::Skip(_)));
            }

            #[test]
            fn test_json_number_to_string_no_cast() {
                // JSON number 42 should NOT match string literal '42'
                let items = vec![TrackItem::new(
                    "Track A",
                    serde_json::json!({ "count": 42 }), // Number, not string
                )];

                // Canonicalization converts literal '42' to Json("42") for the sub-path comparison
                let selection = resolve("licensing.count = '42'", TRACKS);
                let results: Vec<_> = FilterIterator::new(items.into_iter(), selection.predicate).collect();

                // Should NOT pass - no number->string casting for JSON
                assert!(matches!(results[0], FilterResult::Skip(_)));
            }

            #[test]
            fn test_json_string_equality_works() {
                // JSON string matching string literal should work
                let items = vec![TrackItem::new("Track A", serde_json::json!({ "status": "active" }))];

                // Canonicalization converts the literal to Json for the sub-path comparison
                let selection = resolve("licensing.status = 'active'", TRACKS);
                let results: Vec<_> = FilterIterator::new(items.into_iter(), selection.predicate).collect();

                assert!(matches!(results[0], FilterResult::Pass(_)));
            }

            #[test]
            fn test_json_comparison_operators() {
                // Test numeric comparisons work correctly
                let items = vec![
                    TrackItem::new("A", serde_json::json!({ "score": 50 })),
                    TrackItem::new("B", serde_json::json!({ "score": 100 })),
                    TrackItem::new("C", serde_json::json!({ "score": 150 })),
                ];

                // > operator (canonicalization converts literals to Json)
                let selection = resolve("licensing.score > 100", TRACKS);
                let results: Vec<_> = FilterIterator::new(items.clone().into_iter(), selection.predicate).collect();
                assert!(matches!(results[0], FilterResult::Skip(_)));
                assert!(matches!(results[1], FilterResult::Skip(_)));
                assert!(matches!(results[2], FilterResult::Pass(_)));

                // >= operator
                let selection = resolve("licensing.score >= 100", TRACKS);
                let results: Vec<_> = FilterIterator::new(items.clone().into_iter(), selection.predicate).collect();
                assert!(matches!(results[0], FilterResult::Skip(_)));
                assert!(matches!(results[1], FilterResult::Pass(_)));
                assert!(matches!(results[2], FilterResult::Pass(_)));

                // < operator
                let selection = resolve("licensing.score < 100", TRACKS);
                let results: Vec<_> = FilterIterator::new(items.clone().into_iter(), selection.predicate).collect();
                assert!(matches!(results[0], FilterResult::Pass(_)));
                assert!(matches!(results[1], FilterResult::Skip(_)));
                assert!(matches!(results[2], FilterResult::Skip(_)));
            }

            #[test]
            fn test_json_comparison_written_literal_first() {
                // `50 < licensing.score` compares numbers as `licensing.score > 50` does, though as JSON text "100"
                // sorts below "50"
                let items =
                    [TrackItem::new("A", serde_json::json!({ "score": 25 })), TrackItem::new("B", serde_json::json!({ "score": 100 }))];
                let matched = |query| {
                    items.iter().map(|item| evaluate_predicate(item, &resolve(query, TRACKS).predicate).unwrap()).collect::<Vec<_>>()
                };
                assert_eq!(matched("50 < licensing.score"), [false, true]);
                assert_eq!(matched("50 > licensing.score"), [true, false]);
            }

            #[test]
            fn test_regular_field_still_casts_string_to_number() {
                // Regular (non-JSON) fields should still use general casting.
                // This tests that we correctly choose compare_values_with_cast
                // for simple paths vs compare_json_values for multi-step paths.
                //
                // Note: This test uses the simple TestItem which stores age as string
                // but we query with a number literal - general casting allows this.
                let items = vec![TestItem::new("Alice", "30")];

                // Regular field with string value, queried with number
                let selection = resolve("age = 30", PEOPLE);
                let results: Vec<_> = FilterIterator::new(items.into_iter(), selection.predicate).collect();

                // Should pass - general casting allows string '30' to match integer 30
                assert!(matches!(results[0], FilterResult::Pass(_)));
            }
        }
    }
}
