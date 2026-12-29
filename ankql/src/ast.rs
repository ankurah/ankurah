use crate::error::ParseError;
use crate::selection::sql::generate_selection_sql;
pub use ankurah_core_types::{ComponentId, EntityId, PropertyId, PropertyPath, SystemComponent, SystemProperty, Value};
use ankurah_core_types::{ComponentStructDescriptor, Ref, ViewRef};
use serde::{Deserialize, Serialize};

mod stage;
pub use stage::{ComponentType, MembershipArgument, Parsed, ParsedComponentRef, Resolved, Stage};

/// A value of the current stage's type or a positional `?` awaiting substitution.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ValueOrPlaceholder<T> {
    Value(T),
    Placeholder,
}

impl<T> ValueOrPlaceholder<T> {
    pub fn as_value(&self) -> Option<&T> {
        match self {
            Self::Value(value) => Some(value),
            Self::Placeholder => None,
        }
    }
}

/// An expression whose references use stage `S`'s representations.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
// Serde impls shouldn't require Serialize on all Expr impls. Only Resolved needs it
#[serde(bound(
    serialize = "S::Path: Serialize, S::ComponentRef: Serialize",
    deserialize = "S::Path: Deserialize<'de>, S::ComponentRef: Deserialize<'de>"
))]
pub enum Expr<S: Stage> {
    Literal(Value),
    Path(S::Path),
    Predicate(Predicate<S>),
    InfixExpr { left: Box<Expr<S>>, operator: InfixOperator, right: Box<Expr<S>> },
    ExprList(Vec<Expr<S>>), // Handles lists like (1,2,3) in IN clauses
    Placeholder,
}

/// A parsed property reference, by name or by id.
#[derive(Debug, Clone, PartialEq)]
pub enum PathExpr {
    /// A property name and optional subpath, optionally qualified by the component declaring the property.
    ///
    /// Only `::` sets `component` during parsing. For compatibility, when a query returns
    /// only the component labeled `album`, the resolver treats `album.name` as `album::name`
    /// even if that component declares a property called `album`. In a multi-component
    /// query, `album.name` means the subpath `name` of the property `album`.
    Named {
        /// The component written before `::`: a model label, or the display name of a component the query returns.
        component: Option<String>,
        steps: Vec<String>,
    },
    /// A property given by id, and an optional JSON subpath below it. It has no text syntax.
    Id { property: PropertyId, subpath: Vec<String> },
}

impl PathExpr {
    pub fn simple(name: impl Into<String>) -> Self { Self::Named { component: None, steps: vec![name.into()] } }
}

impl std::fmt::Display for PathExpr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Named { component, steps } => {
                if let Some(component) = component {
                    write!(f, "{component}::")?;
                }
                write!(f, "{}", steps.join("."))
            }
            Self::Id { property, subpath } => {
                write!(f, "{property}")?;
                subpath.iter().try_for_each(|step| write!(f, ".{step}"))
            }
        }
    }
}

impl ankurah_core_types::Path for PathExpr {
    fn display_component(&self) -> Option<&str> {
        match self {
            Self::Named { component, .. } => component.as_deref(),
            Self::Id { .. } => None,
        }
    }

    fn display_property_id(&self) -> Option<PropertyId> {
        match self {
            Self::Named { .. } => None,
            Self::Id { property, .. } => Some(*property),
        }
    }

    fn display_steps(&self) -> impl Iterator<Item = &str> {
        match self {
            Self::Named { steps, .. } => steps,
            Self::Id { subpath, .. } => subpath,
        }
        .iter()
        .map(String::as_str)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
// Serde impls shouldn't require Serialize on all Expr impls. Only Resolved needs it
#[serde(bound(
    serialize = "S::Path: Serialize, S::ComponentRef: Serialize",
    deserialize = "S::Path: Deserialize<'de>, S::ComponentRef: Deserialize<'de>"
))]
pub struct Selection<S: Stage> {
    pub predicate: Predicate<S>,
    pub order_by: Option<Vec<OrderByItem<S>>>,
    pub limit: Option<u64>,
}

/// One sort key at stage `S`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
// Serde impls shouldn't require Serialize on all Expr impls. Only Resolved needs it
#[serde(bound(serialize = "S::Path: Serialize", deserialize = "S::Path: Deserialize<'de>"))]
pub struct OrderByItem<S: Stage> {
    pub path: S::Path,
    pub direction: OrderDirection,
}

impl<S: Stage> std::fmt::Display for OrderByItem<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        crate::selection::sql::write_path::<S>(&self.path, f)?;
        write!(
            f,
            " {}",
            match self.direction {
                OrderDirection::Asc => "ASC",
                OrderDirection::Desc => "DESC",
            }
        )
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum OrderDirection {
    Asc,
    Desc,
}

impl<S: Stage> std::fmt::Display for Selection<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.predicate)?;
        if let Some(order_by) = &self.order_by {
            write!(f, " ORDER BY ")?;
            for (i, item) in order_by.iter().enumerate() {
                if i > 0 {
                    write!(f, ", ")?;
                }
                write!(f, "{}", item)?;
            }
        }
        if let Some(limit) = self.limit {
            write!(f, " LIMIT {}", limit)?;
        }
        Ok(())
    }
}

// Backward compatibility
impl<S: Stage> From<Predicate<S>> for Selection<S> {
    fn from(predicate: Predicate<S>) -> Self { Selection { predicate, order_by: None, limit: None } }
}

impl<S: Stage> Selection<S> {
    /// Require this membership as well as the existing predicate, preserving order and limit.
    pub fn and_member_of(mut self, model: S::ComponentRef) -> Self {
        self.predicate = Predicate::And(Box::new(Predicate::member_of(model)), Box::new(self.predicate));
        self
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
// Serde impls shouldn't require Serialize on all Expr impls. Only Resolved needs it
#[serde(bound(
    serialize = "S::Path: Serialize, S::ComponentRef: Serialize",
    deserialize = "S::Path: Deserialize<'de>, S::ComponentRef: Deserialize<'de>"
))]
pub enum Predicate<S: Stage> {
    // TODO: make this `Comparison(Comparison)`, a struct that owns its operands, so that readers take that struct
    // rather than building a `Comparison` view of these fields.
    Comparison {
        left: Box<Expr<S>>,
        operator: ComparisonOperator,
        right: Box<Expr<S>>,
    },
    IsNull(Box<Expr<S>>),
    And(Box<Predicate<S>>, Box<Predicate<S>>),
    Or(Box<Predicate<S>>, Box<Predicate<S>>),
    Not(Box<Predicate<S>>),
    True,
    False,
    Placeholder,
    /// Whether the entity has this component, independently of its property values.
    /// A required `MEMBEROF` (at the root or under `AND` only) also provides context for
    /// resolving bare property names in the selection when no requested component declares them.
    MemberOf(#[serde(with = "bound_membership")] ValueOrPlaceholder<S::ComponentRef>),
}

// Existing wire and stored predicates encode the component ID directly, with no extra enum tag.
mod bound_membership {
    use super::ValueOrPlaceholder;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<T: Serialize, S: Serializer>(reference: &ValueOrPlaceholder<T>, serializer: S) -> Result<S::Ok, S::Error> {
        reference.as_value().ok_or_else(|| serde::ser::Error::custom("unbound MEMBEROF placeholder"))?.serialize(serializer)
    }

    pub fn deserialize<'de, T: Deserialize<'de>, D: Deserializer<'de>>(deserializer: D) -> Result<ValueOrPlaceholder<T>, D::Error> {
        T::deserialize(deserializer).map(ValueOrPlaceholder::Value)
    }
}

impl<S: Stage> std::fmt::Display for Predicate<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match generate_selection_sql(self, None) {
            Ok(sql) => write!(f, "{}", sql),
            Err(e) => write!(f, "SQL Error: {}", e),
        }
    }
}

impl Selection<Resolved> {
    /// Evaluate the selection with the given properties absent.
    pub fn assume_null(&self, absent: &[PropertyId]) -> Self {
        let order_by = match &self.order_by {
            None => None,
            Some(items) => {
                let retained: Vec<_> = items.iter().filter(|item| !absent.contains(&item.path.property_id())).cloned().collect();
                if retained.is_empty() {
                    None
                } else {
                    Some(retained)
                }
            }
        };

        Self { predicate: self.predicate.assume_null(absent), order_by, limit: self.limit }
    }

    /// Collect the durable property identities referenced by this selection.
    pub fn referenced_properties(&self) -> Vec<PropertyId> {
        let mut properties = self.predicate.referenced_properties();
        if let Some(order_by) = &self.order_by {
            for item in order_by {
                let id = item.path.property_id();
                if !properties.contains(&id) {
                    properties.push(id);
                }
            }
        }
        properties
    }
}

impl Expr<Resolved> {
    fn collect_referenced_properties(&self, properties: &mut Vec<PropertyId>) {
        match self {
            Expr::Path(path) => {
                let property = path.property_id();
                if !properties.contains(&property) {
                    properties.push(property);
                }
            }
            Expr::Predicate(predicate) => {
                for property in predicate.referenced_properties() {
                    if !properties.contains(&property) {
                        properties.push(property);
                    }
                }
            }
            Expr::InfixExpr { left, right, .. } => {
                left.collect_referenced_properties(properties);
                right.collect_referenced_properties(properties);
            }
            Expr::ExprList(expressions) => {
                for expression in expressions {
                    expression.collect_referenced_properties(properties);
                }
            }
            Expr::Literal(_) | Expr::Placeholder => {}
        }
    }
}

impl<S: Stage> Predicate<S> {
    /// Test membership in a specific component.
    pub fn member_of(component: S::ComponentRef) -> Self { Self::MemberOf(ValueOrPlaceholder::Value(component)) }

    /// Concrete component references mentioned by membership predicates, regardless of AND/OR/NOT.
    pub fn referenced_models(&self) -> std::collections::BTreeSet<S::ComponentRef> {
        self.walk(std::collections::BTreeSet::new(), &mut |mut models, predicate| {
            if let Self::MemberOf(ValueOrPlaceholder::Value(model)) = predicate {
                models.insert(model.clone());
            }
            models
        })
    }

    /// The memberships every match must have: each `MEMBEROF` reached from the root through `AND` only. One under
    /// `OR` or `NOT` requires nothing.
    pub fn required_memberships(&self) -> Vec<&S::ComponentRef> {
        match self {
            Self::And(left, right) => [left.required_memberships(), right.required_memberships()].concat(),
            Self::MemberOf(ValueOrPlaceholder::Value(component)) => vec![component],
            _ => Vec::new(),
        }
    }

    /// Visit predicates depth-first, starting with `self`. Walk the left side of `AND` and `OR` before
    /// the right, and follow `NOT` into its operand.
    /// Each visit receives the previous visit's result, starting with `accumulator`. Returns the final result.
    /// Comparisons and `IS NULL` are leaves, even when their expressions contain predicates.
    pub fn walk<T, F>(&self, accumulator: T, visitor: &mut F) -> T
    where F: FnMut(T, &Predicate<S>) -> T {
        let accumulator = visitor(accumulator, self);
        match self {
            Predicate::And(left, right) | Predicate::Or(left, right) => {
                let accumulator = left.walk(accumulator, visitor);
                right.walk(accumulator, visitor)
            }
            Predicate::Not(inner) => inner.walk(accumulator, visitor),
            _ => accumulator,
        }
    }
}

impl Predicate<Parsed> {
    /// Collect distinct typed `MEMBEROF` descriptors in first-use order, including those under `NOT` and `OR`.
    /// IDs and labels have no descriptor. A missing membership argument is an error.
    pub fn component_descriptors(&self) -> Result<Vec<&'static ComponentStructDescriptor>, ParseError> {
        let mut seen = std::collections::BTreeSet::new();
        self.walk(Ok(Vec::new()), &mut |result, predicate| {
            let mut components = result?;
            match predicate {
                Self::MemberOf(ValueOrPlaceholder::Value(ParsedComponentRef::Declaration(component))) => {
                    if seen.insert(*component) {
                        components.push(*component);
                    }
                }
                Self::MemberOf(ValueOrPlaceholder::Placeholder) => return Err(ParseError::MissingOperand("MEMBEROF")),
                _ => {}
            }
            Ok(components)
        })
    }
}

impl<S: Stage> Predicate<S>
where S::ComponentRef: TryFrom<Expr<S>, Error = ParseError>
{
    pub fn populate<I, V, E>(self, values: I) -> Result<Predicate<S>, ParseError>
    where
        I: IntoIterator<Item = V>,
        V: TryInto<Expr<S>, Error = E>,
        E: Into<ParseError>,
    {
        let mut values_iter = values.into_iter();
        let result = self.populate_recursive(&mut values_iter)?;

        if values_iter.next().is_some() {
            return Err(ParseError::InvalidPredicate("Too many values provided for placeholders".to_string()));
        }

        Ok(result)
    }

    fn populate_recursive<I, V, E>(self, values: &mut I) -> Result<Predicate<S>, ParseError>
    where
        I: Iterator<Item = V>,
        V: TryInto<Expr<S>, Error = E>,
        E: Into<ParseError>,
    {
        match self {
            Predicate::Comparison { left, operator, right } => Ok(Predicate::Comparison {
                left: Box::new(left.populate_recursive(values)?),
                operator,
                right: Box::new(right.populate_recursive(values)?),
            }),
            Predicate::And(left, right) => {
                Ok(Predicate::And(Box::new(left.populate_recursive(values)?), Box::new(right.populate_recursive(values)?)))
            }
            Predicate::Or(left, right) => {
                Ok(Predicate::Or(Box::new(left.populate_recursive(values)?), Box::new(right.populate_recursive(values)?)))
            }
            Predicate::Not(pred) => Ok(Predicate::Not(Box::new(pred.populate_recursive(values)?))),
            Predicate::IsNull(expr) => Ok(Predicate::IsNull(Box::new(expr.populate_recursive(values)?))),
            Predicate::MemberOf(ValueOrPlaceholder::Placeholder) => {
                let value = values.next().ok_or(ParseError::MissingOperand("MEMBEROF"))?;
                let argument = value.try_into().map_err(Into::into)?;
                Ok(Predicate::member_of(S::ComponentRef::try_from(argument)?))
            }
            Predicate::MemberOf(model) => Ok(Predicate::MemberOf(model)),
            Predicate::True => Ok(Predicate::True),
            Predicate::False => Ok(Predicate::False),
            Predicate::Placeholder => Err(ParseError::InvalidPredicate("Placeholder must be transformed before population".to_string())),
        }
    }
}

impl Predicate<Resolved> {
    pub fn referenced_properties(&self) -> Vec<PropertyId> {
        self.walk(Vec::new(), &mut |mut properties, pred| {
            match pred {
                Predicate::Comparison { left, right, .. } => {
                    for expr in [&**left, &**right] {
                        expr.collect_referenced_properties(&mut properties);
                    }
                }
                Predicate::IsNull(expr) => expr.collect_referenced_properties(&mut properties),
                _ => {}
            }
            properties
        })
    }

    pub fn assume_null(&self, absent: &[PropertyId]) -> Self {
        match self {
            Predicate::Comparison { left, operator, right } => {
                let has_absent = match (&**left, &**right) {
                    (Expr::Path(path), _) | (_, Expr::Path(path)) => absent.contains(&path.property_id()),
                    _ => false,
                };

                if has_absent {
                    Predicate::False
                } else {
                    Predicate::Comparison { left: left.clone(), operator: operator.clone(), right: right.clone() }
                }
            }
            Predicate::IsNull(expr) => {
                if matches!(&**expr, Expr::Path(path) if absent.contains(&path.property_id())) {
                    Predicate::True
                } else {
                    Predicate::IsNull(expr.clone())
                }
            }
            Predicate::And(left, right) => {
                let left = left.assume_null(absent);
                let right = right.assume_null(absent);

                match (&left, &right) {
                    (Predicate::False, _) | (_, Predicate::False) => Predicate::False,
                    (Predicate::True, Predicate::True) => Predicate::True,
                    (Predicate::True, p) | (p, Predicate::True) => p.clone(),
                    _ => Predicate::And(Box::new(left), Box::new(right)),
                }
            }
            Predicate::Or(left, right) => {
                let left = left.assume_null(absent);
                let right = right.assume_null(absent);

                match (&left, &right) {
                    (Predicate::True, _) | (_, Predicate::True) => Predicate::True,
                    (Predicate::False, Predicate::False) => Predicate::False,
                    (Predicate::False, p) | (p, Predicate::False) => p.clone(),
                    _ => Predicate::Or(Box::new(left), Box::new(right)),
                }
            }
            Predicate::Not(pred) => {
                let inner = pred.assume_null(absent);
                match inner {
                    Predicate::True => Predicate::False,
                    Predicate::False => Predicate::True,
                    _ => Predicate::Not(Box::new(inner)),
                }
            }
            Predicate::MemberOf(model) => Predicate::MemberOf(*model),
            Predicate::True => Predicate::True,
            Predicate::False => Predicate::False,
            Predicate::Placeholder => Predicate::Placeholder,
        }
    }
}

impl<S: Stage> Expr<S>
where S::ComponentRef: TryFrom<Expr<S>, Error = ParseError>
{
    fn populate_recursive<I, V, E>(self, values: &mut I) -> Result<Expr<S>, ParseError>
    where
        I: Iterator<Item = V>,
        V: TryInto<Expr<S>, Error = E>,
        E: Into<ParseError>,
    {
        match self {
            Expr::Placeholder => match values.next() {
                Some(value) => Ok(value.try_into().map_err(|e| e.into())?),
                None => Err(ParseError::InvalidPredicate("Not enough values provided for placeholders".to_string())),
            },
            Expr::Literal(lit) => Ok(Expr::Literal(lit)),
            Expr::Path(path) => Ok(Expr::Path(path)),
            Expr::Predicate(pred) => Ok(Expr::Predicate(pred.populate_recursive(values)?)),
            Expr::InfixExpr { left, operator, right } => Ok(Expr::InfixExpr {
                left: Box::new(left.populate_recursive(values)?),
                operator,
                right: Box::new(right.populate_recursive(values)?),
            }),
            Expr::ExprList(exprs) => {
                let mut populated_exprs = Vec::new();
                for expr in exprs {
                    populated_exprs.push(expr.populate_recursive(values)?);
                }
                Ok(Expr::ExprList(populated_exprs))
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub enum ComparisonOperator {
    Equal,              // =
    NotEqual,           // <> or !=
    GreaterThan,        // >
    GreaterThanOrEqual, // >=
    LessThan,           // <
    LessThanOrEqual,    // <=
    In,                 // IN
    Between,            // BETWEEN
}

impl ComparisonOperator {
    /// The operator that holds with the operands the other way round: `5 < x` holds exactly when `x > 5`. None for
    /// IN and BETWEEN, whose operands cannot change places.
    pub fn converse(&self) -> Option<Self> {
        match self {
            Self::Equal => Some(Self::Equal),
            Self::NotEqual => Some(Self::NotEqual),
            Self::GreaterThan => Some(Self::LessThan),
            Self::GreaterThanOrEqual => Some(Self::LessThanOrEqual),
            Self::LessThan => Some(Self::GreaterThan),
            Self::LessThanOrEqual => Some(Self::GreaterThanOrEqual),
            Self::In | Self::Between => None,
        }
    }
}

/// The operands and operator of a `Predicate::Comparison`, borrowed from it.
#[derive(Debug, Clone, PartialEq)]
pub struct Comparison<'a, S: Stage> {
    pub left: &'a Expr<S>,
    pub operator: ComparisonOperator,
    pub right: &'a Expr<S>,
}

impl<'a, S: Stage> TryFrom<&'a Predicate<S>> for Comparison<'a, S> {
    /// The predicate, which is not a comparison.
    type Error = &'a Predicate<S>;

    fn try_from(predicate: &'a Predicate<S>) -> Result<Self, Self::Error> {
        match predicate {
            Predicate::Comparison { left, operator, right } => Ok(Comparison { left, operator: *operator, right }),
            other => Err(other),
        }
    }
}

impl<'a, S: Stage> Comparison<'a, S> {
    /// The path, the operator as it reads from the path, and the literal, for a path compared with a literal
    /// whichever side the path is written on: `5 < x` gives `x`, `>`, `5`. None for any other comparison, and for an
    /// IN or BETWEEN with its path second, which has no converse.
    pub fn path_op_lit(self) -> Option<(&'a S::Path, ComparisonOperator, &'a Value)> {
        match (self.left, self.right) {
            (Expr::Path(path), Expr::Literal(value)) => Some((path, self.operator, value)),
            (Expr::Literal(value), Expr::Path(path)) => Some((path, self.operator.converse()?, value)),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum InfixOperator {
    Add,
    Subtract,
    Multiply,
    Divide,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::parse_selection;

    /// `5 < x` reads from `x` as `x > 5`; a comparison of two paths, of two literals, or an IN with its path second,
    /// does not read from a path.
    #[test]
    fn a_comparison_reads_alike_from_its_path_written_either_way_round() {
        let read = |source: &str| {
            let predicate = parse_selection(source).unwrap().predicate;
            let read = Comparison::try_from(&predicate).ok().and_then(Comparison::path_op_lit);
            read.map(|(path, operator, value)| (path.clone(), operator, value.clone()))
        };
        for (path_first, literal_first) in
            [("x = 5", "5 = x"), ("x != 5", "5 != x"), ("x > 5", "5 < x"), ("x >= 5", "5 <= x"), ("x < 5", "5 > x"), ("x <= 5", "5 >= x")]
        {
            assert!(read(path_first).is_some(), "{path_first}");
            assert_eq!(read(literal_first), read(path_first), "{literal_first}");
        }
        for source in ["x < y", "1 < 2", "'a' IN x", "TRUE"] {
            assert_eq!(read(source), None, "{source}");
        }
    }

    fn prop_id(name: &str) -> EntityId {
        let mut bytes = [0u8; 32];
        let n = name.as_bytes();
        let len = n.len().min(32);
        bytes[..len].copy_from_slice(&n[..len]);
        EntityId::from_bytes(bytes)
    }

    fn cmp(name: &str) -> Predicate<Resolved> {
        Predicate::Comparison {
            left: Box::new(Expr::Path(PropertyPath::registered(prop_id(name), name, vec![]))),
            operator: ComparisonOperator::Equal,
            right: Box::new(Expr::Literal(Value::String("x".to_string()))),
        }
    }

    fn absent(names: &[&str]) -> Vec<PropertyId> { names.iter().map(|n| PropertyId::EntityId(prop_id(n))).collect() }

    #[test]
    fn single_comparison_absent_handling() {
        // Any comparison against an absent property collapses to FALSE.
        assert_eq!(cmp("status").assume_null(&absent(&["status"])), Predicate::False);
        // IS NULL against an absent property is TRUE.
        let is_null = Predicate::IsNull(Box::new(Expr::Path(PropertyPath::registered(prop_id("status"), "status", vec![]))));
        assert_eq!(is_null.assume_null(&absent(&["status"])), Predicate::True);
        // An unrelated absent property leaves the comparison intact.
        assert_eq!(cmp("role").assume_null(&absent(&["other"])), cmp("role"));
    }

    #[test]
    fn nested_predicate_absent_handling() {
        // alpha AND (beta OR charlie)
        let input = Predicate::And(Box::new(cmp("alpha")), Box::new(Predicate::Or(Box::new(cmp("beta")), Box::new(cmp("charlie")))));
        // charlie absent: (beta OR FALSE) -> beta, so alpha AND beta.
        assert_eq!(input.assume_null(&absent(&["charlie"])), Predicate::And(Box::new(cmp("alpha")), Box::new(cmp("beta"))));
        // beta and charlie absent: (FALSE OR FALSE) -> FALSE, so alpha AND FALSE -> FALSE.
        assert_eq!(input.assume_null(&absent(&["beta", "charlie"])), Predicate::False);
        // alpha absent: FALSE AND _ -> FALSE.
        assert_eq!(input.assume_null(&absent(&["alpha"])), Predicate::False);
        // Unrelated absent property: unchanged.
        assert_eq!(input.assume_null(&absent(&["other"])), input);
    }

    #[test]
    fn test_populate_single_placeholder() {
        let selection = parse_selection("name = ?").unwrap();
        let populated = selection.predicate.populate(vec!["Alice"]).unwrap();

        let expected = Predicate::Comparison {
            left: Box::new(Expr::Path(PathExpr::simple("name".to_string()))),
            operator: ComparisonOperator::Equal,
            right: Box::new(Expr::Literal(Value::String("Alice".to_string()))),
        };

        assert_eq!(populated, expected);
    }

    #[test]
    fn test_populate_multiple_placeholders() {
        let selection = parse_selection("age > ? AND name = ?").unwrap();
        let values: Vec<Expr<Parsed>> = vec![25i64.into(), "Bob".into()];
        let populated = selection.predicate.populate(values).unwrap();

        let expected = Predicate::And(
            Box::new(Predicate::Comparison {
                left: Box::new(Expr::Path(PathExpr::simple("age".to_string()))),
                operator: ComparisonOperator::GreaterThan,
                right: Box::new(Expr::Literal(Value::I64(25))),
            }),
            Box::new(Predicate::Comparison {
                left: Box::new(Expr::Path(PathExpr::simple("name".to_string()))),
                operator: ComparisonOperator::Equal,
                right: Box::new(Expr::Literal(Value::String("Bob".to_string()))),
            }),
        );

        assert_eq!(populated, expected);
    }

    #[test]
    fn test_populate_in_clause() {
        let selection = parse_selection("status IN (?, ?, ?)").unwrap();
        let populated = selection.predicate.populate(vec!["active", "pending", "review"]).unwrap();

        let expected = Predicate::Comparison {
            left: Box::new(Expr::Path(PathExpr::simple("status".to_string()))),
            operator: ComparisonOperator::In,
            right: Box::new(Expr::ExprList(vec![
                Expr::Literal(Value::String("active".to_string())),
                Expr::Literal(Value::String("pending".to_string())),
                Expr::Literal(Value::String("review".to_string())),
            ])),
        };

        assert_eq!(populated, expected);
    }

    #[test]
    fn test_populate_mixed_types() {
        let selection = parse_selection("active = ? AND score > ? AND name = ?").unwrap();
        let values: Vec<Expr<Parsed>> = vec![true.into(), 95.5f64.into(), "Charlie".into()];
        let populated = selection.predicate.populate(values).unwrap();

        // Verify the structure is correct
        if let Predicate::And(left, right) = populated {
            if let Predicate::And(inner_left, inner_right) = *left {
                // Check boolean value
                if let Predicate::Comparison { right: val, .. } = *inner_left {
                    assert_eq!(*val, Expr::Literal(Value::Bool(true)));
                }
                // Check float value
                if let Predicate::Comparison { right: val, .. } = *inner_right {
                    assert_eq!(*val, Expr::Literal(Value::F64(95.5)));
                }
            }
            // Check string value
            if let Predicate::Comparison { right: val, .. } = *right {
                assert_eq!(*val, Expr::Literal(Value::String("Charlie".to_string())));
            }
        }
    }

    #[test]
    fn test_populate_too_few_values() {
        let selection = parse_selection("name = ? AND age = ?").unwrap();
        let result = selection.predicate.populate(vec!["Alice"]);

        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("Not enough values"));
    }

    #[test]
    fn test_populate_too_many_values() {
        let selection = parse_selection("name = ?").unwrap();
        let result = selection.predicate.populate(vec!["Alice", "Bob"]);

        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("Too many values"));
    }

    #[test]
    fn test_populate_no_placeholders() {
        let selection = parse_selection("name = 'Alice'").unwrap();
        let populated = selection.clone().predicate.populate(Vec::<String>::new()).unwrap();

        // Should be unchanged
        assert_eq!(populated, selection.predicate);
    }

    // -- Resolved property references --

    /// A Selection whose predicate compares a resolved registered property
    /// (id `[7; 32]`) against a literal.
    fn identifier_selection(name: &str, subpath: Vec<&str>) -> Selection<Resolved> {
        Selection {
            predicate: Predicate::Comparison {
                left: Box::new(Expr::Path(PropertyPath::registered(
                    EntityId::from_bytes([7u8; 32]),
                    name,
                    subpath.into_iter().map(|s| s.to_string()).collect(),
                ))),
                operator: ComparisonOperator::Equal,
                right: Box::new(Expr::Literal(Value::String("US".to_string()))),
            },
            order_by: None,
            limit: None,
        }
    }

    /// The durable identity of the property [`identifier_selection`] builds.
    fn identifier_selection_id() -> PropertyId { PropertyId::EntityId(EntityId::from_bytes([7u8; 32])) }

    #[test]
    fn identifier_selection_bincode_roundtrip() {
        for selection in [identifier_selection("name", vec![]), identifier_selection("licensing", vec!["territory"])] {
            let bytes = bincode::serialize(&selection).expect("serialize");
            let decoded: Selection<Resolved> = bincode::deserialize(&bytes).expect("deserialize");
            assert_eq!(decoded, selection);
        }
    }

    #[test]
    fn resolved_order_by_bincode_roundtrip() {
        let property = EntityId::from_bytes([9u8; 32]);
        let mut selection = identifier_selection("score", vec![]);
        selection.order_by =
            Some(vec![OrderByItem { path: PropertyPath::registered(property, "score", vec![]), direction: OrderDirection::Desc }]);

        let bytes = bincode::serialize(&selection).expect("serialize");
        let decoded: Selection<Resolved> = bincode::deserialize(&bytes).expect("deserialize");
        assert_eq!(decoded, selection);
    }

    #[test]
    fn identifier_selection_json_roundtrip() {
        for selection in [identifier_selection("name", vec![]), identifier_selection("licensing", vec!["rights", "holder"])] {
            let json = serde_json::to_string(&selection).expect("to_json");
            let decoded: Selection<Resolved> = serde_json::from_str(&json).expect("from_json");
            assert_eq!(decoded, selection);
        }
    }

    #[test]
    fn identifier_assume_null_keys_on_identity_not_subpath() {
        let id_pred = identifier_selection("licensing", vec!["territory"]).predicate;

        assert_eq!(id_pred.assume_null(&[identifier_selection_id()]), Predicate::False);
        assert_eq!(id_pred.assume_null(&[PropertyId::EntityId(EntityId::from_bytes([8u8; 32]))]), id_pred);
    }

    #[test]
    fn assume_null_drops_a_sort_on_an_absent_property() {
        let mut selection = identifier_selection("status", vec![]);
        let absent_property = EntityId::from_bytes([9u8; 32]);
        selection.order_by = Some(vec![
            OrderByItem { path: PropertyPath::registered(absent_property, "score", vec![]), direction: OrderDirection::Asc },
            OrderByItem { path: PropertyPath::id(), direction: OrderDirection::Asc },
        ]);

        let folded = selection.assume_null(&[PropertyId::EntityId(absent_property)]);
        assert_eq!(folded.order_by, Some(vec![OrderByItem { path: PropertyPath::id(), direction: OrderDirection::Asc }]));
    }

    #[test]
    fn identifier_referenced_properties_returns_identity() {
        let id_sel = identifier_selection("licensing", vec!["territory"]);
        assert_eq!(id_sel.referenced_properties(), vec![identifier_selection_id()]);
        assert_eq!(identifier_selection("status", vec![]).referenced_properties(), vec![identifier_selection_id()]);
    }

    #[test]
    fn referenced_properties_descends_into_lists() {
        let left = PropertyPath::registered(prop_id("status"), "status", vec![]);
        let listed = PropertyPath::registered(prop_id("alias"), "alias", vec![]);
        let selection = Selection {
            predicate: Predicate::Comparison {
                left: Box::new(Expr::Path(left)),
                operator: ComparisonOperator::In,
                right: Box::new(Expr::ExprList(vec![Expr::Path(listed)])),
            },
            order_by: None,
            limit: None,
        };

        assert_eq!(
            selection.referenced_properties(),
            vec![PropertyId::EntityId(prop_id("status")), PropertyId::EntityId(prop_id("alias"))]
        );
    }

    #[test]
    fn ids_cast_to_a_property_of_the_entity_and_a_membership() {
        let property = PropertyId::EntityId(EntityId::from_bytes([7; 32]));
        let component = ComponentId::EntityId(EntityId::from_bytes([8; 32]));
        let membership = Predicate::<Parsed>::member_of(ParsedComponentRef::Id(component));

        assert_eq!(Expr::<Parsed>::from(property), Expr::Path(PathExpr::Id { property, subpath: vec![] }));
        assert_eq!(Predicate::<Parsed>::from(component), membership);
        assert_eq!(Expr::<Parsed>::from(component), Expr::Predicate(membership));
    }

    #[test]
    fn a_path_without_a_label_displays_its_property_id() {
        let registered = PropertyId::EntityId(EntityId::from_bytes([7; 32]));
        let path = PathExpr::Id { property: registered, subpath: vec!["a".into(), "b".into()] };
        assert_eq!(path.to_string(), format!("{registered}.a.b"));

        let selection = Selection::<Parsed> {
            predicate: Predicate::Comparison {
                left: Box::new(Expr::Path(path.clone())),
                operator: ComparisonOperator::Equal,
                right: Box::new(Expr::Literal(Value::I64(1))),
            },
            order_by: Some(vec![OrderByItem {
                path: PathExpr::Id { property: registered, subpath: vec![] },
                direction: OrderDirection::Desc,
            }]),
            limit: None,
        };
        assert_eq!(selection.to_string(), format!("\"{registered}\".\"a\".\"b\" = 1 ORDER BY \"{registered}\" DESC"));

        for property in [PropertyId::Id, PropertyId::System(SystemProperty::Name)] {
            let text = Predicate::<Parsed>::IsNull(Box::new(property.into())).to_string();
            assert_eq!(text, format!("(\"{property}\" IS NULL)"));
        }
    }

    #[test]
    fn identifier_display_matches_path() {
        let ident = PropertyPath::registered(EntityId::from_bytes([1u8; 32]), "licensing", vec!["territory".to_string()]);
        assert_eq!(ident.to_string(), "licensing.territory");
        assert_eq!(
            ident.to_string(),
            PathExpr::Named { component: None, steps: vec!["licensing".to_string(), "territory".to_string()] }.to_string()
        );

        let simple = PropertyPath::registered(EntityId::from_bytes([1u8; 32]), "status", vec![]);
        assert_eq!(simple.to_string(), "status");
    }
}

// From implementations for single values that wrap them in Expr::Literal
impl<S: Stage> From<String> for Expr<S> {
    fn from(s: String) -> Expr<S> { Expr::Literal(Value::String(s)) }
}

impl<S: Stage> From<&str> for Expr<S> {
    fn from(s: &str) -> Expr<S> { Expr::Literal(Value::String(s.to_string())) }
}

impl<S: Stage> From<i64> for Expr<S> {
    fn from(i: i64) -> Expr<S> { Expr::Literal(Value::I64(i)) }
}

impl<S: Stage> From<f64> for Expr<S> {
    fn from(f: f64) -> Expr<S> { Expr::Literal(Value::F64(f)) }
}

impl<S: Stage> From<bool> for Expr<S> {
    fn from(b: bool) -> Expr<S> { Expr::Literal(Value::Bool(b)) }
}

impl<S: Stage> From<Value> for Expr<S> {
    fn from(value: Value) -> Expr<S> { Expr::Literal(value) }
}

impl<S: Stage> From<EntityId> for Expr<S> {
    fn from(id: EntityId) -> Self { Expr::Literal(Value::Ref(id)) }
}

impl<S: Stage> From<&EntityId> for Expr<S> {
    fn from(id: &EntityId) -> Self { Expr::Literal(Value::Ref(*id)) }
}

/// That property of the entity.
impl From<PropertyId> for Expr<Parsed> {
    fn from(property: PropertyId) -> Self { Expr::Path(PathExpr::Id { property, subpath: Vec::new() }) }
}

impl From<&PropertyId> for Expr<Parsed> {
    fn from(property: &PropertyId) -> Self { (*property).into() }
}

/// Whether the entity is a member of that component.
impl From<ComponentId> for Predicate<Parsed> {
    fn from(component: ComponentId) -> Self { Predicate::member_of(ParsedComponentRef::Id(component)) }
}

impl From<&ComponentId> for Predicate<Parsed> {
    fn from(component: &ComponentId) -> Self { (*component).into() }
}

/// Whether the entity is a member of that component, as an expression.
impl<C: MembershipArgument> From<C> for Expr<Parsed> {
    fn from(component: C) -> Self { Expr::Predicate(Predicate::member_of(component.component_ref())) }
}

impl From<ComponentId> for Expr<Resolved> {
    fn from(id: ComponentId) -> Self { Expr::Predicate(Predicate::member_of(id)) }
}

/// Labels are accepted in legacy query text, never as positional arguments.
impl TryFrom<Expr<Parsed>> for ParsedComponentRef {
    type Error = ParseError;

    fn try_from(argument: Expr<Parsed>) -> Result<Self, Self::Error> {
        match argument {
            Expr::Predicate(Predicate::MemberOf(ValueOrPlaceholder::Value(component @ (Self::Id(_) | Self::Declaration(_))))) => {
                Ok(component)
            }
            _ => Err(ParseError::InvalidPredicate("MEMBEROF expects a component or ComponentId".into())),
        }
    }
}

impl<S: Stage<ComponentRef = ComponentId>> TryFrom<Expr<S>> for ComponentId {
    type Error = ParseError;

    fn try_from(argument: Expr<S>) -> Result<Self, Self::Error> {
        match argument {
            Expr::Predicate(Predicate::MemberOf(ValueOrPlaceholder::Value(id))) => Ok(id),
            _ => Err(ParseError::InvalidPredicate("MEMBEROF expects a ComponentId".into())),
        }
    }
}

// These create Expr::ExprList for use in IN clauses
impl<S: Stage, T> From<Vec<T>> for Expr<S>
where T: Into<Expr<S>>
{
    fn from(vec: Vec<T>) -> Self { Expr::ExprList(vec.into_iter().map(|item| item.into()).collect()) }
}

impl<S: Stage, T, const N: usize> From<[T; N]> for Expr<S>
where T: Into<Expr<S>>
{
    fn from(arr: [T; N]) -> Self { Expr::ExprList(arr.into_iter().map(|item| item.into()).collect()) }
}

impl<S: Stage, T> From<&[T]> for Expr<S>
where T: Into<Expr<S>> + Clone
{
    fn from(slice: &[T]) -> Self { Expr::ExprList(slice.iter().map(|item| item.clone().into()).collect()) }
}

impl<S: Stage, T, const N: usize> From<&[T; N]> for Expr<S>
where T: Into<Expr<S>> + Clone
{
    fn from(arr: &[T; N]) -> Self { Expr::ExprList(arr.iter().map(|item| item.clone().into()).collect()) }
}

impl<T, S: Stage> From<Ref<T>> for Expr<S> {
    fn from(reference: Ref<T>) -> Self { Expr::Literal(reference.target().into()) }
}
impl<T, S: Stage> From<&Ref<T>> for Expr<S> {
    fn from(reference: &Ref<T>) -> Self { (*reference).into() }
}

impl<T, R, S: Stage> From<ViewRef<T, R>> for Expr<S> {
    fn from(reference: ViewRef<T, R>) -> Self { (*reference).into() }
}
impl<T, R, S: Stage> From<&ViewRef<T, R>> for Expr<S> {
    fn from(reference: &ViewRef<T, R>) -> Self { (**reference).into() }
}

#[cfg(test)]
mod reference_tests {
    use super::*;
    use ankurah_core_types::{LocalRefScope, RefResolver, RefTarget, StreamId};

    #[test]
    fn view_ref_placeholders_use_the_target_without_resolving() -> Result<(), ParseError> {
        struct NoLookup;
        impl RefResolver<()> for NoLookup {
            type Output = ();
            type Future = std::future::Ready<Self::Output>;
            fn resolve_ref(&self, _: Ref<()>) -> Self::Future { panic!("a placeholder must not resolve the reference") }
        }

        let predicate = crate::parser::parse_selection("artist = ?")?.predicate;
        let id = EntityId::from_bytes([8; 32]);
        let artist = ViewRef::new(Ref::new(id), NoLookup);
        let expected = predicate.clone().populate([id])?;
        assert_eq!(predicate.clone().populate([&artist])?, expected);
        assert_eq!(predicate.clone().populate([artist])?, expected);

        let slot = RefTarget::IdentifiedStream { id: StreamId::random(), index: 0 };
        let anonymous = ViewRef::new(Ref::from_target(slot), NoLookup);
        let expected = predicate.clone().populate([Value::from(slot)])?;
        assert_eq!(predicate.clone().populate([&anonymous])?, expected);
        assert_eq!(predicate.populate([anonymous])?, expected);
        Ok(())
    }

    #[test]
    fn populate_preserves_mixed_reference_targets_in_an_in_clause() -> Result<(), ParseError> {
        let predicate = crate::parser::parse_selection("artist IN (?, ?)")?.predicate;
        let ids = [EntityId::from_bytes([1; 32]), EntityId::from_bytes([2; 32])];
        let [a, b] = ids.map(Ref::<()>::new);
        let local = Ref::from_target(RefTarget::Local { scope: LocalRefScope::new(), index: 0 });
        assert_eq!(predicate.clone().populate([&a, &b])?, predicate.clone().populate(ids)?);
        assert_eq!(predicate.clone().populate([a, local])?, predicate.populate([Value::Ref(ids[0]), Value::from(local.target())])?);
        Ok(())
    }
}
