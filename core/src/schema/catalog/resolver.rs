//! Resolves property names to durable identities and canonical values.

use crate::schema::{ComponentDescriptorExt, StructPropertyExt};
use ankql::ast::{
    Expr, OrderByItem, Parsed, ParsedComponentRef, PathExpr, Predicate, PropertyPath, Resolved, Selection, ValueOrPlaceholder,
};
use ankurah_proto::{ComponentId, EntityId, PropertyId, SystemComponent, SystemProperty};
use thiserror::Error;

use super::SysPropertyRow;
use crate::component::RequestedComponent;
use crate::internal::prelude::*;
use crate::value::ValueType;

mod component_scope;
pub(crate) use component_scope::validate_selection_names;
pub use component_scope::ComponentScopeError;
use component_scope::{locate_property, locate_sort_key, ComponentNames, ComponentRef, ComponentScope, QueryComponent};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolvedProperty {
    pub id: PropertyId,
    pub value_type: ValueType,
}

/// A registered property's name and value type, as the catalog records them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PropertyRecord {
    pub name: String,
    pub value_type: ValueType,
}

impl PropertyRecord {
    /// What the catalog row of `property` records of it, for a selection that gives the property by id.
    pub(crate) fn from_row(property: EntityId, row: &SysPropertyRow) -> Result<Self, ModelResolutionError> {
        // The value type is read from the property's own record, which belongs to the system property component.
        let value_type = recorded_value_type(row, &ComponentId::System(SystemComponent::Property), &PropertyId::EntityId(property))?;
        Ok(Self { name: row.name.clone(), value_type })
    }
}

#[derive(Debug, Error)]
pub enum ModelResolutionError {
    #[error(transparent)]
    Catalog(#[from] RetrievalError),
    #[error("unknown model '{0}'")]
    UnknownModel(String),
    #[error("property lookup for '{name}' in model '{model}' failed: {message}")]
    Lookup { model: ComponentId, name: String, message: String },
    #[error("unknown property '{name}' in model '{model}'")]
    UnknownProperty { model: ComponentId, name: String },
    #[error(transparent)]
    ComponentScope(#[from] ComponentScopeError),
    /// `model` is the component the property was found in, and none for a property given by id.
    #[error("unsupported subpath '{path}'{}: {reason}", in_model(.model))]
    UnsupportedSubpath { model: Option<ComponentId>, path: String, reason: String },
    /// `model` is the component the property was found in, and none for a property given by id.
    #[error("comparison canonicalization{} failed: {message}", in_model(.model))]
    Canonicalization { model: Option<ComponentId>, message: String },
    #[error("value-type lookup for property '{property}' in model '{model}' failed: {message}")]
    ValueTypeLookup { model: ComponentId, property: PropertyId, message: String },
}

fn in_model(model: &Option<ComponentId>) -> String { model.map_or_else(String::new, |model| format!(" in model '{model}'")) }

impl From<ModelResolutionError> for RetrievalError {
    fn from(error: ModelResolutionError) -> Self {
        match error {
            ModelResolutionError::Catalog(error) => error,
            ModelResolutionError::ComponentScope(error) => Self::ComponentScope(error),
            other => Self::Other(other.to_string()),
        }
    }
}

pub trait ModelResolver {
    /// Look up a model by label: for `memberof`, for a `Component::` qualifier that names no component of the
    /// selection by display name, and for a leading dotted label (`album.name`) in a one-model selection.
    fn resolve_model(&self, _name: &str) -> Result<Option<ComponentId>, ModelResolutionError> { Ok(None) }

    /// A declaration needs the node's own binding, even when a label also exists in the catalog.
    fn resolve_declaration(&self, schema: &'static ComponentStructDescriptor) -> Result<ComponentId, ModelResolutionError> {
        Err(RetrievalError::UnboundDeclaration { label: schema.label.into() }.into())
    }

    fn resolve_property(&self, model: &ComponentId, name: &str) -> Result<Option<ResolvedProperty>, ModelResolutionError>;

    /// Optional local metadata for displaying a property and coercing comparison literals.
    fn property_record(&self, _property: &EntityId) -> Result<Option<PropertyRecord>, ModelResolutionError> { Ok(None) }
}

/// Canonical types for the bootstrap system properties, which have no catalog rows.
pub(crate) fn system_property_value_type(property: SystemProperty) -> ValueType {
    match property {
        SystemProperty::Label => ValueType::String,
        SystemProperty::Name => ValueType::String,
        SystemProperty::MintedFor => ValueType::Ref,
        SystemProperty::Backend => ValueType::String,
        SystemProperty::ValueType => ValueType::String,
        SystemProperty::TargetModel => ValueType::Ref,
        SystemProperty::Model => ValueType::Ref,
        SystemProperty::Property => ValueType::Ref,
        SystemProperty::Optional => ValueType::Bool,
    }
}

/// The value type a registered property's catalog row records; an unparseable one is refused as read for `property`
/// in `model`.
pub(super) fn recorded_value_type(
    row: &SysPropertyRow,
    model: &ComponentId,
    property: &PropertyId,
) -> Result<ValueType, ModelResolutionError> {
    ValueType::from_property_str(&row.value_type).ok_or_else(|| ModelResolutionError::ValueTypeLookup {
        model: *model,
        property: *property,
        message: format!("unparseable registered type '{}'", row.value_type),
    })
}

pub(crate) fn resolve_system_property(model: SystemComponent, name: &str) -> Option<SystemProperty> {
    match (model, name) {
        (SystemComponent::Model, "label") => Some(SystemProperty::Label),
        (SystemComponent::Model, "name") => Some(SystemProperty::Name),
        (SystemComponent::Property, "name") => Some(SystemProperty::Name),
        (SystemComponent::Property, "minted_for") => Some(SystemProperty::MintedFor),
        (SystemComponent::Property, "backend") => Some(SystemProperty::Backend),
        (SystemComponent::Property, "value_type") => Some(SystemProperty::ValueType),
        (SystemComponent::Property, "target_model") => Some(SystemProperty::TargetModel),
        (SystemComponent::ModelProperty, "model") => Some(SystemProperty::Model),
        (SystemComponent::ModelProperty, "property") => Some(SystemProperty::Property),
        (SystemComponent::ModelProperty, "optional") => Some(SystemProperty::Optional),
        _ => None,
    }
}

impl ModelResolver for CatalogManager {
    fn resolve_model(&self, name: &str) -> Result<Option<ComponentId>, ModelResolutionError> { Ok(self.model_id_for(name)?) }

    fn resolve_property(&self, model: &ComponentId, name: &str) -> Result<Option<ResolvedProperty>, ModelResolutionError> {
        let found = self.try_resolve(model, name)?;
        let Some(id) = found else { return Ok(None) };
        Ok(Some(ResolvedProperty { id, value_type: self.registered_value_type(model, &id)? }))
    }

    fn property_record(&self, property: &EntityId) -> Result<Option<PropertyRecord>, ModelResolutionError> {
        self.with_property_by_id(property, |row| PropertyRecord::from_row(*property, row))?.transpose()
    }
}

/// Resolves names through the fixed or epoch-bound IDs of a query's components, falling back to
/// the catalog for any other component and while those bindings have not yet been populated.
pub(crate) struct DescriptorResolver<'a> {
    pub components: &'a [RequestedComponent],
    pub predicate_components: Vec<&'static ComponentStructDescriptor>,
    pub epoch: NodeEpoch,
    pub catalog: &'a CatalogManager,
}

impl ModelResolver for DescriptorResolver<'_> {
    fn resolve_model(&self, name: &str) -> Result<Option<ComponentId>, ModelResolutionError> {
        if let Some(component) = self.components.iter().find(|component| component.schema.label == name) {
            if let Ok(model) = component.schema.component_id(self.epoch) {
                return Ok(Some(model));
            }
        }
        self.catalog.resolve_model(name)
    }

    fn resolve_declaration(&self, schema: &'static ComponentStructDescriptor) -> Result<ComponentId, ModelResolutionError> {
        Ok(schema.bind_local(self.catalog, self.epoch)?)
    }

    fn resolve_property(&self, model: &ComponentId, name: &str) -> Result<Option<ResolvedProperty>, ModelResolutionError> {
        // Several of the query's descriptors may declare one model, and any of them may declare the property.
        let of_model = |schema: &&ComponentStructDescriptor| schema.component_id(self.epoch).ok().as_ref() == Some(model);
        let mut requested = self.components.iter().map(|c| c.schema).filter(of_model).peekable();
        let field = if requested.peek().is_some() {
            requested.find_map(|schema| schema.field_by_name(name))
        } else {
            // Fall back to a required membership's declaration when the catalog lacks the property.
            if let Some(property) = self.catalog.resolve_property(model, name)? {
                return Ok(Some(property));
            }
            self.predicate_components.iter().copied().filter(of_model).find_map(|schema| schema.field_by_name(name))
        };
        let Some(field) = field else { return Ok(None) };
        if let Ok(id) = field.resolved_id(self.epoch) {
            let value_type = ValueType::from_property_str(field.value_type).ok_or_else(|| ModelResolutionError::ValueTypeLookup {
                model: *model,
                property: id,
                message: format!("unparseable compiled type '{}'", field.value_type),
            })?;
            return Ok(Some(ResolvedProperty { id, value_type }));
        }
        self.catalog.resolve_property(model, name)
    }

    fn property_record(&self, property: &EntityId) -> Result<Option<PropertyRecord>, ModelResolutionError> {
        self.catalog.property_record(property)
    }
}

/// Resolve names and literal types against a query's components, restricting the selection to entities
/// that are members of every required one of them.
pub(crate) fn resolve_component_selection(
    requested: &[RequestedComponent],
    catalog: &CatalogManager,
    epoch: NodeEpoch,
    selection: &Selection<Parsed>,
) -> Result<Selection<Resolved>, RetrievalError> {
    let components = requested
        .iter()
        .map(|component| {
            let model = component.schema.bind_local(catalog, epoch)?;
            let resolved = ComponentRef { model, names: Some(ComponentNames::from(component.schema)) };
            Ok(QueryComponent { component: resolved, required: component.required })
        })
        .collect::<Result<Vec<_>, RetrievalError>>()?;
    let predicate_components = selection.predicate.component_descriptors()?;
    let resolver = DescriptorResolver { components: requested, predicate_components, epoch, catalog };
    let scope = ComponentScope::new(&components, &resolver, &selection.predicate)?;
    let selection = resolve_names_across(&scope, &resolver, selection)?;
    // The first required component's `MemberOf` ends up outermost: the reactor watches the query under that membership,
    // and sled and IndexedDB scan that component's materialization.
    let required = components.iter().filter(|request| request.required);
    Ok(required.rev().fold(selection, |selection, request| selection.and_member_of(request.component.model)))
}

fn check_predicate_names(
    predicate: &Predicate<Parsed>,
    check: &impl Fn(&PathExpr) -> Result<(), RetrievalError>,
) -> Result<(), RetrievalError> {
    predicate.walk(Ok(()), &mut |result, predicate| {
        result?;
        match predicate {
            Predicate::Comparison { left, right, .. } => {
                check_expr_names(left, check)?;
                check_expr_names(right, check)
            }
            Predicate::IsNull(expr) => check_expr_names(expr, check),
            Predicate::And(..)
            | Predicate::Or(..)
            | Predicate::Not(_)
            | Predicate::MemberOf(_)
            | Predicate::True
            | Predicate::False
            | Predicate::Placeholder => Ok(()),
        }
    })
}

fn check_expr_names(expr: &Expr<Parsed>, check: &impl Fn(&PathExpr) -> Result<(), RetrievalError>) -> Result<(), RetrievalError> {
    match expr {
        Expr::Path(path) => check(path),
        Expr::Predicate(predicate) => check_predicate_names(predicate, check),
        Expr::InfixExpr { left, right, .. } => {
            check_expr_names(left, check)?;
            check_expr_names(right, check)
        }
        Expr::ExprList(items) => items.iter().try_for_each(|item| check_expr_names(item, check)),
        Expr::Literal(_) | Expr::Placeholder => Ok(()),
    }
}

/// Resolve model labels and property paths against one model, and canonicalize comparison literals.
pub fn resolve_selection<R: ModelResolver + ?Sized>(
    model: &ComponentId,
    resolver: &R,
    selection: Selection<Parsed>,
) -> Result<Selection<Resolved>, ModelResolutionError> {
    let component = QueryComponent { component: ComponentRef { model: *model, names: None }, required: true };
    resolve_names_across(&ComponentScope::requested_only(&[component]), resolver, &selection)
}

/// Resolve model labels and property paths across `scope`, and canonicalize comparison literals.
fn resolve_names_across<R: ModelResolver + ?Sized>(
    scope: &ComponentScope<'_>,
    resolver: &R,
    selection: &Selection<Parsed>,
) -> Result<Selection<Resolved>, ModelResolutionError> {
    let order_by = selection
        .order_by
        .as_ref()
        .map(|items| items.iter().map(|item| resolve_order_by_item(scope, resolver, item)).collect())
        .transpose()?;
    Ok(Selection { predicate: resolve_predicate(scope, resolver, &selection.predicate)?, order_by, limit: selection.limit })
}

fn resolve_order_by_item<R: ModelResolver + ?Sized>(
    scope: &ComponentScope<'_>,
    resolver: &R,
    item: &OrderByItem<Parsed>,
) -> Result<OrderByItem<Resolved>, ModelResolutionError> {
    let path = &item.path;
    let found = locate_sort_key(scope, resolver, path)?;
    check_order_by_path(found.model, path, found.subpath)?;
    Ok(OrderByItem { path: resolved_property_path(found.id, found.name, vec![]), direction: item.direction.clone() })
}

fn resolve_membership<R: ModelResolver + ?Sized>(
    resolver: &R,
    reference: &ParsedComponentRef,
) -> Result<ComponentId, ModelResolutionError> {
    match reference {
        ParsedComponentRef::Id(id) => Ok(*id),
        ParsedComponentRef::Label(label) => resolver.resolve_model(label)?.ok_or_else(|| ModelResolutionError::UnknownModel(label.clone())),
        ParsedComponentRef::Declaration(component) => resolver.resolve_declaration(component),
    }
}

fn resolve_predicate<R: ModelResolver + ?Sized>(
    scope: &ComponentScope<'_>,
    resolver: &R,
    predicate: &Predicate<Parsed>,
) -> Result<Predicate<Resolved>, ModelResolutionError> {
    Ok(match predicate {
        Predicate::Comparison { left, operator, right } => {
            let (left, left_type) = resolve_expr(scope, resolver, left)?;
            let (right, right_type) = resolve_expr(scope, resolver, right)?;
            let (left, right) = match (left_type, right_type) {
                (Some((model, target)), None) => (left, cast_comparison_value(model, right, target)?),
                (None, Some((model, target))) => (cast_comparison_value(model, left, target)?, right),
                _ => (left, right),
            };
            Predicate::Comparison { left: Box::new(left), operator: operator.clone(), right: Box::new(right) }
        }
        Predicate::And(left, right) => {
            Predicate::And(Box::new(resolve_predicate(scope, resolver, left)?), Box::new(resolve_predicate(scope, resolver, right)?))
        }
        Predicate::Or(left, right) => {
            Predicate::Or(Box::new(resolve_predicate(scope, resolver, left)?), Box::new(resolve_predicate(scope, resolver, right)?))
        }
        Predicate::Not(inner) => Predicate::Not(Box::new(resolve_predicate(scope, resolver, inner)?)),
        Predicate::IsNull(expr) => Predicate::IsNull(Box::new(resolve_expr(scope, resolver, expr)?.0)),
        Predicate::MemberOf(ValueOrPlaceholder::Value(reference)) => Predicate::member_of(resolve_membership(resolver, reference)?),
        Predicate::MemberOf(ValueOrPlaceholder::Placeholder) => Predicate::MemberOf(ValueOrPlaceholder::Placeholder),
        Predicate::True => Predicate::True,
        Predicate::False => Predicate::False,
        Predicate::Placeholder => Predicate::Placeholder,
    })
}

/// A resolved expression and its comparison target, if the property's type is known.
type ResolvedExpr = (Expr<Resolved>, Option<(Option<ComponentId>, ValueType)>);

fn resolve_expr<R: ModelResolver + ?Sized>(
    scope: &ComponentScope<'_>,
    resolver: &R,
    expr: &Expr<Parsed>,
) -> Result<ResolvedExpr, ModelResolutionError> {
    Ok(match expr {
        Expr::Path(path) => {
            let found = locate_property(scope, resolver, path)?;
            if !found.subpath.is_empty() {
                if found.id == PropertyId::Id {
                    return Err(id_subpath_error(found.model, path));
                }
                if found.value_type.is_some_and(|ty| ty != ValueType::Json) {
                    return Err(ModelResolutionError::UnsupportedSubpath {
                        model: found.model,
                        path: path.to_string(),
                        reason: "only JSON properties support subpaths".to_owned(),
                    });
                }
            }
            let path = resolved_property_path(found.id, found.name, found.subpath.to_vec());
            (Expr::Path(path), found.value_type.map(|ty| (found.model, ty)))
        }
        Expr::Literal(value) => (Expr::Literal(value.clone()), None),
        Expr::Placeholder => (Expr::Placeholder, None),
        Expr::ExprList(items) => (
            Expr::ExprList(
                items.iter().map(|item| resolve_expr(scope, resolver, item).map(|(expr, _)| expr)).collect::<Result<Vec<_>, _>>()?,
            ),
            None,
        ),
        Expr::Predicate(predicate) => (Expr::Predicate(resolve_predicate(scope, resolver, predicate)?), None),
        Expr::InfixExpr { left, operator, right } => (
            Expr::InfixExpr {
                left: Box::new(resolve_expr(scope, resolver, left)?.0),
                operator: operator.clone(),
                right: Box::new(resolve_expr(scope, resolver, right)?.0),
            },
            None,
        ),
    })
}

fn cast_comparison_value(
    model: Option<ComponentId>,
    expr: Expr<Resolved>,
    target: ValueType,
) -> Result<Expr<Resolved>, ModelResolutionError> {
    Ok(match expr {
        Expr::Literal(value) => Expr::Literal(
            value.cast_to(target).map_err(|error| ModelResolutionError::Canonicalization { model, message: error.to_string() })?,
        ),
        Expr::ExprList(values) => {
            Expr::ExprList(values.into_iter().map(|value| cast_comparison_value(model, value, target)).collect::<Result<Vec<_>, _>>()?)
        }
        other => other,
    })
}

fn resolved_property_path(property: PropertyId, label: impl Into<String>, subpath: Vec<String>) -> PropertyPath {
    match property {
        PropertyId::Id => PropertyPath::id(),
        PropertyId::EntityId(id) => PropertyPath::registered(id, label, subpath),
        PropertyId::System(system) => PropertyPath::system(system, subpath),
    }
}

fn check_order_by_path(model: Option<ComponentId>, path: &PathExpr, rest: &[String]) -> Result<(), ModelResolutionError> {
    if rest.is_empty() {
        return Ok(());
    }
    Err(ModelResolutionError::UnsupportedSubpath {
        model,
        path: path.to_string(),
        reason: "ORDER BY keys name whole properties; JSON subpaths are not sortable".to_owned(),
    })
}

fn id_subpath_error(model: Option<ComponentId>, path: &PathExpr) -> ModelResolutionError {
    ModelResolutionError::UnsupportedSubpath {
        model,
        path: path.to_string(),
        reason: "the id pseudo-property is the entity id and has no subfields".to_owned(),
    }
}

fn unknown_property(model: &ComponentId, name: impl Into<String>) -> ModelResolutionError {
    ModelResolutionError::UnknownProperty { model: *model, name: name.into() }
}

#[cfg(test)]
mod tests {
    use ankql::ast::{ComparisonOperator, PathExpr, Value};
    use ankurah_proto::{EntityId, SystemComponent};

    use super::*;

    fn model() -> ComponentId { ComponentId::EntityId(EntityId::from_bytes([0x11; 32])) }
    fn property() -> PropertyId { PropertyId::EntityId(EntityId::from_bytes([0x22; 32])) }

    struct WarmResolver;

    struct ColdResolver;

    impl ModelResolver for WarmResolver {
        fn resolve_model(&self, label: &str) -> Result<Option<ComponentId>, ModelResolutionError> { Ok((label == "album").then(model)) }

        fn resolve_property(&self, model: &ComponentId, name: &str) -> Result<Option<ResolvedProperty>, ModelResolutionError> {
            Ok(match name {
                "value" => Some(ResolvedProperty { id: property(), value_type: ValueType::I64 }),
                "document" => Some(ResolvedProperty { id: property(), value_type: ValueType::Json }),
                "typeless" => {
                    return Err(ModelResolutionError::ValueTypeLookup {
                        model: *model,
                        property: PropertyId::System(SystemProperty::Name),
                        message: "test resolver has no type for this property".to_owned(),
                    })
                }
                _ => None,
            })
        }
    }

    impl ModelResolver for ColdResolver {
        fn resolve_property(&self, _model: &ComponentId, _name: &str) -> Result<Option<ResolvedProperty>, ModelResolutionError> { Ok(None) }
    }

    fn comparison(path: PathExpr, value: Value) -> Selection<Parsed> {
        Predicate::Comparison {
            left: Box::new(Expr::Path(path)),
            operator: ComparisonOperator::Equal,
            right: Box::new(Expr::Literal(value)),
        }
        .into()
    }

    #[test]
    fn unregistered_models_are_rejected() {
        let catalog = CatalogManager::default();
        let model = ComponentId::EntityId(proto::EntityId::random());
        for source in ["TRUE LIMIT 2", "1 = 1", "name = 'Alice'", "id = ?", "TRUE ORDER BY id"] {
            let selection = ankql::parser::parse_selection(source).unwrap();
            assert!(catalog.resolve_selection(&model, selection).is_err(), "{source}");
        }
    }

    #[test]
    fn unresolved_property_is_unknown() {
        let error = resolve_selection(&model(), &ColdResolver, comparison(PathExpr::simple("value"), Value::I64(42))).unwrap_err();
        assert!(matches!(error, ModelResolutionError::UnknownProperty { .. }));
    }

    #[test]
    fn resolve_property_names_before_binding_membership() {
        let template = ankql::parser::parse_selection("value = ? AND MEMBEROF(?)").unwrap();
        let resolved = resolve_selection(&model(), &WarmResolver, template).unwrap();
        assert_eq!(resolved.referenced_properties(), [property()]);
        let values: [Expr<Resolved>; 2] = [42_i64.into(), model().into()];
        let bound = resolved.predicate.populate(values).unwrap();
        assert_eq!(bound.required_memberships(), [&model()]);
        let concrete = ankql::parser::parse_selection(&format!("value = 42 AND MEMBEROF('{}')", model())).unwrap();
        assert_eq!(bound, resolve_selection(&model(), &WarmResolver, concrete).unwrap().predicate);
    }

    #[test]
    fn membership_labels_and_ids_resolve() {
        let selection = ankurah_derive::selection!("MEMBEROF('album') OR (NOT (MEMBEROF('system:model')))");
        let resolved = resolve_selection(&model(), &WarmResolver, selection).unwrap();
        assert_eq!(
            resolved.predicate,
            Predicate::Or(
                Box::new(Predicate::member_of(model())),
                Box::new(Predicate::Not(Box::new(Predicate::member_of(ComponentId::System(SystemComponent::Model))))),
            )
        );
        let by_id = ankql::parser::parse_selection(&format!("MEMBEROF('{}')", model())).unwrap();
        assert_eq!(resolve_selection(&model(), &ColdResolver, by_id).unwrap().predicate, Predicate::member_of(model()));
        let unknown = ankql::parser::parse_selection("MEMBEROF('unknown')").unwrap();
        assert!(matches!(resolve_selection(&model(), &WarmResolver, unknown), Err(ModelResolutionError::UnknownModel(_))));
    }

    #[test]
    fn resolution_casts_registered_property_literal() {
        let resolved = resolve_selection(&model(), &WarmResolver, comparison(PathExpr::simple("value"), Value::I32(42))).unwrap();
        let Predicate::Comparison { right, .. } = resolved.predicate else { panic!("expected comparison") };
        assert_eq!(*right, Expr::Literal(Value::I64(42)));
    }

    #[test]
    fn resolved_property_without_a_type_is_rejected() {
        let error = resolve_selection(&model(), &WarmResolver, comparison(PathExpr::simple("typeless"), Value::String("value".to_owned())))
            .unwrap_err();
        assert!(matches!(error, ModelResolutionError::ValueTypeLookup { property: PropertyId::System(SystemProperty::Name), .. }));
    }

    #[test]
    fn resolution_casts_json_subpath_literal() {
        let resolved = resolve_selection(
            &model(),
            &WarmResolver,
            comparison(
                PathExpr::Named { component: None, steps: vec!["document".to_owned(), "nested".to_owned()] },
                Value::String("hello".to_owned()),
            ),
        )
        .unwrap();
        let Predicate::Comparison { right, .. } = resolved.predicate else { panic!("expected comparison") };
        assert_eq!(*right, Expr::Literal(Value::Json(serde_json::json!("hello"))));
    }

    #[test]
    fn scalar_subpaths_are_rejected() {
        let path = PathExpr::Named { component: None, steps: vec!["value".to_owned(), "nested".to_owned()] };
        let error = resolve_selection(&model(), &WarmResolver, comparison(path, Value::I64(1))).unwrap_err();
        assert!(matches!(error, ModelResolutionError::UnsupportedSubpath { .. }));
    }

    /// Records two registered properties by id, `year` and `notes`, and declares nothing by name.
    struct Recorded;

    fn year() -> EntityId { EntityId::from_bytes([0x33; 32]) }
    fn notes() -> EntityId { EntityId::from_bytes([0x44; 32]) }

    impl ModelResolver for Recorded {
        fn resolve_property(&self, _model: &ComponentId, _name: &str) -> Result<Option<ResolvedProperty>, ModelResolutionError> { Ok(None) }

        fn property_record(&self, property: &EntityId) -> Result<Option<PropertyRecord>, ModelResolutionError> {
            Ok(match property {
                id if *id == year() => Some(PropertyRecord { name: "year".into(), value_type: ValueType::I64 }),
                id if *id == notes() => Some(PropertyRecord { name: "notes".into(), value_type: ValueType::Json }),
                _ => None,
            })
        }
    }

    /// The left operand of the one comparison `selection` resolves to over `model()`, and its right operand.
    fn resolve_comparison(selection: Selection<Parsed>) -> Result<(Expr<Resolved>, Expr<Resolved>), ModelResolutionError> {
        let Predicate::Comparison { left, right, .. } = resolve_selection(&model(), &Recorded, selection)?.predicate else {
            panic!("expected comparison")
        };
        Ok((*left, *right))
    }

    #[test]
    fn a_property_given_by_id_resolves_with_its_recorded_name_and_type() {
        let (left, right) =
            resolve_comparison(ankurah_derive::selection!("{} = {}", PropertyId::EntityId(year()), Value::I32(1990))).unwrap();
        let Expr::Path(path) = left else { panic!("expected a path") };
        assert_eq!((path.property_id(), path.label()), (PropertyId::EntityId(year()), "year"));
        assert_eq!(right, Expr::Literal(Value::I64(1990)));

        let label = PropertyId::System(SystemProperty::Label);
        let (left, _) = resolve_comparison(ankurah_derive::selection!("{} = 'album'", label)).unwrap();
        assert_eq!(left, Expr::Path(PropertyPath::system(SystemProperty::Label, vec![])));

        let entity = EntityId::from_bytes([0x55; 32]);
        let (left, right) = resolve_comparison(ankurah_derive::selection!("{} = {}", PropertyId::Id, entity)).unwrap();
        assert_eq!((left, right), (Expr::Path(PropertyPath::id()), Expr::Literal(Value::Ref(entity))));
    }

    #[test]
    fn an_unknown_property_id_keeps_the_supplied_literal() {
        let property = PropertyId::EntityId(EntityId::from_bytes([0x77; 32]));
        let (left, right) = resolve_comparison(ankurah_derive::selection!("{} = {}", property, Value::I32(1990))).unwrap();
        assert_eq!(left, Expr::Path(property.into()));
        assert_eq!(right, Expr::Literal(Value::I32(1990)));
    }

    #[test]
    fn a_subpath_after_a_property_given_by_id_needs_a_json_property() {
        let with_subpath =
            |property| comparison(PathExpr::Id { property, subpath: vec!["nested".to_owned()] }, Value::String("x".to_owned()));
        let (_, right) = resolve_comparison(with_subpath(PropertyId::EntityId(notes()))).unwrap();
        assert_eq!(right, Expr::Literal(Value::Json(serde_json::json!("x"))));

        for property in [PropertyId::EntityId(year()), PropertyId::Id] {
            let refused = resolve_comparison(with_subpath(property)).unwrap_err();
            assert!(matches!(refused, ModelResolutionError::UnsupportedSubpath { model: None, .. }), "{refused:?}");
            assert!(!refused.to_string().contains("in model"), "{refused}");
        }
    }

    /// A one-component selection, such as a policy predicate, reads only its own component's names, so a bare name
    /// it lacks is unknown even when a component its membership tests declares it.
    #[test]
    fn over_one_component_a_membership_anchors_no_bare_name() {
        struct AlbumDeclaresValue;
        impl ModelResolver for AlbumDeclaresValue {
            fn resolve_model(&self, label: &str) -> Result<Option<ComponentId>, ModelResolutionError> { Ok((label == "album").then(model)) }

            fn resolve_property(&self, component: &ComponentId, name: &str) -> Result<Option<ResolvedProperty>, ModelResolutionError> {
                Ok((*component == model() && name == "value").then(|| ResolvedProperty { id: property(), value_type: ValueType::I64 }))
            }
        }
        let other = ComponentId::EntityId(EntityId::from_bytes([0x77; 32]));
        let selection = ankql::parser::parse_selection("MEMBEROF('album') AND value = 1").unwrap();
        let refused = resolve_selection(&other, &AlbumDeclaresValue, selection).unwrap_err();
        assert!(
            matches!(refused, ModelResolutionError::UnknownProperty { model, ref name } if model == other && name == "value"),
            "{refused:?}"
        );
    }

    #[test]
    fn system_properties_are_model_scoped() {
        let cases = [
            (SystemComponent::Model, "label", Some(SystemProperty::Label)),
            (SystemComponent::Model, "name", Some(SystemProperty::Name)),
            (SystemComponent::Property, "backend", Some(SystemProperty::Backend)),
            (SystemComponent::ModelProperty, "optional", Some(SystemProperty::Optional)),
            (SystemComponent::Model, "optional", None),
            (SystemComponent::Property, "label", None),
            (SystemComponent::ModelProperty, "name", None),
        ];
        for (model, name, expected) in cases {
            assert_eq!(resolve_system_property(model, name), expected, "{model}.{name}");
        }
    }
}
