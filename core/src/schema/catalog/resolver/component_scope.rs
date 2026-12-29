//! Which of a query's components a property name belongs to.

use std::borrow::Cow;

use ankql::ast::{Parsed, ParsedComponentRef, PathExpr, Predicate, Selection};
use ankurah_proto::{ComponentId, PropertyId};
use thiserror::Error;

use super::{resolve_system_property, system_property_value_type, unknown_property, ModelResolutionError, ModelResolver, ResolvedProperty};
use crate::component::RequestedComponent;
use crate::internal::prelude::*;
use crate::value::ValueType;

/// A component's identity and the names available for resolving property paths.
#[derive(Debug, Clone, Copy)]
pub(super) struct ComponentRef<'a> {
    pub model: ComponentId,
    /// The names a `Component::` qualifier may use for it. A component known only by its model id has none,
    /// and a qualifier finds it by label through the resolver.
    pub names: Option<ComponentNames<'a>>,
}

/// A requested component can supply property names even when its view is optional.
#[derive(Debug, Clone, Copy)]
pub(super) struct QueryComponent<'a> {
    pub component: ComponentRef<'a>,
    /// Whether the query requires membership before considering the selection's explicit predicates.
    pub required: bool,
}

impl ComponentRef<'_> {
    /// How an error names this component.
    fn describe(&self) -> String { self.names.map_or_else(|| self.model.to_string(), |names| names.name.to_owned()) }
}

/// The names a selection's text may give a component: its display name (`Assignment`) and its label (`assignment`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ComponentNames<'a> {
    pub name: &'a str,
    pub label: &'a str,
}

impl<'a> From<&'a ComponentStructDescriptor> for ComponentNames<'a> {
    fn from(schema: &'a ComponentStructDescriptor) -> Self { Self { name: schema.name, label: schema.label } }
}

/// A bare property name is looked up in the requested components first. If none declares it,
/// lookup continues in the additional components required by the predicate.
pub(super) struct ComponentScope<'a> {
    /// The result type's required and optional components, or the single model of a policy predicate.
    requested: &'a [QueryComponent<'a>],
    /// Memberships required by the predicate beyond those required by the result type.
    additional_required: Vec<ComponentRef<'a>>,
}

impl<'a> ComponentScope<'a> {
    /// An explicit `MEMBEROF` can require a component even when its view is optional.
    pub fn new<R: ModelResolver + ?Sized>(
        requested: &'a [QueryComponent<'a>],
        resolver: &R,
        predicate: &'a Predicate<Parsed>,
    ) -> Result<Self, ModelResolutionError> {
        let mut scope = Self::requested_only(requested);
        for reference in predicate.required_memberships() {
            let model = super::resolve_membership(resolver, reference)?;
            let names = match reference {
                // Errors describe a component the selection requires by the label it was written with.
                ParsedComponentRef::Label(label) => Some(ComponentNames { name: label, label }),
                ParsedComponentRef::Declaration(component) => Some(ComponentNames::from(*component)),
                _ => None,
            };
            if let Some(existing) = scope.additional_required.iter_mut().find(|c| c.model == model) {
                // A bare ID may precede the declaration that names this component.
                existing.names = existing.names.or(names);
            } else if !requested.iter().any(|c| c.required && c.component.model == model) {
                scope.additional_required.push(ComponentRef { model, names });
            }
        }
        Ok(scope)
    }

    /// For a one-model selection such as a policy predicate, only the requested component supplies names.
    pub fn requested_only(requested: &'a [QueryComponent<'a>]) -> Self { Self { requested, additional_required: Vec::new() } }

    fn requested_components(&self) -> impl Iterator<Item = &ComponentRef<'a>> { self.requested.iter().map(|c| &c.component) }

    fn guaranteed_components(&self) -> impl Iterator<Item = &ComponentRef<'a>> {
        self.requested.iter().filter(|c| c.required).map(|c| &c.component).chain(&self.additional_required)
    }

    fn every_match_has(&self, model: ComponentId) -> bool { self.guaranteed_components().any(|component| component.model == model) }

    fn resolve_qualifier<R: ModelResolver + ?Sized>(
        &self,
        resolver: &R,
        qualifier: &str,
    ) -> Result<Option<ComponentId>, ModelResolutionError> {
        if let Some(index) = member_named(self.requested_components().map(|c| c.names), qualifier)? {
            return Ok(Some(self.requested[index].component.model));
        }
        if let Some(model) = resolver.resolve_model(qualifier)? {
            return Ok(Some(model));
        }
        // A required component with explicit IDs may have no catalog entry.
        let index = member_named(self.additional_required.iter().map(|c| c.names), qualifier)?;
        Ok(index.map(|i| self.additional_required[i].model))
    }

    /// A bare name no component declares: `Unanchored` across none, `UnknownProperty` for a one-component selection,
    /// and `Undeclared` otherwise.
    fn undeclared(&self, name: &str) -> ModelResolutionError {
        // An explicit MEMBEROF can require an optional view's component. Name it only once.
        let additional = self.additional_required.iter().filter(|required| !self.requested_components().any(|c| c.model == required.model));
        let components: Vec<_> = self.requested_components().chain(additional).collect();
        match components.as_slice() {
            [] => ComponentScopeError::Unanchored { name: name.to_owned() }.into(),
            [only] if !self.requested.is_empty() => unknown_property(&only.model, name),
            _ => ComponentScopeError::Undeclared {
                name: name.to_owned(),
                components: components.into_iter().map(ComponentRef::describe).collect(),
            }
            .into(),
        }
    }
}

/// Which of `members` a `Component::` qualifier names, by display name or by label. A qualifier that names two
/// different components, by either kind of name, is refused as `AmbiguousQualifier`.
fn member_named<'a>(
    members: impl IntoIterator<Item = Option<ComponentNames<'a>>>,
    qualifier: &str,
) -> Result<Option<usize>, ComponentScopeError> {
    let mut found: Option<(usize, ComponentNames<'a>)> = None;
    for (index, names) in members.into_iter().enumerate() {
        let Some(names) = names.filter(|names| names.name == qualifier || names.label == qualifier) else { continue };
        match found {
            Some((_, first)) if first.label != names.label => {
                return Err(ComponentScopeError::AmbiguousQualifier {
                    qualifier: qualifier.to_owned(),
                    first: first.label.to_owned(),
                    second: names.label.to_owned(),
                });
            }
            Some(_) => {}
            None => found = Some((index, names)),
        }
    }
    Ok(found.map(|(index, _)| index))
}

/// A name in a selection that the query's components cannot resolve.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ComponentScopeError {
    /// A bare name two of the query's components declare as different properties.
    #[error(
        "'{name}' names different properties in components '{first}' and '{second}'; qualify it with its component, as Component::property"
    )]
    Ambiguous { name: String, first: String, second: String },
    /// A qualifier that names two different components of the query, as a display name or as a label.
    #[error("'{qualifier}' names two components of the query, labelled '{first}' and '{second}'; qualify by a label that names only one")]
    AmbiguousQualifier { qualifier: String, first: String, second: String },
    /// A qualifier naming neither a component of the query by display name nor any component by label.
    #[error("unknown component '{0}': a qualifier names one of the query's components by name, or any component by its label")]
    UnknownComponent(String),
    /// A named sort key that no component common to every match supplies. Some engines take sort
    /// candidates only from entities that have a value for the key.
    #[error("ORDER BY names '{name}' of component '{component}', which not every match has; sort by a property of a required component, or require that component with MEMBEROF")]
    SortKeyOutsideQuery { component: String, name: String },
    /// An ORDER BY key in a query with no component every match has.
    #[error("ORDER BY {key} needs a required component that declares it. Pass the component or its ID to MEMBEROF(?)")]
    UnanchoredSortKey { key: String },
    /// A name that none of these components declares.
    #[error("no property '{name}' in {}", describe_components(.components))]
    Undeclared { name: String, components: Vec<String> },
    /// A bare name in a query with no component to ask: it returns no component's view, and its selection
    /// requires no membership.
    #[error("No component anchors '{name}'. Pass a component or its ID to MEMBEROF(?), qualify the name as component::{name}, or give the property by ID")]
    Unanchored { name: String },
}

fn describe_components(components: &[String]) -> String {
    let quoted: Vec<_> = components.iter().map(|component| format!("'{component}'")).collect();
    match quoted.as_slice() {
        [one] => format!("component {one}"),
        _ => format!("components {}", quoted.join(", ")),
    }
}

/// A path's property, the model it was found in, and the JSON subpath after its name.
pub(super) struct LocatedProperty<'p> {
    /// None for a property given by id, and for `id` in a query with no component.
    pub model: Option<ComponentId>,
    pub name: Cow<'p, str>,
    pub id: PropertyId,
    pub value_type: Option<ValueType>,
    pub subpath: &'p [String],
}

impl<'p> LocatedProperty<'p> {
    fn named(model: ComponentId, name: &'p str, property: ResolvedProperty, subpath: &'p [String]) -> Self {
        Self { model: Some(model), name: name.into(), id: property.id, value_type: Some(property.value_type), subpath }
    }
}

/// Find the property a path names:
/// - A property given by ID needs no component or catalog entry.
/// - `Q::name`: look up `Q` among requested components, then by catalog label, then among required memberships.
/// - A bare name is asked of the requested components, then, if none declares it, of the components the
///   selection requires of every match; among either, it is refused when two declare it as different properties.
/// - With one requested component, a leading dotted label of that component is its qualifier (`album.name`), also when
///   a property has that name. Over several, a dot only starts a subpath.
/// - `id` is the entity's id under any qualifier or none, before any declared property, in any query.
///
/// A qualifier says which property is meant and adds no membership test: on an entity that lacks the
/// component, its properties read as missing, except `id` and a property shared with a component it has.
pub(super) fn locate_property<'p, R: ModelResolver + ?Sized>(
    scope: &ComponentScope<'_>,
    resolver: &R,
    path: &'p PathExpr,
) -> Result<LocatedProperty<'p>, ModelResolutionError> {
    let (qualifier, steps) = match path {
        PathExpr::Id { property, subpath } => return locate_by_id(resolver, *property, subpath),
        PathExpr::Named { component, steps } => (component, steps),
    };
    let Some((first, rest)) = steps.split_first() else {
        return Err(scope.undeclared(""));
    };
    let requested = scope.requested;
    if let Some(qualifier) = qualifier {
        let model =
            scope.resolve_qualifier(resolver, qualifier)?.ok_or_else(|| ComponentScopeError::UnknownComponent(qualifier.clone()))?;
        let property = lookup_property(&model, resolver, first)?
            .ok_or_else(|| ComponentScopeError::Undeclared { name: first.clone(), components: vec![qualifier.clone()] })?;
        return Ok(LocatedProperty::named(model, first, property, rest));
    }
    if let ([QueryComponent { component: only, .. }], [name, subpath @ ..]) = (requested, rest) {
        if resolver.resolve_model(first)?.as_ref() == Some(&only.model) {
            let property = lookup_property(&only.model, resolver, name)?.ok_or_else(|| unknown_property(&only.model, name.as_str()))?;
            return Ok(LocatedProperty::named(only.model, name, property, subpath));
        }
    }

    let found = match declared_among(scope.requested_components(), resolver, first)? {
        Some(found) => Some(found),
        None => declared_among(scope.additional_required.iter(), resolver, first)?,
    };
    let Some((model, property)) = found else {
        return if first == "id" { locate_by_id(resolver, PropertyId::Id, rest) } else { Err(scope.undeclared(first)) };
    };
    Ok(LocatedProperty::named(model, first, property, rest))
}

/// The component among `components` that declares the bare name `name`, and its property. Refused when two
/// declare it as different properties.
fn declared_among<'a, R: ModelResolver + ?Sized>(
    components: impl Iterator<Item = &'a ComponentRef<'a>>,
    resolver: &R,
    name: &str,
) -> Result<Option<(ComponentId, ResolvedProperty)>, ModelResolutionError> {
    let mut found: Option<(&ComponentRef<'_>, ResolvedProperty)> = None;
    for component in components {
        let Some(property) = lookup_property(&component.model, resolver, name)? else { continue };
        match found {
            None => found = Some((component, property)),
            Some((earlier, earlier_property)) if earlier_property.id != property.id => {
                // Components that share a display name are told apart by label.
                let (first_component, second_component) = match (earlier.names, component.names) {
                    (Some(earlier), Some(later)) if earlier.name == later.name => (earlier.label.to_owned(), later.label.to_owned()),
                    _ => (earlier.describe(), component.describe()),
                };
                return Err(ComponentScopeError::Ambiguous { name: name.into(), first: first_component, second: second_component }.into());
            }
            Some(_) => {}
        }
    }
    Ok(found.map(|(component, property)| (component.model, property)))
}

/// When a property ID has no local definition, display the ID and leave comparison literals as supplied.
fn locate_by_id<'p, R: ModelResolver + ?Sized>(
    resolver: &R,
    property: PropertyId,
    subpath: &'p [String],
) -> Result<LocatedProperty<'p>, ModelResolutionError> {
    let (name, value_type) = match property {
        PropertyId::Id => (Cow::Borrowed("id"), Some(ValueType::Ref)),
        PropertyId::System(system) => (Cow::Borrowed(system.as_str()), Some(system_property_value_type(system))),
        PropertyId::EntityId(id) => match resolver.property_record(&id)? {
            Some(record) => (Cow::Owned(record.name), Some(record.value_type)),
            None => (Cow::Owned(id.to_string()), None),
        },
    };
    Ok(LocatedProperty { model: None, name, id: property, value_type, subpath })
}

/// Only named sort keys need a component every match has. An ID identifies the property directly.
pub(super) fn locate_sort_key<'p, R: ModelResolver + ?Sized>(
    scope: &ComponentScope<'_>,
    resolver: &R,
    path: &'p PathExpr,
) -> Result<LocatedProperty<'p>, ModelResolutionError> {
    let PathExpr::Named { component, steps } = path else {
        return locate_property(scope, resolver, path);
    };
    if scope.guaranteed_components().next().is_none() {
        return Err(ComponentScopeError::UnanchoredSortKey { key: path.to_string() }.into());
    }
    if let Some(qualifier) = component {
        let Some(name) = steps.first() else { return Err(scope.undeclared("")) };
        let model = scope.resolve_qualifier(resolver, qualifier)?;
        if !model.is_some_and(|model| scope.every_match_has(model)) {
            return Err(ComponentScopeError::SortKeyOutsideQuery { component: qualifier.clone(), name: name.clone() }.into());
        }
        return locate_property(scope, resolver, path);
    }
    let found = locate_property(scope, resolver, path)?;
    if let Some(optional) = scope.requested_components().find(|c| Some(c.model) == found.model && !scope.every_match_has(c.model)) {
        // A bare name may denote one property shared with a required component. A leading dotted label
        // in a one-component query is a qualifier, so it still requires that component.
        if steps.len() == found.subpath.len() + 1 {
            for required in scope.guaranteed_components() {
                if lookup_property(&required.model, resolver, &found.name)?.is_some_and(|property| property.id == found.id) {
                    return Ok(found);
                }
            }
        }
        return Err(ComponentScopeError::SortKeyOutsideQuery { component: optional.describe(), name: found.name.into() }.into());
    }
    Ok(found)
}

/// The property `name` in `model`: the entity id, a system property, or a registered one.
fn lookup_property<R: ModelResolver + ?Sized>(
    model: &ComponentId,
    resolver: &R,
    name: &str,
) -> Result<Option<ResolvedProperty>, ModelResolutionError> {
    if name == "id" {
        return Ok(Some(ResolvedProperty { id: PropertyId::Id, value_type: ValueType::Ref }));
    }
    Ok(match model {
        ComponentId::System(model) => resolve_system_property(*model, name)
            .map(|system| ResolvedProperty { id: PropertyId::System(system), value_type: system_property_value_type(system) }),
        ComponentId::EntityId(_) => resolver.resolve_property(model, name)?,
    })
}

/// Check a live query's names against its components' declarations before their durable identities are
/// bound, refusing what resolution would refuse by name alone. A predicate's qualifier naming no component of
/// the query is left to resolution, which finds that component through the catalog; whether two components
/// declare a bare name as one property or two is known only once their identities are bound. A property given
/// by id, and a name no declaration has when the selection requires a component given by id or one the query
/// does not return, are left to resolution too.
pub(crate) fn validate_selection_names(components: &[RequestedComponent], selection: &Selection<Parsed>) -> Result<(), RetrievalError> {
    // Without requested components, bare names may depend on a required membership for resolution.
    if components.is_empty() {
        return Ok(());
    }
    let members: Vec<ComponentNames> = components.iter().map(|component| ComponentNames::from(component.schema)).collect();
    let declares = |schema: &ComponentStructDescriptor, name: &str| name == "id" || schema.field_by_name(name).is_some();
    // Whether a component given by id is one of the query's own is known only once their identities are bound.
    let memberships = selection.predicate.required_memberships();
    let requires_another = memberships.iter().any(|component| match component {
        ParsedComponentRef::Label(label) => !members.iter().any(|member| member.label == label),
        ParsedComponentRef::Declaration(component) => !components.iter().any(|c| c.schema == *component),
        ParsedComponentRef::Id(_) => true,
    });
    let required = |label: &str| {
        components.iter().any(|component| component.required && component.schema.label == label)
            || memberships.iter().any(|reference| match reference {
                ParsedComponentRef::Label(name) => name == label,
                ParsedComponentRef::Declaration(decl) => decl.label == label,
                _ => false,
            })
    };
    let check = |path: &PathExpr, clause: Clause| -> Result<(), RetrievalError> {
        let PathExpr::Named { component, steps } = path else { return Ok(()) };
        let check_sort_key = clause == Clause::OrderBy && !requires_another;
        if check_sort_key && !components.iter().any(|component| component.required) && memberships.is_empty() {
            return Err(ComponentScopeError::UnanchoredSortKey { key: path.to_string() }.into());
        }
        // A path with no steps names the property `` and is refused as undeclared.
        let (first, rest) = steps.split_first().map_or(("", &[][..]), |(first, rest)| (first.as_str(), rest));
        if let Some(qualifier) = component {
            return match member_named(members.iter().copied().map(Some), qualifier)? {
                index if check_sort_key && !index.is_some_and(|i| required(members[i].label)) => {
                    Err(ComponentScopeError::SortKeyOutsideQuery { component: qualifier.clone(), name: first.to_owned() }.into())
                }
                // Several of the query's descriptors may declare one component, and any of them may declare the property.
                Some(index) if !components.iter().any(|c| c.schema.label == members[index].label && declares(c.schema, first)) => {
                    Err(ComponentScopeError::Undeclared { name: first.to_owned(), components: vec![qualifier.clone()] }.into())
                }
                _ => Ok(()),
            };
        }
        // A selection over one component reads a leading dotted label of that component as its qualifier.
        if let ([only], [name, ..]) = (components, rest) {
            let only = only.schema;
            if first == only.label {
                return if declares(only, name) {
                    Ok(())
                } else {
                    Err(RetrievalError::Other(format!("unknown property '{name}' in model '{}'", only.label)))
                };
            }
        }
        if requires_another {
            return Ok(());
        }
        let mut declaring = components.iter().filter(|component| declares(component.schema, first));
        if let Some(first_member) = declaring.clone().next() {
            if check_sort_key && !declaring.any(|component| required(component.schema.label)) {
                let component = first_member.schema.name.to_owned();
                return Err(ComponentScopeError::SortKeyOutsideQuery { component, name: first.to_owned() }.into());
            }
            return Ok(());
        }
        Err(match components {
            [only] => RetrievalError::Other(format!("unknown property '{first}' in model '{}'", only.schema.label)),
            _ => ComponentScopeError::Undeclared {
                name: first.to_owned(),
                components: members.iter().map(|names| names.name.to_owned()).collect(),
            }
            .into(),
        })
    };
    super::check_predicate_names(&selection.predicate, &|path| check(path, Clause::Predicate))?;
    for item in selection.order_by.iter().flatten() {
        check(&item.path, Clause::OrderBy)?;
    }
    Ok(())
}

/// The part of a selection a name stands in; an ORDER BY key must belong to a component every match has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Clause {
    Predicate,
    OrderBy,
}

#[cfg(test)]
mod tests {
    use ankurah_proto::EntityId;

    use super::*;

    fn model(id: u8) -> ComponentId { ComponentId::EntityId(EntityId::from_bytes([id; 32])) }
    fn property(id: u8) -> PropertyId { PropertyId::EntityId(EntityId::from_bytes([id; 32])) }

    /// Task and Assignment share `project` and each declare their own `note`; Closure stays outside the tuples below.
    struct Catalog;

    /// Each component's properties: the component, the property's name, and its id.
    const DECLARED: [(u8, &str, u8); 7] = [
        (1, "status", 10),
        (1, "note", 11),
        (1, "project", 12),
        (2, "assignee", 20),
        (2, "note", 21),
        (2, "project", 12),
        (3, "closed_at", 30),
    ];

    impl ModelResolver for Catalog {
        fn resolve_model(&self, label: &str) -> Result<Option<ComponentId>, ModelResolutionError> {
            Ok(match label {
                "task" => Some(model(1)),
                "assignment" => Some(model(2)),
                "records.closure" => Some(model(3)),
                _ => None,
            })
        }

        fn resolve_property(&self, model: &ComponentId, name: &str) -> Result<Option<ResolvedProperty>, ModelResolutionError> {
            let ComponentId::EntityId(model) = model else { return Ok(None) };
            let found = DECLARED.iter().find(|(component, declared, _)| *component == model.to_bytes()[0] && *declared == name);
            Ok(found.map(|(_, _, id)| ResolvedProperty { id: property(*id), value_type: ValueType::String }))
        }
    }

    fn component(id: u8, name: &'static str, label: &'static str) -> QueryComponent<'static> {
        QueryComponent { component: ComponentRef { model: model(id), names: Some(ComponentNames { name, label }) }, required: true }
    }

    fn task() -> QueryComponent<'static> { component(1, "Task", "task") }
    fn assignment() -> QueryComponent<'static> { component(2, "Assignment", "assignment") }

    fn path(component: Option<&str>, steps: &[&str]) -> PathExpr {
        PathExpr::Named { component: component.map(str::to_owned), steps: steps.iter().map(|step| step.to_string()).collect() }
    }

    /// The model and property a named path in a predicate resolves to across `components`.
    fn locate(components: &[QueryComponent<'_>], path: &PathExpr) -> Result<(ComponentId, PropertyId), ModelResolutionError> {
        let (model, property) = locate_in(components, "TRUE", Clause::Predicate, path)?;
        Ok((model.expect("a named path in a query with components is found in one of them"), property))
    }

    /// The model and property a path in `clause` resolves to across `components` and those `selection` requires.
    fn locate_in(
        components: &[QueryComponent<'_>],
        selection: &str,
        clause: Clause,
        path: &PathExpr,
    ) -> Result<(Option<ComponentId>, PropertyId), ModelResolutionError> {
        let predicate = ankql::parser::parse_selection(selection).unwrap().predicate;
        let scope = ComponentScope::new(components, &Catalog, &predicate)?;
        let found = match clause {
            Clause::Predicate => locate_property(&scope, &Catalog, path)?,
            Clause::OrderBy => locate_sort_key(&scope, &Catalog, path)?,
        };
        Ok((found.model, found.id))
    }

    /// The component-scope error `result` refuses with.
    fn refusal<T: std::fmt::Debug>(result: Result<T, ModelResolutionError>) -> ComponentScopeError {
        match result {
            Err(ModelResolutionError::ComponentScope(error)) => error,
            other => panic!("expected a component-scope refusal, got {other:?}"),
        }
    }

    #[test]
    fn a_qualifier_that_is_one_component_s_display_name_and_another_s_label_is_refused() {
        // The second component's display name is the first one's label.
        let components = [component(1, "Task", "assignment"), component(2, "assignment", "task")];
        let refused = locate(&components, &path(Some("assignment"), &["note"])).unwrap_err();
        let expected =
            ComponentScopeError::AmbiguousQualifier { qualifier: "assignment".into(), first: "assignment".into(), second: "task".into() };
        assert!(matches!(refused, ModelResolutionError::ComponentScope(ref found) if *found == expected), "{refused:?}");
        assert_eq!(locate(&components, &path(Some("Task"), &["note"])).unwrap(), (model(1), property(11)));
    }

    #[test]
    fn a_bare_name_two_components_declare_as_one_property_resolves() {
        assert_eq!(locate(&[task(), assignment()], &path(None, &["project"])).unwrap(), (model(1), property(12)));
        assert_eq!(locate(&[task(), assignment()], &path(None, &["assignee"])).unwrap(), (model(2), property(20)));
    }

    #[test]
    fn a_bare_name_two_components_declare_as_different_properties_is_ambiguous() {
        let error = locate(&[task(), assignment()], &path(None, &["note"])).unwrap_err();
        let expected = ComponentScopeError::Ambiguous { name: "note".into(), first: "Task".into(), second: "Assignment".into() };
        assert!(matches!(error, ModelResolutionError::ComponentScope(found) if found == expected));
    }

    #[test]
    fn id_is_the_entity_id_in_every_component() {
        assert_eq!(locate(&[task(), assignment()], &path(None, &["id"])).unwrap(), (model(1), PropertyId::Id));
        assert_eq!(locate(&[task(), assignment()], &path(Some("Assignment"), &["id"])).unwrap(), (model(2), PropertyId::Id));
    }

    #[test]
    fn a_qualifier_reads_a_component_outside_the_tuple_by_label_but_never_sorts_by_it() {
        let outside = path(Some("records.closure"), &["closed_at"]);
        assert_eq!(locate(&[task(), assignment()], &outside).unwrap(), (model(3), property(30)));
        let error = locate_in(&[task(), assignment()], "TRUE", Clause::OrderBy, &outside).unwrap_err();
        assert!(matches!(error, ModelResolutionError::ComponentScope(ComponentScopeError::SortKeyOutsideQuery { .. })));
        let unknown = locate(&[task(), assignment()], &path(Some("Closure"), &["closed_at"])).unwrap_err();
        assert!(
            matches!(unknown, ModelResolutionError::ComponentScope(ComponentScopeError::UnknownComponent(found)) if found == "Closure")
        );
    }

    #[test]
    fn two_components_with_one_display_name_are_told_apart_by_label() {
        let components = [task(), component(4, "Task", "other.task")];
        let qualified = locate(&components, &path(Some("Task"), &["note"])).unwrap_err();
        let expected =
            ComponentScopeError::AmbiguousQualifier { qualifier: "Task".into(), first: "task".into(), second: "other.task".into() };
        assert!(matches!(qualified, ModelResolutionError::ComponentScope(ref found) if *found == expected));
        assert_eq!(locate(&components, &path(Some("task"), &["note"])).unwrap(), (model(1), property(11)));
    }

    #[test]
    fn a_bare_name_ambiguous_between_components_with_one_display_name_names_their_labels() {
        struct Shadowed;
        impl ModelResolver for Shadowed {
            fn resolve_property(&self, model: &ComponentId, name: &str) -> Result<Option<ResolvedProperty>, ModelResolutionError> {
                let ComponentId::EntityId(model) = model else { return Ok(None) };
                Ok((name == "note").then(|| ResolvedProperty { id: property(model.to_bytes()[0]), value_type: ValueType::String }))
            }
        }
        let components = [task(), component(4, "Task", "other.task")];
        let scope = ComponentScope::new(&components, &Shadowed, &Predicate::True).unwrap();
        let error = locate_property(&scope, &Shadowed, &path(None, &["note"])).map(|_| ()).unwrap_err();
        let expected = ComponentScopeError::Ambiguous { name: "note".into(), first: "task".into(), second: "other.task".into() };
        assert!(matches!(error, ModelResolutionError::ComponentScope(ref found) if *found == expected), "{error:?}");
    }

    #[test]
    fn with_no_components_a_bare_name_is_unanchored_but_a_qualified_name_and_id_resolve() {
        assert_eq!(locate(&[], &path(Some("task"), &["status"])).unwrap(), (model(1), property(10)));
        assert_eq!(locate_in(&[], "TRUE", Clause::Predicate, &path(None, &["id"])).unwrap(), (None, PropertyId::Id));
        let refused = refusal(locate_in(&[], "TRUE", Clause::Predicate, &path(None, &["status"])));
        assert_eq!(refused, ComponentScopeError::Unanchored { name: "status".into() });
    }

    #[test]
    fn a_bare_name_no_own_component_declares_is_asked_of_the_components_the_selection_requires() {
        let status = path(None, &["status"]);
        for selection in ["MEMBEROF('task') AND TRUE", &format!("TRUE AND MEMBEROF('{}')", model(1))] {
            assert_eq!(locate_in(&[], selection, Clause::Predicate, &status).unwrap(), (Some(model(1)), property(10)), "{selection}");
            let found = locate_in(&[assignment()], selection, Clause::Predicate, &status).unwrap();
            assert_eq!(found, (Some(model(1)), property(10)), "{selection}");
        }

        let undeclared = refusal(locate_in(&[], "MEMBEROF('task')", Clause::Predicate, &path(None, &["closed_at"])));
        assert_eq!(undeclared, ComponentScopeError::Undeclared { name: "closed_at".into(), components: vec!["task".into()] });
    }

    #[test]
    fn a_bare_name_two_required_components_declare_as_different_properties_is_ambiguous() {
        let note = path(None, &["note"]);
        let refused = refusal(locate_in(&[], "MEMBEROF('task') AND MEMBEROF('assignment')", Clause::Predicate, &note));
        assert_eq!(refused, ComponentScopeError::Ambiguous { name: "note".into(), first: "task".into(), second: "assignment".into() });

        let selection = format!("MEMBEROF('task') AND MEMBEROF('{}')", model(2));
        let shared = locate_in(&[], &selection, Clause::Predicate, &path(None, &["project"]));
        assert_eq!(shared.unwrap(), (Some(model(1)), property(12)));
    }

    #[test]
    fn a_membership_under_or_or_not_anchors_nothing() {
        for selection in ["MEMBEROF('task') OR MEMBEROF('assignment')", "NOT MEMBEROF('task')", "(MEMBEROF('task') OR FALSE) AND TRUE"] {
            let refused = refusal(locate_in(&[], selection, Clause::Predicate, &path(None, &["status"])));
            assert_eq!(refused, ComponentScopeError::Unanchored { name: "status".into() }, "{selection}");
        }
    }

    #[test]
    fn a_named_sort_key_belongs_to_a_component_every_match_has() {
        for key in [path(None, &["status"]), path(Some("task"), &["status"]), path(None, &["id"])] {
            assert!(locate_in(&[], "MEMBEROF('task')", Clause::OrderBy, &key).is_ok(), "{key}");
        }

        let outside = refusal(locate_in(&[], "MEMBEROF('task')", Clause::OrderBy, &path(Some("assignment"), &["assignee"])));
        assert_eq!(outside, ComponentScopeError::SortKeyOutsideQuery { component: "assignment".into(), name: "assignee".into() });
        for key in [path(None, &["id"]), path(Some("task"), &["status"])] {
            let refused = refusal(locate_in(&[], "MEMBEROF('task') OR TRUE", Clause::OrderBy, &key));
            assert_eq!(refused, ComponentScopeError::UnanchoredSortKey { key: key.to_string() });
        }
    }

    #[test]
    fn a_shared_sort_key_can_be_bare_but_cannot_be_qualified_by_an_optional_component() {
        let optional = QueryComponent { required: false, ..assignment() };
        let sort = |key: PathExpr| locate_in(&[optional], "MEMBEROF('task')", Clause::OrderBy, &key);
        assert_eq!(sort(path(None, &["project"])).unwrap().1, property(12));
        // A subpath on the same bare key reaches the usual ORDER BY subpath check.
        assert_eq!(sort(path(None, &["project", "part"])).unwrap().1, property(12));
        for key in [path(Some("Assignment"), &["project"]), path(None, &["assignment", "project"])] {
            let expected = ComponentScopeError::SortKeyOutsideQuery { component: "Assignment".into(), name: "project".into() };
            assert_eq!(refusal(sort(key)), expected);
        }
    }

    #[test]
    fn a_component_named_twice_is_one_component() {
        assert_eq!(locate(&[task(), task()], &path(None, &["note"])).unwrap(), (model(1), property(11)));
        assert_eq!(locate(&[task(), task()], &path(Some("Task"), &["note"])).unwrap(), (model(1), property(11)));
    }
}
