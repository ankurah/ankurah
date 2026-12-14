use ankql::ast::{Comparison, ComparisonOperator, Predicate, Resolved, Selection};
use ankurah_core::{entity::TemporaryEntity, error::RetrievalError, selection::filter::evaluate_predicate};
use ankurah_core_types::Value;
use ankurah_proto::{Attested, EntityState, PropertyId};

/// Finish a storage selection after candidate retrieval. Filtering precedes
/// global ordering and LIMIT, including when candidates came from several materializations.
pub fn select_states(
    mut states: Vec<Attested<EntityState>>,
    selection: &Selection<Resolved>,
) -> Result<Vec<Attested<EntityState>>, RetrievalError> {
    if !matches!(selection.predicate, Predicate::True) || selection.order_by.is_some() {
        let mut matches = Vec::new();
        for state in states {
            let entity = TemporaryEntity::new(state.payload.entity_id, &state.payload.state)?;
            if evaluate_predicate(&entity, &selection.predicate).unwrap_or(false) {
                matches.push((state, entity));
            }
        }
        if let Some(order_by) = &selection.order_by {
            matches.sort_by(|(_, a), (_, b)| crate::sorting::compare_items(a, b, order_by));
        }
        states = matches.into_iter().map(|(state, _)| state).collect();
    }
    if let Some(limit) = selection.limit {
        states.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
    }
    Ok(states)
}

/// Text reference columns need value comparisons. Engines handle the primary
/// ID column separately for durable ID bounds.
pub fn needs_reference_filter(comparison: Comparison<'_, Resolved>) -> bool {
    use ComparisonOperator::*;
    if !matches!(comparison.operator, GreaterThan | GreaterThanOrEqual | LessThan | LessThanOrEqual) {
        return false;
    }
    match comparison.path_op_lit() {
        Some((path, _, Value::Ref(_))) => path.property_id() != PropertyId::Id,
        Some((_, _, Value::LocalRef { .. } | Value::StreamRef { .. })) => true,
        Some(_) => false,
        // A path-to-path comparison can also involve two slot values.
        None => true,
    }
}

/// Sort reference properties by target kind, binary identity and numeric slot.
/// An unknown property might also hold a reference. Keep LIMIT after that sort.
pub fn needs_reference_sort(selection: &Selection<Resolved>, lookup: impl Fn(PropertyId) -> Option<ankurah_core_types::ValueType>) -> bool {
    selection.order_by.iter().flatten().any(|order| {
        let property = order.path.property_id();
        property != PropertyId::Id && order.path.is_simple() && matches!(lookup(property), None | Some(ankurah_core_types::ValueType::Ref))
    })
}
