use ankql::ast::{Comparison, ComparisonOperator, Predicate, Resolved, Selection};
use ankurah_core::{entity::TemporaryEntity, error::RetrievalError, selection::filter::evaluate_predicate};
use ankurah_core_types::Value;
use ankurah_proto::{Attested, EntityState, PropertyId};

/// Finish a storage selection after candidate retrieval. Filtering precedes
/// global ordering and LIMIT, including when candidates came from several materializations.
pub fn select_states(
    states: Vec<Attested<EntityState>>,
    selection: &Selection<Resolved>,
) -> Result<Vec<Attested<EntityState>>, RetrievalError> {
    let mut filter = RowFilter::new(selection);
    let mut result = Vec::new();
    for row in states {
        if filter.full() {
            break;
        }
        result.extend(filter.push(row)?);
    }
    result.extend(filter.finish());
    Ok(result)
}

/// Stream rows when the source supplies the order. Only a global sort that
/// couldn't be pushed into the storage engine needs a complete set of matches.
pub struct RowFilter<'a> {
    selection: &'a Selection<Resolved>,
    emitted: u64,
    sort: Vec<(Attested<EntityState>, TemporaryEntity)>,
}

impl<'a> RowFilter<'a> {
    pub fn new(selection: &'a Selection<Resolved>) -> Self { Self { selection, emitted: 0, sort: Vec::new() } }

    pub fn full(&self) -> bool { self.selection.limit.is_some_and(|limit| self.emitted >= limit) }

    pub fn push(&mut self, row: Attested<EntityState>) -> Result<Option<Attested<EntityState>>, RetrievalError> {
        if self.full() {
            return Ok(None);
        }
        if !matches!(self.selection.predicate, Predicate::True) || self.selection.order_by.is_some() {
            let entity = TemporaryEntity::new(row.payload.entity_id, &row.payload.state)?;
            if !evaluate_predicate(&entity, &self.selection.predicate).unwrap_or(false) {
                return Ok(None);
            }
            if let Some(order_by) = &self.selection.order_by {
                self.sort.push((row, entity));
                // Keep at most two runs of K rows. Stable sorting preserves
                // source order across ties just as one final sort would.
                if let Some(k) = self.selection.limit.and_then(|n| usize::try_from(n).ok()) {
                    if self.sort.len() >= k.saturating_mul(2) {
                        self.sort.sort_by(|(_, a), (_, b)| crate::sorting::compare_items(a, b, order_by));
                        self.sort.truncate(k);
                    }
                }
                return Ok(None);
            }
        }
        self.emitted += 1;
        Ok(Some(row))
    }

    pub fn finish(mut self) -> impl Iterator<Item = Attested<EntityState>> {
        if let Some(order_by) = &self.selection.order_by {
            self.sort.sort_by(|(_, a), (_, b)| crate::sorting::compare_items(a, b, order_by));
        }
        let limit = self.selection.limit.and_then(|n| usize::try_from(n).ok()).unwrap_or(usize::MAX);
        self.sort.into_iter().take(limit).map(|(row, _)| row)
    }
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
