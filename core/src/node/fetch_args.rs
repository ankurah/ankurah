use ankql::ast::{Expr, Parsed, Predicate, Selection, Stage};
use ankql::error::ParseError;

use super::match_args::args_from_tuples;

/// Where a one-shot fetch may read its results.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ReadPolicy {
    /// Read from a durable peer on an ephemeral node, or locally on a durable node.
    #[default]
    Durable,
    /// Return any readable local matches, even if incomplete. On a miss, request a durable answer.
    LocalFirst,
    /// Use only local storage, even when a durable peer is connected.
    LocalOnly,
}

/// A selection and the read policy for a one-shot fetch.
///
/// Positional values may follow a selection string in a flat tuple, as for [`QueryArgs`](super::QueryArgs).
pub struct FetchArgs<S: Stage> {
    pub selection: Selection<S>,
    pub read_policy: ReadPolicy,
}

impl<S: Stage> FetchArgs<S> {
    pub fn local_first(selection: impl Into<Selection<S>>) -> Self {
        Self { selection: selection.into(), read_policy: ReadPolicy::LocalFirst }
    }

    pub fn local_only(selection: impl Into<Selection<S>>) -> Self {
        Self { selection: selection.into(), read_policy: ReadPolicy::LocalOnly }
    }
}

impl<S: Stage> From<Selection<S>> for FetchArgs<S> {
    fn from(selection: Selection<S>) -> Self { Self { selection, read_policy: ReadPolicy::default() } }
}

impl<S: Stage> From<Predicate<S>> for FetchArgs<S> {
    fn from(predicate: Predicate<S>) -> Self { Self::from(Selection::from(predicate)) }
}

impl TryFrom<&str> for FetchArgs<Parsed> {
    type Error = ParseError;

    fn try_from(input: &str) -> Result<Self, Self::Error> { Ok(ankql::parser::parse_selection(input)?.into()) }
}

impl TryFrom<String> for FetchArgs<Parsed> {
    type Error = ParseError;

    fn try_from(input: String) -> Result<Self, Self::Error> { Self::try_from(input.as_str()) }
}

args_from_tuples!(FetchArgs, A, B, C, D, E, F, G, H, I, J, K, L);
