use crate::error::RetrievalError;
use ankql::ast::{Expr, Parsed, Stage};

/// Whether a query may answer from local storage before hearing from a durable peer.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CachePolicy {
    /// Use local results for each selection while the remote subscription proceeds.
    #[default]
    Local,
    /// Wait for a durable answer. A durable node answers from its own storage.
    Durable,
    /// Reserved for reusing previously completed durable answers from cache.
    /// Currently identical to Durable; completed-answer tracking is not implemented.
    /// No ledger is recorded or consulted. See https://github.com/ankurah/ankurah/issues/501.
    Tracked,
}

/// A staged selection and its local-cache preference.
///
/// Pass a selection string followed by up to twelve values in a flat tuple.
/// Each `?` in the predicate takes the next value, as in
/// `("assignee = ? AND deadline < ?", alice, tomorrow)`.
/// For `MEMBEROF(?)` pass a derived component or its ID:
/// ```ignore
/// ctx.query::<Title>(("MEMBEROF(?) ORDER BY name", Playable))?;
/// let playable_id = ctx.resolve_model_id::<Playable>().await?;
/// ctx.query::<Title>(("MEMBEROF(?) ORDER BY name", playable_id))?;
/// ```
pub struct QueryArgs<S: Stage> {
    pub selection: ankql::ast::Selection<S>,
    pub cache_policy: CachePolicy,
}

impl TryInto<QueryArgs<Parsed>> for &str {
    type Error = ankql::error::ParseError;
    fn try_into(self) -> Result<QueryArgs<Parsed>, Self::Error> {
        Ok(QueryArgs { selection: ankql::parser::parse_selection(self)?, cache_policy: CachePolicy::Local })
    }
}
impl TryInto<QueryArgs<Parsed>> for String {
    type Error = ankql::error::ParseError;
    fn try_into(self) -> Result<QueryArgs<Parsed>, Self::Error> {
        Ok(QueryArgs { selection: ankql::parser::parse_selection(&self)?, cache_policy: CachePolicy::Local })
    }
}

macro_rules! args_from_tuples {
    ($args:ident, $first:ident $(, $rest:ident)*) => {
        impl<Q: AsRef<str>, $first: Into<Expr<Parsed>> $(, $rest: Into<Expr<Parsed>>)*> TryFrom<(Q, $first, $($rest,)*)> for $args<Parsed> {
            type Error = ankql::error::ParseError;

            #[allow(non_snake_case)]
            fn try_from((query, $first, $($rest,)*): (Q, $first, $($rest,)*)) -> Result<Self, Self::Error> {
                let mut args: Self = query.as_ref().try_into()?;
                args.selection.predicate = args.selection.predicate.populate([$first.into(), $($rest.into(),)*])?;
                Ok(args)
            }
        }
        args_from_tuples!($args $(, $rest)*);
    };
    ($args:ident) => {};
}
args_from_tuples!(QueryArgs, A, B, C, D, E, F, G, H, I, J, K, L);
pub(super) use args_from_tuples;

impl<S: Stage> From<ankql::ast::Predicate<S>> for QueryArgs<S> {
    fn from(val: ankql::ast::Predicate<S>) -> Self {
        QueryArgs { selection: ankql::ast::Selection { predicate: val, order_by: None, limit: None }, cache_policy: CachePolicy::Local }
    }
}

impl<S: Stage> From<ankql::ast::Selection<S>> for QueryArgs<S> {
    fn from(val: ankql::ast::Selection<S>) -> Self { QueryArgs { selection: val, cache_policy: CachePolicy::Local } }
}

impl From<ankql::error::ParseError> for RetrievalError {
    fn from(e: ankql::error::ParseError) -> Self { RetrievalError::ParseError(e) }
}

pub fn nocache<T: TryInto<ankql::ast::Selection<Parsed>, Error = ankql::error::ParseError>>(
    s: T,
) -> Result<QueryArgs<Parsed>, ankql::error::ParseError> {
    QueryArgs::nocache(s)
}

impl QueryArgs<Parsed> {
    pub fn nocache<T>(s: T) -> Result<Self, ankql::error::ParseError>
    where T: TryInto<ankql::ast::Selection<Parsed>, Error = ankql::error::ParseError> {
        Ok(Self { selection: s.try_into()?, cache_policy: CachePolicy::Durable })
    }
}
