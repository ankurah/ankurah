use crate::error::RetrievalError;
use ankql::ast::{Resolved, Selection};
use futures::future::BoxFuture;

/// A livequery's selection, resolved now or as soon as the node can resolve it.
///
/// Resolution turns field names into property IDs, adds `MemberOf` for each required component, and applies the
/// context's read policy. A livequery subscribes only once it holds a resolved selection.
///
/// ```text
/// ctx.query::<Album>("year > 2020")               Album and its policy loaded   =>  Resolved(selection)
/// ctx.query::<Album>("year > 2020")               Album definition not loaded   =>  Pending(future)
/// ctx.query::<Album>("bogus = 1")                 unknown field                 =>  Err(..) immediately
/// ctx.query::<Entity>(("MEMBEROF(?)", Tag))       Tag needs policy preflight    =>  Pending(future)
/// ```
///
/// A `Pending` future installs missing component definitions from their mints, resolves the selection,
/// and preflights policy for the components it references.
/// The livequery ignores its result if a newer selection has replaced it.
pub(crate) enum QueryResolution {
    /// Ready to apply immediately.
    Resolved(Selection<Resolved>),
    /// Initialization, installation or policy preflight is pending. The livequery spawns this future and installs its result.
    Pending(BoxFuture<'static, Result<Selection<Resolved>, RetrievalError>>),
}
