use crate::error::RetrievalError;
use ankql::ast::{Resolved, Selection};
use futures::future::BoxFuture;

/// A livequery's selection, resolved now or as soon as the node can resolve it.
///
/// Resolution turns field names into property IDs, adds `MemberOf` for each required component, and applies the
/// context's read policy. A livequery subscribes only once it holds a resolved selection.
///
/// ```text
/// ctx.query::<Album>("year > 2020")               catalog loaded and has Album  =>  Resolved(selection)
/// ctx.query::<Album>("year > 2020")               catalog loading, or no Album  =>  Pending(future)
/// ctx.query::<Album>("bogus = 1")                 unknown field                 =>  Err(..) immediately
/// ctx.query::<Entity>(("MEMBEROF(?)", Tag))       Tag needs policy preflight    =>  Pending(future)
/// ```
///
/// A `Pending` future waits for the catalog only if IDs are missing, then installs or registers
/// declarations as needed and preflights policy for additional components named by the selection.
/// The livequery ignores its result if a newer selection has replaced it.
pub(crate) enum QueryResolution {
    /// Ready to subscribe immediately.
    Resolved(Selection<Resolved>),
    /// Readiness or registration still pending; the livequery spawns this future and installs its result.
    Pending(BoxFuture<'static, Result<Selection<Resolved>, RetrievalError>>),
}
