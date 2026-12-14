use super::EntityLiveQuery;
use crate::component::ComponentViews;
use crate::internal::prelude::*;
use crate::reactor::ReactorUpdate;
use crate::resultset::ResultSet;
use ankurah_signals::{
    broadcast::BroadcastId,
    porcelain::subscribe::{IntoSubscribeListener, SubscriptionGuard},
    signal::{Listener, ListenerGuard},
    Get, Peek, Signal, Subscribe,
};
use std::marker::PhantomData;

#[derive(Clone)]
pub struct LiveQuery<R: ComponentViews>(pub(super) EntityLiveQuery, pub(super) PhantomData<R>);

impl<R: ComponentViews> From<LiveQuery<R>> for EntityLiveQuery {
    fn from(query: LiveQuery<R>) -> Self { query.0 }
}

impl<R: ComponentViews> std::ops::Deref for LiveQuery<R> {
    type Target = EntityLiveQuery;
    fn deref(&self) -> &Self::Target { &self.0 }
}

impl<R: ComponentViews> LiveQuery<R> {
    /// Resolve typed field names now; defer missing bindings or readiness.
    pub fn update_selection(
        &self,
        selection: impl TryInto<ankql::ast::Selection<ankql::ast::Parsed>, Error = impl Into<RetrievalError>>,
    ) -> Result<(), RetrievalError> {
        let resolution = super::QueryResolution::prepare(
            self.0 .0.context.schema_resolver(),
            R::components(),
            selection.try_into().map_err(Into::into)?,
        )?;
        self.0.update_resolution(resolution)
    }

    /// Replace the selection and await initialization, propagating update or initialization errors.
    /// If superseded by another update, wait for the newer version instead.
    pub async fn update_selection_wait(
        &self,
        selection: impl TryInto<ankql::ast::Selection<ankql::ast::Parsed>, Error = impl Into<RetrievalError>>,
    ) -> Result<(), RetrievalError> {
        self.update_selection(selection)?;
        self.wait_initialized().await
    }

    /// Wait for initialization or its terminal error.
    pub async fn wait_initialized(&self) -> Result<(), RetrievalError> { self.0.wait_initialized().await }

    pub fn resultset(&self) -> ResultSet<R> { self.0 .0.resultset.wrap::<R>(self.context()) }

    /// The query's context, which its views retrieve references through.
    fn context(&self) -> crate::context::Context { crate::context::Context(self.0 .0.context.clone()) }

    pub fn loaded(&self) -> bool { self.0 .0.resultset.is_loaded() }

    pub fn ids(&self) -> Vec<proto::EntityId> { self.0 .0.resultset.keys().collect() }

    pub fn ids_sorted(&self) -> Vec<proto::EntityId> {
        use itertools::Itertools;
        self.0 .0.resultset.keys().sorted().collect()
    }
}

impl<R: ComponentViews> Signal for LiveQuery<R> {
    fn listen(&self, listener: Listener) -> ListenerGuard { self.0 .0.subscription.listen(listener) }

    fn broadcast_id(&self) -> BroadcastId { self.0 .0.subscription.broadcast_id() }
}

impl<R: ComponentViews + Clone + 'static> Get<Vec<R>> for LiveQuery<R> {
    fn get(&self) -> Vec<R> {
        use ankurah_signals::CurrentObserver;
        CurrentObserver::track(&self);
        self.resultset().peek()
    }
}

impl<R: ComponentViews + Clone + 'static> Peek<Vec<R>> for LiveQuery<R> {
    fn peek(&self) -> Vec<R> { self.resultset().peek() }
}

impl<R: ComponentViews> Subscribe<ChangeSet<R>> for LiveQuery<R>
where R: Clone + Send + Sync + 'static
{
    fn subscribe<L>(&self, listener: L) -> SubscriptionGuard
    where L: IntoSubscribeListener<ChangeSet<R>> {
        let listener = listener.into_subscribe_listener();

        let me = self.clone();
        self.0 .0.subscription.subscribe(move |reactor_update: ReactorUpdate| {
            let changeset: ChangeSet<R> = changes_from_update(me.resultset(), reactor_update);
            listener(changeset);
        })
    }
}

fn changes_from_update<R: ComponentViews>(resultset: ResultSet<R>, reactor_update: ReactorUpdate) -> ChangeSet<R> {
    use crate::changes::{ChangeSet, ItemChange};

    let mut changes = Vec::new();

    for item in reactor_update.items {
        let view = crate::resultset::member_view(item.entity, &resultset.2);

        if let Some((_, membership_change)) = item.predicate_relevance.first() {
            match membership_change {
                crate::reactor::MembershipChange::Initial => {
                    changes.push(ItemChange::Initial { item: view });
                }
                crate::reactor::MembershipChange::Add => {
                    changes.push(ItemChange::Add { item: view, events: item.events });
                }
                crate::reactor::MembershipChange::Remove => {
                    changes.push(ItemChange::Remove { item: view, events: item.events });
                }
            }
        } else {
            changes.push(ItemChange::Update { item: view, events: item.events });
        }
    }

    ChangeSet { changes, resultset }
}
