//! Notify observers after a whole batch becomes visible.

#[cfg(feature = "signals")]
use ankurah_signals::{broadcast::Broadcast, BroadcastId};

// Keep the signal with the stable entity across component writes.
// Allocate a listener list only for entities that are actually observed.
#[derive(Default, Debug)]
pub(crate) struct EntitySignal {
    #[cfg(feature = "signals")]
    broadcast: std::sync::OnceLock<Broadcast>,
}

impl EntitySignal {
    #[cfg(feature = "signals")]
    pub(crate) fn broadcast(&self) -> Broadcast { self.broadcast.get_or_init(Broadcast::new).clone() }

    pub(crate) fn record(&self, _changes: &mut Changes) {
        #[cfg(feature = "signals")]
        if let Some(broadcast) = self.broadcast.get() {
            _changes.pending.entry(broadcast.id()).or_insert_with(|| broadcast.clone());
        }
    }
}

#[derive(Default)]
pub(crate) struct Changes {
    #[cfg(feature = "signals")]
    pending: std::collections::BTreeMap<BroadcastId, Broadcast>,
}

impl Changes {
    pub(crate) fn notify(self) {
        #[cfg(feature = "signals")]
        for broadcast in self.pending.into_values() {
            broadcast.send(());
        }
    }
}

// Select the impls here so the derive never tests the consuming crate's features.
#[cfg(feature = "signals")]
#[doc(hidden)]
#[macro_export]
macro_rules! __impl_stream_signals {
    ($view:ident) => {
        impl $crate::signals::Signal for $view<'_> {
            fn listen(&self, listener: $crate::signals::signal::Listener) -> $crate::signals::signal::ListenerGuard {
                $crate::signals::Signal::listen(&self.0, listener)
            }

            fn broadcast_id(&self) -> $crate::signals::BroadcastId { $crate::signals::Signal::broadcast_id(&self.0) }
        }

        impl $crate::signals::Subscribe<Self> for $view<'static> {
            fn subscribe<F>(&self, listener: F) -> $crate::signals::SubscriptionGuard
            where F: $crate::signals::subscribe::IntoSubscribeListener<Self> {
                let listener = listener.into_subscribe_listener();
                let view = ::std::clone::Clone::clone(self);
                let guard =
                    $crate::signals::Signal::listen(self, ::std::sync::Arc::new(move |_| listener(::std::clone::Clone::clone(&view))));
                $crate::signals::SubscriptionGuard::new(guard)
            }
        }
    };
}

#[cfg(not(feature = "signals"))]
#[doc(hidden)]
#[macro_export]
macro_rules! __impl_stream_signals {
    ($view:ident) => {};
}
