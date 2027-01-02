//! One mint per independently interpretable record. Binary fields retain
//! the existing encodings of leaves such as clocks, operations and proofs.
use ankurah_derive::Component;
use ankurah_proto::EntityId;

#[derive(Component)]
#[component(stream_path = "::ankurah_stream", must_understand, mint = "mints/Request.evpack")]
pub(super) struct Request {
    pub from: EntityId,
    pub to: EntityId,
    pub id: Vec<u8>,
    pub auth: Vec<u8>,
    pub method: String,
}

#[derive(Component)]
#[component(stream_path = "::ankurah_stream", must_understand, mint = "mints/Reply.evpack")]
pub(super) struct Reply {
    pub from: EntityId,
    pub to: EntityId,
    pub id: Vec<u8>,
    pub method: String,
}

#[derive(Component)]
#[component(stream_path = "::ankurah_stream", must_understand, mint = "mints/Selection.evpack")]
pub(super) struct Selection {
    pub predicate: Vec<u8>,
    pub order_by: Vec<u8>,
    pub limit: Vec<u8>,
}

#[derive(Component)]
#[component(stream_path = "::ankurah_stream", must_understand, mint = "mints/Subscription.evpack")]
pub(super) struct Subscription {
    pub query: Vec<u8>,
    pub version: i64,
}

#[derive(Component)]
#[component(stream_path = "::ankurah_stream", must_understand, mint = "mints/Transaction.evpack")]
pub(super) struct Transaction {
    pub id: Vec<u8>,
}

#[derive(Component)]
#[component(stream_path = "::ankurah_stream", must_understand, mint = "mints/Failure.evpack")]
pub(super) struct Failure {
    pub message: String,
}

#[derive(Component)]
#[component(stream_path = "::ankurah_stream", must_understand, mint = "mints/Identity.evpack")]
pub(super) struct Identity {
    pub entity: EntityId,
}

#[derive(Component)]
#[component(stream_path = "::ankurah_stream", must_understand, mint = "mints/EventKey.evpack")]
pub(super) struct EventKey {
    pub event: Vec<u8>,
}

#[derive(Component)]
#[component(stream_path = "::ankurah_stream", must_understand, mint = "mints/Known.evpack")]
pub(super) struct Known {
    pub entity: EntityId,
    pub head: Vec<u8>,
}

#[derive(Component)]
#[component(stream_path = "::ankurah_stream", must_understand, mint = "mints/Snapshot.evpack")]
pub(super) struct Snapshot {
    pub entity: EntityId,
    pub buffers: Vec<u8>,
    pub memberships: Vec<u8>,
    pub head: Vec<u8>,
    pub attestations: Vec<u8>,
}

#[derive(Component)]
#[component(stream_path = "::ankurah_stream", must_understand, mint = "mints/Change.evpack")]
pub(super) struct Change {
    pub entity: EntityId,
    pub body: Vec<u8>,
    pub parent: Vec<u8>,
    pub attestations: Vec<u8>,
}

#[derive(Component)]
#[component(stream_path = "::ankurah_stream", must_understand, mint = "mints/Bridge.evpack")]
pub(super) struct Bridge {
    pub entity: EntityId,
    pub count: i64,
}

#[derive(Component)]
#[component(stream_path = "::ankurah_stream", must_understand, mint = "mints/Proof.evpack")]
pub(super) struct Proof {
    pub assertion: Vec<u8>,
}

#[derive(Component)]
#[component(stream_path = "::ankurah_stream", must_understand, mint = "mints/Unavailable.evpack")]
pub(super) struct Unavailable {
    pub entity: EntityId,
    pub denied: bool,
}

#[derive(Component)]
#[component(stream_path = "::ankurah_stream", must_understand, mint = "mints/Lookup.evpack")]
pub(super) struct Lookup {
    pub from: EntityId,
    pub to: EntityId,
    pub id: Vec<u8>,
    pub auth: Vec<u8>,
    pub entity: EntityId,
}

#[derive(Component)]
#[component(stream_path = "::ankurah_stream", must_understand, mint = "mints/Subscribed.evpack")]
pub(super) struct Subscribed {
    pub query: Vec<u8>,
}

#[derive(Component)]
#[component(stream_path = "::ankurah_stream", must_understand, mint = "mints/FetchMember.evpack")]
pub(super) struct FetchMember {
    pub fetch: ankurah_stream::Ref<Request>,
    pub entity: EntityId,
    pub head: Vec<u8>,
}

#[derive(Component)]
#[component(stream_path = "::ankurah_stream", must_understand, mint = "mints/NoDelta.evpack")]
pub(super) struct NoDelta {
    pub entity: EntityId,
}

#[derive(Component)]
#[component(stream_path = "::ankurah_stream", must_understand, mint = "mints/Update.evpack")]
pub(super) struct Update {
    pub from: EntityId,
    pub to: EntityId,
    pub id: Vec<u8>,
}

#[derive(Component)]
#[component(stream_path = "::ankurah_stream", must_understand, mint = "mints/UpdateMember.evpack")]
pub(super) struct UpdateMember {
    pub update: ankurah_stream::Ref<Update>,
    pub entity: EntityId,
    pub count: i64,
    pub relevance: Vec<u8>,
}

#[derive(Component)]
#[component(stream_path = "::ankurah_stream", must_understand, mint = "mints/UpdateEnd.evpack")]
pub(super) struct UpdateEnd {
    pub update: ankurah_stream::Ref<Update>,
}
