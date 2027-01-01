//! Detect when a trusted peer's application seed differs from the local seed.
//!
//! An authority shares its seed in the presence packet, including the optional application name.
//! An unseeded follower adopts the first trusted seed. On a mismatch, the follower refuses the
//! connection and optionally resets its store. If the node halts with `NodeHaltReason::Reset`, wait
//! for [`Node::reset`] to succeed before opening a fresh node on the same store.
//!
//! Either role works on a durable or ephemeral node. Only enable reset when the application
//! controls the entire local store. Restrict writes to [`ApplicationSeed`] to trusted local
//! code. A second seed in the store makes the application's identity ambiguous on restart.
//!
//! ```no_run
//! use ankurah::{Node, PeerOrigin, PermissiveAgent};
//! use ankurah_app_managed_node::{AppManagedNode, OnSeedMismatch};
//! # use ankurah_storage_sled::SledStorageEngine;
//! # use std::sync::Arc;
//! # async fn example(se1: Arc<SledStorageEngine>, se2: Arc<SledStorageEngine>) -> anyhow::Result<()> {
//! let node = Node::builder(se1, PermissiveAgent::new()).durable().extension(AppManagedNode::authority())?.build();
//!
//! // When initializing the database for the first time.
//! node.with_ext(|app: &AppManagedNode<_, _>| app.create_seed(Some("Music".into())))
//!     .expect("AppManagedNode is configured").await?;
//!
//! let follower = AppManagedNode::follower(
//!     |_, sender| matches!(sender.origin(), PeerOrigin::Dialed("wss://sync.example.org/ws")),
//!     OnSeedMismatch::Reset,
//! );
//! let other = Node::builder(se2, PermissiveAgent::new()).extension(follower)?.build();
//! # Ok(())
//! # }
//! ```

use std::sync::OnceLock;

use ankurah::{
    error::{MutationError, NodeDropped, RetrievalError},
    policy::PolicyAgent,
    proto::{Attested, Event, Membership, Presence},
    selection,
    storage::StorageEngine,
    BaseComponent, CallContext, Component, EntityId, FetchArgs, Mutable, Node, NodeExtension, PeerRefusal, PeerSender, PresenceDataError,
    WeakNode,
};
use async_trait::async_trait;
use bincode::Options;
use futures::lock::Mutex;

/// Identifies `AppManagedNode` in the node presence packet.
pub const EXTENSION_ID: EntityId = ankurah::minted_id!("extension.evpack");

/// The ID of this record identifies one initialization of the application's database.
#[derive(Component, Debug, serde::Serialize, serde::Deserialize)]
#[component(no_ffi)]
pub struct ApplicationSeed {
    /// For display only.
    #[active_type(LWW)]
    pub application_name: Option<String>,
}

/// What to do when a trusted peer has a different seed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnSeedMismatch {
    /// Refuse the connection and keep local data.
    Refuse,
    /// Reset the local node and refuse the connection. Await [`Node::reset`]
    /// before reopening the store, since a connection may close during the wipe.
    Reset,
}

/// Use [`Node::with_ext`] to create or inspect the local application seed.
pub struct AppManagedNode<SE, PA: PolicyAgent> {
    node: OnceLock<WeakNode<SE, PA>>,
    role: Role,
    seed: Mutex<Option<Attested<Event>>>,
}

type TrustPeer = dyn Fn(&Presence, &dyn PeerSender) -> bool + Send + Sync;

enum Role {
    Authority,
    Follower { trust: Box<TrustPeer>, on_mismatch: OnSeedMismatch },
}

impl<SE: StorageEngine + 'static, PA: PolicyAgent> AppManagedNode<SE, PA> {
    /// Share the local application's seed with connecting peers.
    pub fn authority() -> Self { Self::new(Role::Authority) }

    /// Adopt a trusted seed when unseeded and apply the mismatch policy when seeds differ.
    pub fn follower(trust: impl Fn(&Presence, &dyn PeerSender) -> bool + Send + Sync + 'static, on_mismatch: OnSeedMismatch) -> Self {
        Self::new(Role::Follower { trust: Box::new(trust), on_mismatch })
    }

    fn new(role: Role) -> Self { Self { node: OnceLock::new(), role, seed: Mutex::new(None) } }

    fn node(&self) -> Result<Node<SE, PA>, NodeDropped> { self.node.get().and_then(WeakNode::upgrade).ok_or(NodeDropped) }

    /// Create a local seed with the node's authority. Returns [`MutationError::AlreadyExists`] if seeded.
    #[allow(clippy::result_large_err, reason = "Preserve the typed transaction error.")]
    pub async fn create_seed(&self, application_name: Option<String>) -> Result<EntityId, MutationError> {
        let mut seed = self.seed.lock().await;
        self.load_seed(&mut seed).await?;
        if seed.is_some() {
            return Err(MutationError::AlreadyExists);
        }
        let node = self.node()?;
        let txn = node.privileged_context().begin();
        let created = txn.create(&ApplicationSeed { application_name }).await?.read()?;
        txn.commit().await?;
        *seed = Some(created.history().genesis().await?);
        Ok(created.id())
    }

    /// Return the local seed's genesis event and any attestations, or `None` until a seed is created or adopted.
    pub async fn seed(&self) -> Result<Option<Attested<Event>>, RetrievalError> {
        let mut seed = self.seed.lock().await;
        self.load_seed(&mut seed).await?;
        Ok(seed.clone())
    }

    async fn load_seed(&self, cached: &mut Option<Attested<Event>>) -> Result<(), RetrievalError> {
        let node = self.node()?;
        // A reset wipes the stored seed, so the cached one must not outlive a halt.
        if let Some(reason) = node.state().value().halt_reason() {
            return Err(reason.clone().into());
        }
        if cached.is_some() {
            return Ok(());
        }
        let context = node.privileged_context();
        let mut seeds = context.fetch::<ApplicationSeed>(FetchArgs::local_only(selection!("true LIMIT 2"))).await?;
        if seeds.len() > 1 {
            return Err(RetrievalError::InvalidState("more than one application seed".into()));
        }
        if let Some(seed) = seeds.pop() {
            *cached = Some(seed.history().genesis().await?);
        }
        Ok(())
    }

    async fn accept_seed(&self, seed: Attested<Event>, on_mismatch: OnSeedMismatch) -> anyhow::Result<()> {
        let mut local = self.seed.lock().await;
        self.load_seed(&mut local).await?;
        match local.as_ref() {
            None => {
                self.node()?.import_events(std::slice::from_ref(&seed)).await?;
                *local = Some(seed);
            }
            Some(current) if current.payload.entity_id == seed.payload.entity_id => {}
            Some(_) => {
                drop(local);
                if on_mismatch == OnSeedMismatch::Reset {
                    self.node()?.reset().await?;
                }
                anyhow::bail!("the peer has a different application seed")
            }
        }
        Ok(())
    }
}

#[async_trait]
impl<SE: StorageEngine + 'static, PA: PolicyAgent> NodeExtension<SE, PA> for AppManagedNode<SE, PA> {
    fn id(&self) -> EntityId { EXTENSION_ID }
    fn name(&self) -> &'static str { "AppManagedNode" }

    fn inject_node(&self, node: WeakNode<SE, PA>) { self.node.get_or_init(|| node); }

    /// Include the application's genesis event and its attestations in the node presence packet.
    async fn provide_presence_data<'a>(
        &'a self,
        _: CallContext<'a, PresenceDataError>,
        _: (),
    ) -> Result<Option<Vec<u8>>, PresenceDataError> {
        let Role::Authority = self.role else { return Ok(None) };
        let Some(seed) = self.seed().await.map_err(|e| PresenceDataError(e.to_string()))? else { return Ok(None) };
        bincode::serialize(&seed).map(Some).map_err(|e| PresenceDataError(e.to_string()))
    }

    /// Adopt a trusted peer's seed if unseeded, or apply the mismatch policy if the seeds differ.
    async fn before_peer_registration<'a>(
        &'a self,
        mut ctx: CallContext<'a, PeerRefusal>,
        (presence, sender): (&Presence, &dyn PeerSender),
    ) -> Result<Option<()>, PeerRefusal> {
        let Role::Follower { ref trust, on_mismatch } = self.role else { return Ok(None) };
        let Some(bytes) = presence.extensions.get(&EXTENSION_ID) else { return Ok(None) };
        // TODO: Include the peer's verified node id once handshakes are signed.
        if !trust(presence, sender) {
            tracing::debug!("Ignoring seed data from untrusted peer {}", presence.node_id);
            return Ok(None);
        }
        let Some(seed) = ApplicationSeed::decode(bytes) else {
            tracing::warn!("Ignoring invalid seed data from {}", presence.node_id);
            return Ok(None);
        };
        ctx.on_complete(async move { self.accept_seed(seed, on_mismatch).await.map_err(|e| PeerRefusal(e.to_string())) });
        Ok(None)
    }
}

impl ApplicationSeed {
    fn decode(bytes: &[u8]) -> Option<Attested<Event>> {
        let seed: Attested<Event> = bincode::options().with_fixint_encoding().with_limit(bytes.len() as u64).deserialize(bytes).ok()?;
        let event = &seed.payload;
        let expected = Membership::Add(Self::descriptor().id());
        let only_seed = event.operations().memberships().eq([&expected]);
        if !only_seed || !event.is_entity_create() || event.validate_structure().is_err() {
            return None;
        }
        // A mismatch can wipe the store without importing this event. Check its payload first.
        let name = Self::descriptor().properties.first()?.id;
        for (backend, operations) in event.operations().backends() {
            if backend != "lww" {
                return None;
            }
            for operation in operations {
                let changes = ankurah::core::property::backend::lww::decode_changes(operation).ok()?;
                for (property, value) in changes {
                    if property != name || !matches!(value, None | Some(ankurah::value::Value::String(_))) {
                        return None;
                    }
                }
            }
        }
        Some(seed)
    }
}
