use ankurah_core::util::safemap::SafeMap;
use ankurah_core::{
    error::{MutationError, RetrievalError},
    schema::CatalogResolver,
    storage::{
        transaction_call, CommittedEntityWrite, LockName, LockTable, MapRead, MapRows, MapWrite, StorageCommitOutcome, StorageCommitResult,
        StorageEngine, StorageTransaction,
    },
};
use ankurah_proto::{Attested, Clock, ComponentId, EntityId, EntityState, Event, EventId, State, SystemComponent};
use ankurah_storage_common::naming;
use anyhow::Result;
use async_trait::async_trait;
use futures::StreamExt;
use send_wrapper::SendWrapper;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, RwLock};
use wasm_bindgen::prelude::*;

use crate::{
    bucket::{IndexedDBBucket, PreparedIndexedDbMaterialization},
    database::Database,
    statics::*,
    util::{cb_future::cb_future, cb_stream::cb_stream, object::Object, require::WBGRequire},
};
#[cfg(debug_assertions)]
use std::sync::atomic::{AtomicBool, Ordering};

pub(crate) mod maps;
pub(crate) mod query;
mod transaction;
pub use maps::{IndexedDbMapSnapshot, MapError};
pub use transaction::IndexedDbTransaction;

const MODEL_REGISTRATIONS_STORE: &str = "model_registrations";

fn system_label(model: SystemComponent) -> &'static str {
    match model {
        SystemComponent::Model => "_ankurah_model",
        SystemComponent::Property => "_ankurah_property",
        SystemComponent::ModelProperty => "_ankurah_model_property",
    }
}

fn model_registration_key(model: &ComponentId) -> String {
    format!("model\0{}", serde_json::to_string(model).expect("ComponentId always serializes"))
}

fn name_registration_key(name: &str) -> String { format!("name\0{name}") }

async fn registered_materialization_name(db: &Database, model: &ComponentId) -> Result<Option<String>, RetrievalError> {
    let db_connection = db.get_connection().await;
    let key = model_registration_key(model);
    SendWrapper::new(async move {
        let transaction = db_connection.transaction_with_str(MODEL_REGISTRATIONS_STORE).require("create model registration transaction")?;
        let store = transaction.object_store(MODEL_REGISTRATIONS_STORE).require("get model registration store")?;
        let request = store.get(&JsValue::from_str(&key)).require("get model registration")?;
        cb_future(&request, "success", "error").await.require("await model registration")?;
        Ok(request.result().require("get model registration result")?.as_string())
    })
    .await
}

fn entity_model_prefix(entity: EntityId) -> String { format!("{}\0", entity.to_base64()) }

fn entity_model_key(entity: EntityId, model: &ComponentId) -> String {
    format!("{}{}", entity_model_prefix(entity), serde_json::to_string(model).expect("ComponentId always serializes"))
}

pub(crate) async fn associated_models_in_store(
    associations: &web_sys::IdbObjectStore,
    entity_id: EntityId,
) -> Result<BTreeSet<ComponentId>, RetrievalError> {
    let prefix = entity_model_prefix(entity_id);
    let upper = format!("{prefix}{}", '\u{ffff}');
    let range =
        web_sys::IdbKeyRange::bound(&JsValue::from_str(&prefix), &JsValue::from_str(&upper)).require("create entity-model range")?;
    let request = associations.open_key_cursor_with_range(&range).require("scan entity models")?;
    let mut stream = cb_stream(&request, "success", "error");
    let mut models = BTreeSet::new();
    while let Some(result) = stream.next().await {
        let cursor_result = result.require("entity-model cursor error")?;
        if cursor_result.is_null() || cursor_result.is_undefined() {
            break;
        }
        let cursor = cursor_result.dyn_into::<web_sys::IdbCursor>().require("cast entity-model cursor")?;
        let key = cursor.key().require("get entity-model key")?.as_string().require("entity-model key is string")?;
        let encoded = key.strip_prefix(&prefix).require("entity-model key prefix")?;
        models.insert(serde_json::from_str(encoded).map_err(RetrievalError::storage)?);
        cursor.continue_().require("advance entity-model cursor")?;
    }
    Ok(models)
}

/// IndexedDB implementation of the model-independent storage contract.
pub struct IndexedDBStorageEngine {
    /// One shared schema and physical-name map per materialization.
    materializations: SafeMap<ComponentId, Arc<tokio::sync::OnceCell<Arc<IndexedDBBucket>>>>,
    // We need SendWrapper because despite the ability to declare an async trait as ?Send,
    // we can't define StorageEngine as optionally Send or !Send.
    // This appears not to be an issue with the macro, but rather the inability to add supplemental bindings on Generic associated types?
    // A lot of time could be potentially burned on this, so we're just going to use SendWrapper for now.
    // See this thread for more information
    // https://users.rust-lang.org/t/send-not-send-variant-of-async-trait-object-without-duplication/115294
    /// Shared IndexedDB database handle.
    pub db: Database,
    /// The catalog resolver, injected post-construction by `Node` (see
    /// `StorageEngine::set_catalog_resolver`). Shared with every bucket: the
    /// name SOURCE for the engine-owned durable id-to-field map (the
    /// `property_columns` object store). Weak so storage never keeps the node
    /// alive. (Wasm is single-threaded, but the trait signature requires these
    /// `Sync` types; `std::sync` works fine here.)
    resolver: Arc<RwLock<Option<std::sync::Weak<dyn CatalogResolver>>>>,
    /// The lock names this engine's open storage transactions hold, which
    /// keep this tab's transactions under one name one at a time.
    map_locks: LockTable,
    #[cfg(debug_assertions)]
    /// Runtime test switch for disabling open-ended scan prefix guards.
    pub prefix_guard_disabled: std::sync::Arc<AtomicBool>,
}

impl IndexedDBStorageEngine {
    async fn select<T: Send>(
        &self,
        selection: &ankql::ast::Selection<ankql::ast::Resolved>,
        project: fn(Attested<EntityState>) -> T,
    ) -> Result<Vec<T>, RetrievalError> {
        let plan = ankurah_storage_common::materialization_plan::MaterializationPlan::new(selection);
        if let Some((model, selection)) = plan.indexed_materialization() {
            if registered_materialization_name(&self.db, &model).await?.is_none() {
                return Ok(Vec::new());
            }
            return self.materialization(&model).await?.select(&selection, project).await;
        }
        query::fetch(&self.db, selection, project).await
    }

    /// Open or create an IndexedDB-backed storage engine.
    pub async fn open(name: &str) -> anyhow::Result<Self> {
        let db = Database::open(name).await?;
        Ok(Self {
            db,
            materializations: SafeMap::new(),
            resolver: Arc::new(RwLock::new(None)),
            map_locks: LockTable::default(),
            #[cfg(debug_assertions)]
            prefix_guard_disabled: std::sync::Arc::new(AtomicBool::new(false)),
        })
    }

    /// Delete the named IndexedDB database.
    pub async fn cleanup(name: &str) -> anyhow::Result<()> { Database::cleanup(name).await }

    /// Get the database name
    pub fn name(&self) -> &str { self.db.name() }

    async fn catalog_registered_label(&self, model: &ComponentId) -> Option<String> {
        if let ComponentId::System(system) = model {
            return Some(system_label(*system).to_owned());
        }
        let resolver = self.resolver.read().unwrap().as_ref().and_then(std::sync::Weak::upgrade)?;
        resolver.get_model_label(model).await
    }

    /// Return the immutable physical materialization name for `model`,
    /// assigning it on first use. The IndexedDB-private registry is
    /// authoritative, so reopening an existing model does not require a ready
    /// catalog resolver.
    async fn get_or_insert_unique_durable_materialization_name(&self, model: &ComponentId) -> Result<String, RetrievalError> {
        if let Some(name) = registered_materialization_name(&self.db, model).await? {
            return Ok(name);
        }
        // Resolver access is intentionally after the durable miss.
        let desired = self.catalog_registered_label(model).await.as_deref().map(naming::sanitize);
        let model = *model;
        let model_key = model_registration_key(&model);
        let db_connection = self.db.get_connection().await;
        SendWrapper::new(async move {
            let transaction = db_connection
                .transaction_with_str_and_mode(MODEL_REGISTRATIONS_STORE, web_sys::IdbTransactionMode::Readwrite)
                .require("create writable model registration transaction")?;
            let store = transaction.object_store(MODEL_REGISTRATIONS_STORE).require("get model registration store")?;

            let get = store.get(&JsValue::from_str(&model_key)).require("recheck model registration")?;
            cb_future(&get, "success", "error").await.require("await model registration recheck")?;
            if let Some(existing) = get.result().require("get model registration recheck result")?.as_string() {
                return Ok(existing);
            }

            let prefix = "name\0";
            let upper = format!("{prefix}{}", '\u{ffff}');
            let range = web_sys::IdbKeyRange::bound(&JsValue::from_str(prefix), &JsValue::from_str(&upper))
                .require("create model-name registration range")?;
            let cursor_request = store.open_key_cursor_with_range(&range).require("scan registered materialization names")?;
            let mut stream = crate::util::cb_stream::cb_stream(&cursor_request, "success", "error");
            let mut taken = std::collections::HashSet::new();
            while let Some(result) = stream.next().await {
                let cursor_result = result.require("model-name registration cursor error")?;
                if cursor_result.is_null() || cursor_result.is_undefined() {
                    break;
                }
                let cursor = cursor_result.dyn_into::<web_sys::IdbCursor>().require("cast model-name registration cursor")?;
                if let Some(key) = cursor.key().require("get model-name registration key")?.as_string() {
                    if let Some(name) = key.strip_prefix(prefix) {
                        taken.insert(name.to_owned());
                    }
                }
                cursor.continue_().require("advance model-name registration cursor")?;
            }
            for system in [SystemComponent::Model, SystemComponent::Property, SystemComponent::ModelProperty] {
                taken.insert(naming::sanitize(system_label(system)));
            }

            let materialization_name = match model {
                ComponentId::EntityId(id) => match desired.as_deref() {
                    Some(label) => naming::dedupe(label, &id, |name| taken.contains(name)),
                    None => naming::fallback("m", &id, |name| taken.contains(name)),
                }
                .map_err(|error| RetrievalError::Other(error.to_string()))?,
                ComponentId::System(system) => {
                    let fixed = naming::sanitize(system_label(system));
                    let reverse = store.get(&JsValue::from_str(&name_registration_key(&fixed))).require("check reserved system name")?;
                    cb_future(&reverse, "success", "error").await.require("await reserved system name check")?;
                    if !reverse.result().require("get reserved system name result")?.is_undefined() {
                        return Err(RetrievalError::Other(format!(
                            "reserved system model {model} cannot claim its physical materialization name {fixed:?}"
                        )));
                    }
                    fixed
                }
            };
            let put_model = store
                .put_with_key(&JsValue::from_str(&materialization_name), &JsValue::from_str(&model_key))
                .require("write model registration")?;
            cb_future(&put_model, "success", "error").await.require("await model registration write")?;
            let put_name = store
                .put_with_key(&JsValue::from_str(&model_key), &JsValue::from_str(&name_registration_key(&materialization_name)))
                .require("write materialization-name registration")?;
            cb_future(&put_name, "success", "error").await.require("await materialization-name registration write")?;
            cb_future(&transaction, "complete", "error").await.require("complete model registration transaction")?;
            Ok(materialization_name)
        })
        .await
    }

    async fn materialization(&self, model: &ComponentId) -> Result<Arc<IndexedDBBucket>, RetrievalError> {
        self.materializations
            .get_or_default(*model)
            .get_or_try_init(|| async {
                let materialization_name = self.get_or_insert_unique_durable_materialization_name(model).await?;
                Ok(Arc::new(IndexedDBBucket {
                    db: self.db.clone(),
                    model_id: *model,
                    materialization_name,
                    mutex: tokio::sync::Mutex::new(()),
                    resolver: self.resolver.clone(),
                    property_columns: Arc::new(RwLock::new(BTreeMap::new())),
                    property_columns_loaded: std::sync::atomic::AtomicBool::new(false),
                    #[cfg(debug_assertions)]
                    prefix_guard_disabled: self.prefix_guard_disabled.clone(),
                }))
            })
            .await
            .cloned()
    }

    /// For wasm tests: enable/disable prefix guard at runtime
    #[cfg(debug_assertions)]
    pub fn set_prefix_guard_disabled(&self, disabled: bool) { self.prefix_guard_disabled.store(disabled, Ordering::Relaxed); }
}

/// Cancel partial writes when a future errors or is dropped before the transaction completes.
struct AbortUnfinishedTransaction(web_sys::IdbTransaction);

impl Drop for AbortUnfinishedTransaction {
    fn drop(&mut self) { let _ = self.0.abort(); }
}

/// Wait for `transaction` to complete, committing every request made in it,
/// once no more are made: the failure that aborted it instead, if one did, as
/// IndexedDB reported it. A request that fails aborts its transaction, so the
/// abort carries its failure.
async fn completed(transaction: &web_sys::IdbTransaction) -> Result<(), RetrievalError> {
    match cb_future(transaction, "complete", "abort").await {
        Ok(_) => Ok(()),
        Err(_) => Err(aborted(transaction)),
    }
}

/// Why `transaction` aborted, once it has: the DOMException's name and
/// message, or that it said nothing.
fn aborted(transaction: &web_sys::IdbTransaction) -> RetrievalError {
    let failure = match transaction.error() {
        Some(exception) => format!("{}: {}", exception.name(), exception.message()),
        None => "the transaction aborted without saying why".to_owned(),
    };

    RetrievalError::Other(format!("IndexedDB aborted a transaction: {failure}"))
}

#[async_trait]
impl StorageEngine for IndexedDBStorageEngine {
    type Value = JsValue;
    type Transaction<'a> = IndexedDbTransaction<'a>;
    type Snapshot = IndexedDbMapSnapshot;

    fn transaction(&self) -> Self::Transaction<'_> { IndexedDbTransaction::new(self) }

    /// A snapshot that begins reading at its first read.
    async fn map_snapshot(&self, locks: &[LockName]) -> Result<IndexedDbMapSnapshot, RetrievalError> {
        Ok(IndexedDbMapSnapshot::new(self.db.clone(), locks))
    }

    async fn get_state(&self, id: EntityId) -> Result<Attested<EntityState>, RetrievalError> { load_state(&self.db, id).await }

    async fn fetch_states(
        &self,
        selection: &ankql::ast::Selection<ankql::ast::Resolved>,
    ) -> Result<Vec<Attested<EntityState>>, RetrievalError> {
        self.select(selection, std::convert::identity).await
    }

    async fn select_heads(
        &self,
        selection: &ankql::ast::Selection<ankql::ast::Resolved>,
    ) -> Result<Vec<ankurah_proto::KnownEntity>, RetrievalError> {
        self.select(selection, |row| ankurah_proto::KnownEntity { entity_id: row.payload.entity_id, head: row.payload.state.head }).await
    }

    fn scan_states<'a>(&'a self, selection: &'a ankql::ast::Selection<ankql::ast::Resolved>) -> ankurah_core::storage::SelectionStream<'a> {
        // A cursor cannot remain active between arbitrary polls in a browser.
        // Close its transaction first and verify each point read against it.
        use futures::{stream, TryStreamExt};
        Box::pin(
            stream::once(self.select_heads(selection))
                .map_ok(move |heads| {
                    stream::try_unfold(heads.into_iter(), move |mut heads| async move {
                        let Some(head) = heads.next() else { return Ok(None) };
                        Ok(Some((self.selected_state(&head).await?, heads)))
                    })
                })
                .try_flatten(),
        )
    }

    async fn get_events(&self, event_ids: Vec<EventId>) -> Result<Vec<Attested<Event>>, RetrievalError> {
        let db_connection = self.db.get_connection().await;
        SendWrapper::new(async move {
            let transaction = db_connection.transaction_with_str("events").require("create event read transaction")?;
            let store = transaction.object_store("events").require("get events store")?;
            let mut events = Vec::new();
            for event_id in event_ids {
                let request = store.get(&JsValue::from_str(&event_id.to_base64())).require("get event")?;
                cb_future(&request, "success", "error").await.require("await event")?;
                let value = request.result().require("get event result")?;
                if !value.is_null() && !value.is_undefined() {
                    events.push(event_from_object(&Object::new(value))?);
                }
            }
            Ok::<_, RetrievalError>(events)
        })
        .await
    }

    async fn dump_entity_events(&self, id: EntityId) -> Result<Vec<Attested<Event>>, RetrievalError> {
        let db_connection = self.db.get_connection().await;
        SendWrapper::new(async move {
            let transaction = db_connection.transaction_with_str("events").require("create event read transaction")?;
            let store = transaction.object_store("events").require("get events store")?;
            let index = store.index("by_entity_id").require("get entity id index")?;
            let range = web_sys::IdbKeyRange::only(&JsValue::from_str(&id.to_base64())).require("create entity id range")?;
            let request = index.open_cursor_with_range(&range).require("scan entity events")?;
            let mut stream = cb_stream(&request, "success", "error");
            let mut events = Vec::new();
            while let Some(result) = stream.next().await {
                let cursor_result = result.require("entity event cursor error")?;
                if cursor_result.is_null() || cursor_result.is_undefined() {
                    break;
                }
                let cursor = cursor_result.dyn_into::<web_sys::IdbCursorWithValue>().require("cast entity event cursor")?;
                events.push(event_from_object(&Object::new(cursor.value().require("get event cursor value")?))?);
                cursor.continue_().require("advance entity event cursor")?;
            }
            Ok(events)
        })
        .await
    }

    fn set_catalog_resolver(&self, resolver: std::sync::Weak<dyn CatalogResolver>) { *self.resolver.write().unwrap() = Some(resolver); }

    async fn delete_all(&self) -> Result<bool, MutationError> {
        let _reset = self.db.hold_reset().await;
        self.materializations.clear();
        let db_connection = self.db.get_connection().await;
        SendWrapper::new(async move {
            // One transaction across all stores: a reset must not be
            // observable half-done. Wiping every materialization must wipe the
            // engine-owned durable id-to-field map (property_columns) with it,
            // or an interruption between per-store transactions would leave a
            // re-created materialization finding stale rows; a single transaction
            // commits the clears together or not at all.
            // The maps' stores join the reset once a map call has made them.
            // Every request is made before any is awaited, and the
            // transaction is aborted if the reset fails, or is dropped while
            // it still can be: so a reset lands whole or not at all, never
            // the records' clears without the maps'.
            let empties_maps = maps::has_object_stores(&db_connection);
            let store_names = js_sys::Array::new();
            for name in ["entities", "materializations", "events", "entity_models", "property_columns", MODEL_REGISTRATIONS_STORE] {
                store_names.push(&name.into());
            }
            if empties_maps {
                for name in maps::STORES {
                    store_names.push(&name.into());
                }
            }
            let transaction = db_connection
                .transaction_with_str_sequence_and_mode(store_names.as_ref(), web_sys::IdbTransactionMode::Readwrite)
                .require("create reset transaction")?;
            let _abort = AbortUnfinishedTransaction(transaction.clone());
            for name in ["entities", "materializations", "events", "entity_models", "property_columns", MODEL_REGISTRATIONS_STORE] {
                transaction.object_store(name).require("get store for reset")?.clear().require("clear store")?;
            }
            if empties_maps {
                maps::reset(&transaction)?;
            }
            completed(&transaction).await?;

            // Return true since we cleared everything
            Ok(true)
        })
        .await
    }

    async fn list_materializations(&self) -> Result<Vec<ComponentId>, RetrievalError> {
        let db_connection = self.db.get_connection().await;
        SendWrapper::new(async move {
            let transaction =
                db_connection.transaction_with_str(MODEL_REGISTRATIONS_STORE).require("create model registration transaction")?;
            let store = transaction.object_store(MODEL_REGISTRATIONS_STORE).require("get model registration store")?;
            let prefix = "model\0";
            let upper = format!("{prefix}{}", '\u{ffff}');
            let range = web_sys::IdbKeyRange::bound(&JsValue::from_str(prefix), &JsValue::from_str(&upper))
                .require("create model registration range")?;
            let request = store.open_key_cursor_with_range(&range).require("scan model registrations")?;
            let mut stream = crate::util::cb_stream::cb_stream(&request, "success", "error");
            let mut models = Vec::new();
            while let Some(result) = stream.next().await {
                let cursor_result = result.require("model registration cursor error")?;
                if cursor_result.is_null() || cursor_result.is_undefined() {
                    break;
                }
                let cursor = cursor_result.dyn_into::<web_sys::IdbCursor>().require("cast model registration cursor")?;
                let key = cursor.key().require("get model registration key")?.as_string().require("model registration key is a string")?;
                let encoded = key.strip_prefix(prefix).require("model registration key prefix")?;
                models.push(serde_json::from_str(encoded).map_err(RetrievalError::storage)?);
                cursor.continue_().require("advance model registration cursor")?;
            }
            Ok(models)
        })
        .await
    }
}

fn entity_state_from_object(id: EntityId, entity: &Object) -> Result<Attested<EntityState>, RetrievalError> {
    let memberships = serde_json::from_str(&entity.get::<String>(&MEMBERSHIPS_KEY)?).map_err(RetrievalError::storage)?;
    Ok(Attested {
        payload: EntityState {
            entity_id: id,
            state: State { state_buffers: entity.get(&STATE_BUFFER_KEY)?, memberships, head: entity.get(&HEAD_KEY)? },
        },
        attestations: entity.get(&ATTESTATIONS_KEY)?,
    })
}

/// Load one canonical entity state from the IndexedDB entity store.
pub(crate) async fn load_state(db: &Database, id: EntityId) -> Result<Attested<EntityState>, RetrievalError> {
    let db_connection = db.get_connection().await;
    SendWrapper::new(async move {
        let transaction = db_connection.transaction_with_str("entities").require("create canonical entity read transaction")?;
        let store = transaction.object_store("entities").require("get canonical entities store")?;
        load_state_in_store(&store, id).await
    })
    .await
}

/// Read an entity without leaving the caller's IndexedDB transaction.
pub(crate) async fn load_state_in_store(store: &web_sys::IdbObjectStore, id: EntityId) -> Result<Attested<EntityState>, RetrievalError> {
    let request = store.get(&JsValue::from_str(&id.to_base64())).require("get canonical entity")?;
    cb_future(&request, "success", "error").await.require("await canonical entity")?;
    let value = request.result().require("get canonical entity result")?;
    if value.is_null() || value.is_undefined() {
        return Err(RetrievalError::EntityNotFound(id));
    }
    entity_state_from_object(id, &Object::new(value))
}

fn event_from_object(object: &Object) -> Result<Attested<Event>, RetrievalError> {
    Ok(Attested {
        payload: Event { entity_id: object.get(&ENTITY_ID_KEY)?, body: object.get(&BODY_KEY)?, parent: object.get(&PARENT_KEY)? },
        attestations: object.get(&ATTESTATIONS_KEY)?,
    })
}
