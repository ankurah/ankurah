//! Durable model and property identities.
//!
//! Catalog entities persist the schema; compiled descriptors cache its IDs
//! per node epoch so names are resolved before storage or evaluation.

pub mod catalog;
pub mod compiled;
pub mod registration;
pub use crate::storage::CatalogResolver;
pub use catalog::resolver;

pub use ankurah_core_types::{ComponentStructDescriptor, NodeEpoch, PerEpochOnceCell, StructProperty, UninitializedCell};
pub use compiled::{ComponentDescriptorExt, StructPropertyExt};

use ankurah_proto::{ComponentId, SystemComponent};

pub const MODEL_COLLECTION_ID: &str = "_ankurah_model";
pub const PROPERTY_COLLECTION_ID: &str = "_ankurah_property";
pub const MODEL_PROPERTY_COLLECTION_ID: &str = "_ankurah_model_property";

pub const RESERVED_COLLECTION_PREFIX: &str = "_ankurah_";

pub(crate) const CATALOG_MODELS: [ComponentId; 3] = [
    ComponentId::System(SystemComponent::Model),
    ComponentId::System(SystemComponent::Property),
    ComponentId::System(SystemComponent::ModelProperty),
];

pub fn is_catalog_model(id: &ComponentId) -> bool { CATALOG_MODELS.contains(id) }

/// Catalog reads bypass policy so nodes can resolve names before authorization.
pub fn reads_bypass_policy(model: &ComponentId) -> bool { is_catalog_model(model) }

/// Whether every matching entity must be a catalog row, so this read can bootstrap policy.
pub(crate) fn is_catalog_read<S: ankql::ast::Stage<ComponentId = ComponentId>>(predicate: &ankql::ast::Predicate<S>) -> bool {
    use ankql::ast::Predicate;
    match predicate {
        Predicate::MemberOf(model) => reads_bypass_policy(model),
        Predicate::And(left, right) => is_catalog_read(left) || is_catalog_read(right),
        Predicate::Or(left, right) => is_catalog_read(left) && is_catalog_read(right),
        _ => false,
    }
}

/// Whether this request is a policy-exempt catalog read.
pub(crate) fn request_bypasses_policy(request: &ankurah_proto::NodeRequestBody) -> bool {
    use ankurah_proto::NodeRequestBody;
    match request {
        NodeRequestBody::Fetch { selection, .. }
        | NodeRequestBody::SubscribeQuery { selection, .. }
        | NodeRequestBody::Compare { selection, .. } => is_catalog_read(&selection.predicate),
        NodeRequestBody::Get { .. }
        | NodeRequestBody::GetEvents { .. }
        | NodeRequestBody::CommitTransaction { .. }
        | NodeRequestBody::RegisterSchema { .. } => false,
    }
}

pub fn is_reserved_model(model: &ComponentId) -> bool { matches!(model, ComponentId::System(_)) }

pub fn system_model_id(label: &str) -> Option<ComponentId> {
    let model = match label {
        "_ankurah_system" => SystemComponent::System,
        MODEL_COLLECTION_ID => SystemComponent::Model,
        PROPERTY_COLLECTION_ID => SystemComponent::Property,
        MODEL_PROPERTY_COLLECTION_ID => SystemComponent::ModelProperty,
        _ => return None,
    };
    Some(ComponentId::System(model))
}

pub const fn system_model_label(model: SystemComponent) -> &'static str {
    match model {
        SystemComponent::System => "_ankurah_system",
        SystemComponent::Model => MODEL_COLLECTION_ID,
        SystemComponent::Property => PROPERTY_COLLECTION_ID,
        SystemComponent::ModelProperty => MODEL_PROPERTY_COLLECTION_ID,
    }
}

#[cfg(test)]
mod model_mapping_tests {
    use super::*;

    #[test]
    fn every_system_model_maps_to_the_current_storage_key_and_back() {
        let pairs = [
            (SystemComponent::System, "_ankurah_system"),
            (SystemComponent::Model, MODEL_COLLECTION_ID),
            (SystemComponent::Property, PROPERTY_COLLECTION_ID),
            (SystemComponent::ModelProperty, MODEL_PROPERTY_COLLECTION_ID),
        ];
        for (system_model, collection) in pairs {
            let model = ComponentId::System(system_model);
            assert_eq!(system_model_label(system_model), collection);
            assert_eq!(system_model_id(collection), Some(model));
        }
        assert_eq!(system_model_id("albums"), None);
    }
}

#[cfg(test)]
mod request_policy_tests {
    use super::*;
    use ankql::ast::Predicate;
    use ankurah_proto::{NodeRequestBody, QueryId, RegisterModel, TransactionId};

    #[test]
    fn only_catalog_reads_bypass_policy() {
        for (model, exempt) in [
            (ComponentId::System(SystemComponent::Model), true),
            (ComponentId::System(SystemComponent::Property), true),
            (ComponentId::System(SystemComponent::ModelProperty), true),
            (ComponentId::System(SystemComponent::System), false),
            (ComponentId::EntityId(ankurah_proto::EntityId::random()), false),
        ] {
            let requests = [
                NodeRequestBody::Fetch {
                    selection: Predicate::MemberOf(model).into(),
                    comparison: ankurah_proto::ComparisonId::new(),
                    key_spec: ankurah_core_types::key_spec::KeySpec::new(Vec::new()),
                    known_state: ankurah_proto::KnownState::empty(),
                },
                NodeRequestBody::SubscribeQuery {
                    query_id: QueryId::new(),
                    selection: Predicate::MemberOf(model).into(),
                    version: 1,
                    comparison: ankurah_proto::ComparisonId::new(),
                    key_spec: ankurah_core_types::key_spec::KeySpec::new(Vec::new()),
                    known_state: ankurah_proto::KnownState::empty(),
                },
                NodeRequestBody::Compare {
                    comparison: ankurah_proto::ComparisonId::new(),
                    selection: Predicate::MemberOf(model).into(),
                    request: ankurah_proto::ComparisonRequest::Pages { spans: vec![ankurah_digest_tree::Span::all()] },
                },
            ];
            for request in requests {
                assert_eq!(request_bypasses_policy(&request), exempt, "{request:?}");
            }
        }
        assert!(!request_bypasses_policy(&NodeRequestBody::Get { ids: Vec::new() }));
        assert!(!request_bypasses_policy(&NodeRequestBody::GetEvents { event_ids: Vec::new() }));
        assert!(!request_bypasses_policy(&NodeRequestBody::CommitTransaction { id: TransactionId::new(), events: Vec::new() }));
        assert!(!request_bypasses_policy(&NodeRequestBody::RegisterSchema {
            model: RegisterModel {
                label: MODEL_COLLECTION_ID.into(),
                name: "Model".into(),
                explicit_id: None,
                build_id: [0; 16],
                properties: Vec::new(),
            },
        }));
    }
}
