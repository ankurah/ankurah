//! Local installation of build-supplied creation events and their policy bindings.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;

use ankurah_proto::{Attested, ComponentId, Event, SystemComponent};
use ankurah_signals::{Mut, Wait};

use super::{CatalogManager, SysModelPropertyRow, SysModelRow, SysPropertyRow};
use crate::component::Component;
use crate::context::ContextAuth;
use crate::entity::Entity;
use crate::error::MutationError;
use crate::node::Node;
use crate::policy::{ContextPolicy, PolicyAgent};
use crate::schema::registration::{PlannedModelPropertyMembership, RegistrationError, RegistrationPlan};
use crate::schema::ComponentStructDescriptor;
use crate::schema::SystemEpoch;
use crate::storage::StorageEngine;
use crate::transaction::remote::RemoteTransaction;

impl CatalogManager {
    pub(crate) fn mint_installed(&self, schema: &ComponentStructDescriptor) -> bool {
        self.installed_mints.read().unwrap().contains(&schema.build_id)
    }

    /// Install a mint locally. The hook's writes share the import's storage transaction.
    pub(crate) async fn install<SE, PA>(
        &self,
        node: &Node<SE, PA>,
        schema: &'static ComponentStructDescriptor,
        epoch: SystemEpoch,
        minted: &[u8],
    ) -> Result<(), RegistrationError>
    where
        SE: StorageEngine + Send + Sync + 'static,
        PA: PolicyAgent + Send + Sync + 'static,
    {
        if self.mint_installed(schema) {
            return Ok(());
        }
        tokio::select! {
            () = self.local_ready.wait_value(true) => {}
            reason = node.system.wait_halted() => return Err(reason.into()),
        }
        let _allocator = self.allocator.lock().await;
        node.system.check_not_halted()?;
        if self.mint_installed(schema) {
            return Ok(());
        }

        let events: Vec<Event> =
            bincode::deserialize(minted).map_err(|source| RegistrationError::Mint { collection: schema.label.to_string(), source })?;
        let policy = ContextPolicy::new(&node.policy_agent, ContextAuth::<Mut<Vec<PA::ContextData>>>::Privileged);
        let mut import = RemoteTransaction::new(node, &policy);
        let mut ids = BTreeSet::new();
        for event in events {
            if !event.is_entity_create() || !ids.insert(event.entity_id) {
                return Err(invalid(schema, "expected one creation per entity"));
            }
            import.add_event(&Attested::from(event)).await?;
        }
        let all = definitions(ids.iter().map(|id| import.entity(id).expect("event was applied")))?;
        let plan = definitions(import.created_entities())?;
        self.validate_mint(schema, &all)?;

        let transaction = node.privileged_context().begin();
        let _authoring = if plan.is_noop() {
            None
        } else {
            node.policy_agent.schema_registered(node, &transaction, &plan).await.map_err(MutationError::from)?
        };
        // The hook authors local changes; only the remote transaction commits them.
        transaction.alive.store(false, Ordering::Release);
        let mut authored = Vec::new();
        for entity in transaction.entities.iter() {
            if entity.system_epoch() != epoch {
                return Err(MutationError::ForeignEntity.into());
            }
            let events = entity.prepare_events()?;
            if events.is_empty() {
                entity.rollback();
                continue;
            }
            if ids.contains(&entity.id()) {
                return Err(invalid(schema, "the policy hook edited an entity in the mint"));
            }
            for event in events {
                import.add_event(&event).await?;
            }
            authored.push((entity, import.entity(&entity.id()).expect("event was applied")));
        }
        import.commit_local().await?;
        for (local, committed) in authored {
            local.committed(&committed)?;
        }
        self.installed_mints.write().unwrap().insert(schema.build_id);
        Ok(())
    }

    fn validate_mint(&self, schema: &ComponentStructDescriptor, definitions: &RegistrationPlan) -> Result<(), RegistrationError> {
        let model = schema.explicit_id.ok_or_else(|| invalid(schema, "missing model identity"))?;
        let (_, row) =
            definitions.creates_models.iter().find(|(id, _)| *id == model).ok_or_else(|| invalid(schema, "missing model definition"))?;
        if row.label.starts_with(crate::schema::RESERVED_COLLECTION_PREFIX) {
            return Err(RegistrationError::ReservedCollection(row.label.clone()));
        }
        let mut names = BTreeMap::new();
        let mut memberships = BTreeSet::new();
        for link in &definitions.creates_memberships {
            if !memberships.insert((link.model, link.property)) {
                return Err(invalid(schema, "duplicate model-property membership"));
            }
            if self.membership(&link.model, &link.property)?.is_some_and(|(id, _)| id != link.id) {
                return Err(invalid(schema, "the catalog already holds another membership for the property"));
            }
            let property = definitions
                .creates_properties
                .iter()
                .find(|(id, _)| *id == link.property)
                .map(|(_, row)| row.clone())
                .or(self.property_by_id(&link.property)?);
            let Some(property) = property else { return Err(RegistrationError::ExplicitIdNotFound { property: link.property }) };
            let existing = self.property_by_name(&link.model, &property.name)?;
            if existing.is_some_and(|(id, _)| id != link.property)
                || names.insert((link.model, property.name.clone()), link.property).is_some_and(|id| id != link.property)
            {
                return Err(RegistrationError::PropertyNameTaken { collection: schema.label.into(), name: property.name });
            }
        }
        for field in schema.properties {
            let id = field.explicit_id.ok_or_else(|| invalid(schema, "missing property identity"))?;
            let (_, property) = definitions
                .creates_properties
                .iter()
                .find(|(found, _)| *found == id)
                .ok_or(RegistrationError::ExplicitIdNotFound { property: id })?;
            if property.backend != field.backend || property.value_type != field.value_type {
                return Err(RegistrationError::IncompatibleProperty {
                    collection: schema.label.into(),
                    name: field.name.into(),
                    found_backend: property.backend.clone(),
                    found_value_type: property.value_type.clone(),
                    backend: field.backend.into(),
                    value_type: field.value_type.into(),
                });
            }
            let link = definitions
                .creates_memberships
                .iter()
                .find(|link| link.model == model && link.property == id)
                .ok_or_else(|| invalid(schema, "missing model-property membership"))?;
            if link.optional != field.optional {
                return Err(invalid(schema, "property optionality disagrees with the mint"));
            }
        }
        Ok(())
    }
}

/// Read definitions from the actual pending forks, including entities already installed.
fn definitions(entities: impl Iterator<Item = Entity>) -> Result<RegistrationPlan, RegistrationError> {
    let mut plan = RegistrationPlan::default();
    for entity in entities {
        let id = entity.id();
        for membership in entity.memberships() {
            match membership {
                ComponentId::System(SystemComponent::Model) => plan.creates_models.push((id, SysModelRow::from_entity(&entity)?)),
                ComponentId::System(SystemComponent::Property) => plan.creates_properties.push((id, SysPropertyRow::from_entity(&entity)?)),
                ComponentId::System(SystemComponent::ModelProperty) => {
                    let link = SysModelPropertyRow::from_entity(&entity)?;
                    plan.creates_memberships.push(PlannedModelPropertyMembership {
                        id,
                        model: link.model,
                        property: link.property,
                        optional: link.optional,
                    });
                }
                _ => {}
            }
        }
    }
    Ok(plan)
}

fn invalid(schema: &ComponentStructDescriptor, reason: &str) -> RegistrationError {
    RegistrationError::InvalidMint { collection: schema.label.into(), reason: reason.into() }
}
