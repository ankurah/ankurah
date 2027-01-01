use super::{Node, NodeExtension};
use crate::{policy::PolicyAgent, storage::StorageEngine, EntityId};
use std::sync::Arc;

/// Configure a node and its extensions before startup.
pub struct NodeBuilder<SE, PA: PolicyAgent> {
    pub(super) storage_engine: Arc<SE>,
    pub(super) policy_agent: PA,
    pub(super) durable: bool,
    pub(super) extensions: Vec<Box<dyn NodeExtension<SE, PA>>>,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("extension id {extension_id} is already configured (adding {extension_name})")]
pub struct ExtensionAlreadyConfigured {
    pub extension_id: EntityId,
    pub extension_name: &'static str,
}

impl<SE: StorageEngine + 'static, PA: PolicyAgent + 'static> NodeBuilder<SE, PA> {
    pub fn durable(mut self) -> Self {
        self.durable = true;
        self
    }

    pub fn extension(mut self, extension: impl NodeExtension<SE, PA>) -> Result<Self, ExtensionAlreadyConfigured> {
        let id = extension.id();
        if self.extensions.iter().any(|existing| existing.id() == id) {
            return Err(ExtensionAlreadyConfigured { extension_id: id, extension_name: extension.name() });
        }
        self.extensions.push(Box::new(extension));
        Ok(self)
    }

    pub fn build(self) -> Node<SE, PA> {
        Node::build(self.storage_engine, self.policy_agent, self.durable, rand::SeedableRng::from_entropy(), self.extensions)
    }
}
