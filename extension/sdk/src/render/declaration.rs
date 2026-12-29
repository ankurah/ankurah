//! Discovery runs without instantiating a guest.
use super::{EntityRenderer, Interest, Variant};
use crate::{
    id, records,
    runtime::{wire::ready, Description},
    Error, ExtensionResult,
};
use ankurah::stream::SigningKey;
use std::collections::HashSet;

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Declaration {
    pub interests: Vec<Interest>,
    pub variants: Vec<Variant>,
}

impl Declaration {
    fn validate(&self) -> ExtensionResult<()> {
        let mut keys = HashSet::new();
        let mut properties = HashSet::new();
        if self.variants.is_empty()
            || self.variants.len() > 64
            || self.interests.len() > 256
            || self.variants.iter().any(|v| v.key.is_empty() || v.key.len() > 128 || v.title.chars().count() > 400 || !keys.insert(&v.key))
            || self.interests.iter().any(|i| !properties.insert((i.component, i.property)))
        {
            return Err(Error::Description("invalid presenter declaration"));
        }
        Ok(())
    }

    pub fn attach(&self, mut description: Description, key: &SigningKey) -> ExtensionResult<Description> {
        self.validate()?;
        let bytes = ready(async {
            let writer = records::writer(key)?;
            for i in &self.interests {
                writer.insert(i.clone()).await?;
            }
            for v in &self.variants {
                writer.insert(v.clone()).await?;
            }
            Ok(writer.finish().await.map_err(|e| e.error)?)
        })?;
        description.metadata.insert(id::<EntityRenderer>(), bytes);
        Ok(description)
    }

    pub fn inspect(description: &Description) -> ExtensionResult<Self> {
        let data = description.metadata.get(&id::<EntityRenderer>()).ok_or(Error::Missing)?;
        let mut result = Self::default();
        for record in records::read(data)? {
            if record.parts.len() != 1 {
                return Err(Error::Incompatible);
            }
            if record.is::<Variant>() {
                result.variants.push(record.get()?);
            } else if record.is::<Interest>() {
                result.interests.push(record.get()?);
            } else {
                return Err(Error::Unsupported);
            }
        }
        result.validate()?;
        Ok(result)
    }
}
