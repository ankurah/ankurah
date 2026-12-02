//! `evpack mint`: mints a model's definitions and gives them as the text of an `.evpack` file.

use std::{
    io::{self, Write},
    path::{Path, PathBuf},
    str::FromStr,
};

use ankurah_evpack::{ReadError, WriteError};
mod definitions;

use definitions::{definitions, MintError, ModelDeclaration, PropertyDeclaration};

#[derive(clap::Args)]
pub struct Mint {
    /// The model's label, which names it in every system, such as org.example.records.note
    #[arg(long)]
    label: String,
    /// The model's name, which is that of the struct that declares it
    #[arg(long)]
    name: String,
    /// A property of the model: its name, backend and value type, then `optional` when an
    /// entity may lack it. Given once for each field of the struct, in the fields' order
    #[arg(long = "property", value_name = "NAME:BACKEND:VALUE_TYPE[:optional]")]
    properties: Vec<Property>,
    /// A new file to write the blocks to, where they are otherwise printed. A file that
    /// exists is never replaced
    #[arg(long, value_name = "FILE")]
    out: Option<PathBuf>,
}

/// A property as `--property` states it.
#[derive(Clone)]
struct Property {
    name: String,
    backend: String,
    value_type: String,
    optional: bool,
}

impl FromStr for Property {
    type Err = String;

    fn from_str(stated: &str) -> Result<Self, Self::Err> {
        let parts: Vec<&str> = stated.split(':').collect();
        let (name, backend, value_type, optional) = match parts[..] {
            [name, backend, value_type] => (name, backend, value_type, false),
            [name, backend, value_type, "optional"] => (name, backend, value_type, true),
            _ => return Err("a property is NAME:BACKEND:VALUE_TYPE, or NAME:BACKEND:VALUE_TYPE:optional".to_owned()),
        };
        if [name, backend, value_type].contains(&"") {
            return Err("a property's name, backend and value type are each given".to_owned());
        }
        // The derive finds a field's property by the field's name in lower case.
        if name != name.to_lowercase() {
            return Err(format!("a struct's field finds its property by the field's name in lower case, `{}`", name.to_lowercase()));
        }
        Ok(Self { name: name.to_owned(), backend: backend.to_owned(), value_type: value_type.to_owned(), optional })
    }
}

impl Property {
    fn declaration(&self) -> PropertyDeclaration<'_> {
        PropertyDeclaration { name: &self.name, backend: &self.backend, value_type: &self.value_type, optional: self.optional }
    }
}

/// Why nothing was minted, or why what was minted was not given out.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Declaration(#[from] MintError),
    #[error(transparent)]
    Text(#[from] WriteError),
    #[error("the blocks minted do not read back: {0}")]
    ReadBack(#[from] ReadError),
    #[error("the blocks minted read back as other definitions than were minted")]
    NotReadBackAsMinted,
    #[error("{} exists, and a file is never replaced", .0.display())]
    Exists(PathBuf),
    #[error("{}: {source}", path.display())]
    File { path: PathBuf, source: io::Error },
    #[error("the blocks could not be printed: {0}")]
    Print(#[source] io::Error),
}

impl Mint {
    pub fn run(&self) -> Result<(), Error> {
        let properties: Vec<PropertyDeclaration> = self.properties.iter().map(Property::declaration).collect();
        let minted = definitions(&ModelDeclaration { label: &self.label, name: &self.name, properties: &properties })?;
        let text = ankurah_evpack::write(&minted)?;
        // Text that reads back as other values than were minted builds other events, so it is
        // not given out.
        let read = ankurah_evpack::read(&[(Path::new("minted"), &text)])?.remove(0);
        if !read.iter().map(|block| &block.genesis).eq(&minted) {
            return Err(Error::NotReadBackAsMinted);
        }
        match &self.out {
            None => io::stdout().write_all(text.as_bytes()).map_err(Error::Print),
            Some(path) => write_new(path, text.as_bytes()).map_err(|source| match source.kind() {
                io::ErrorKind::AlreadyExists => Error::Exists(path.clone()),
                _ => Error::File { path: path.clone(), source },
            }),
        }
    }
}

/// Publish a complete file without replacing an existing destination. A failed or interrupted
/// write can leave only the temporary file, never a prefix under the requested name.
fn write_new(path: &Path, contents: &[u8]) -> io::Result<()> {
    let parent = path.parent().filter(|parent| !parent.as_os_str().is_empty()).unwrap_or(Path::new("."));
    let mut file = tempfile::NamedTempFile::new_in(parent)?;
    file.write_all(contents)?;
    file.as_file().sync_all()?;
    file.persist_noclobber(path).map_err(|error| error.error)?;
    Ok(())
}
