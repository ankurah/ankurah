//! Reads a set of files into the creation events they state, with every name resolved to
//! the id in the header of the block it stands for.

use std::{
    collections::{BTreeMap, HashMap},
    path::{Component, Path, PathBuf},
};

use ankurah_core_types::{ComponentId, EntityId, PropertyId, Value};

use self::{
    parsing::{Name, Parsed, Reference, StatedOperations},
    read_error::At,
};
use super::{
    genesis::{BackendOperations, Genesis, Operations, LWW},
    naming::{label_and_name, Names, Unanswered},
};

mod lexing;
mod parsing;
mod read_error;
#[cfg(test)]
mod tests;

pub use read_error::{Problem, ReadError};

/// One block of a file read: the line its header stands on, counted from one, and the
/// creation event it states.
#[derive(Debug, Clone, PartialEq)]
pub struct Block {
    pub line: usize,
    pub genesis: Genesis,
}

/// The blocks of `files`, each given by its path and its text, in the order of the files
/// and of the blocks in each. A name `name@file` refers to one of these files, by its path
/// relative to the directory of the file that refers, so each file is given once. Each entity
/// has one genesis in a read.
///
/// No event is built here, so a block whose event is not the entity its header names reads
/// all the same: whoever builds the event checks that.
pub fn read(files: &[(&Path, &str)]) -> Result<Vec<Vec<Block>>, ReadError> {
    let mut places = HashMap::with_capacity(files.len());
    for (file, (path, _)) in files.iter().enumerate() {
        if let Some(first) = places.insert(normal(path), file) {
            let problem = Problem::SecondFile { first: files[first].0.to_owned() };
            return Err(ReadError { path: path.to_path_buf(), line: 1, problem });
        }
    }
    let mut parsed = Vec::with_capacity(files.len());
    for &(path, text) in files {
        let located = |At { line, problem }| ReadError { path: path.to_owned(), line, problem };
        parsed.push(parsing::blocks(&lexing::tokens(text).map_err(located)?).map_err(located)?);
    }
    let names: Vec<Names> = parsed.iter().map(|blocks| names(blocks)).collect();
    let read = Read { paths: files.iter().map(|(path, _)| *path).collect(), files: places, blocks: &parsed, names: &names };
    read.one_genesis_each()?;
    read.blocks()
}

/// The names each entity of a file answers to, from its `lww` values.
fn names<'t>(blocks: &'t [Parsed<'_>]) -> Names<'t> {
    let mut names = Names::default();
    for (place, block) in blocks.iter().enumerate() {
        let Some(StatedOperations::Values(entries)) =
            block.backends.iter().find(|field| field.backend == LWW).map(|field| &field.operations)
        else {
            continue;
        };
        let given = entries.iter().filter_map(|entry| match (&entry.property, &entry.value) {
            (Reference::Given(property), Reference::Given(value)) => Some((property, value)),
            _ => None,
        });
        let (label, name) = label_and_name(given);
        names.add(place, label, name);
    }
    names
}

/// A block by its file's place in the read and its own in the file.
type Place = (usize, usize);

struct Read<'r, 't> {
    paths: Vec<&'r Path>,
    /// Each file's place, by its path made normal.
    files: HashMap<PathBuf, usize>,
    blocks: &'r [Vec<Parsed<'t>>],
    names: &'r [Names<'r>],
}

impl Read<'_, '_> {
    fn one_genesis_each(&self) -> Result<(), ReadError> {
        let mut first: HashMap<EntityId, (usize, usize)> = HashMap::new();
        for (file, blocks) in self.blocks.iter().enumerate() {
            for block in blocks {
                if let Some(&(first_file, first_line)) = first.get(&block.header) {
                    let first = self.paths[first_file].to_path_buf();
                    return Err(self.error(file, block.line, Problem::SecondGenesis { entity: block.header, first, first_line }));
                }
                first.insert(block.header, (file, block.line));
            }
        }
        Ok(())
    }

    /// Every block as it reads, in the order of the files and of the blocks in each.
    fn blocks(&self) -> Result<Vec<Vec<Block>>, ReadError> {
        let mut read = Vec::with_capacity(self.blocks.len());
        for (file, blocks) in self.blocks.iter().enumerate() {
            read.push(blocks.iter().map(|block| self.block(file, block)).collect::<Result<_, _>>()?);
        }
        Ok(read)
    }

    /// `block`, of the file at `file`, with every name it writes resolved.
    fn block(&self, file: usize, block: &Parsed) -> Result<Block, ReadError> {
        let id = |name: &Name, line| -> Result<EntityId, ReadError> {
            let (file, place) = self.resolve(file, name, line)?;
            Ok(self.blocks[file][place].header)
        };
        let mut backends = BTreeMap::new();
        for field in &block.backends {
            let operations = match &field.operations {
                StatedOperations::Bytes(bytes) => BackendOperations::Bytes(bytes.clone()),
                StatedOperations::Values(entries) => {
                    let mut values = Vec::with_capacity(entries.len());
                    for entry in entries {
                        let property = match &entry.property {
                            Reference::Given(property) => *property,
                            Reference::Named(name) => PropertyId::EntityId(id(name, entry.line)?),
                        };
                        let value = match &entry.value {
                            Reference::Given(value) => value.clone(),
                            Reference::Named(name) => Some(Value::Ref(id(name, entry.line)?)),
                        };
                        values.push((property, value));
                    }
                    BackendOperations::Values(values)
                }
            };
            backends.insert(field.backend.to_owned(), operations);
        }
        let mut memberships = Vec::with_capacity(block.memberships.len());
        for membership in &block.memberships {
            memberships.push(match &membership.value {
                Reference::Given(model) => *model,
                Reference::Named(name) => ComponentId::EntityId(id(name, membership.line)?),
            });
        }
        if let Some(stated) = block.id.as_ref().filter(|stated| stated.value != block.header) {
            return Err(self.error(file, stated.line, Problem::IdNotTheHeader { header: block.header, stated: stated.value }));
        }
        let operations = Operations { backends, memberships };
        Ok(Block {
            line: block.line,
            genesis: Genesis { entity: block.header, nonce: block.nonce, timestamp: block.timestamp, operations },
        })
    }

    /// The block that `name`, in the file at `file`, refers to.
    fn resolve(&self, file: usize, name: &Name, line: usize) -> Result<Place, ReadError> {
        let named = match name.file {
            None => file,
            Some(path) => {
                let path = normal(&self.paths[file].parent().unwrap_or(Path::new("")).join(path));
                *self.files.get(&path).ok_or_else(|| self.error(file, line, Problem::UnknownFile(path)))?
            }
        };
        let written = || match name.file {
            None => format!("${}", name.name),
            Some(path) => format!("{}@{path}", name.name),
        };
        match self.names[named].resolve(name.name) {
            Ok(place) => Ok((named, place)),
            Err(Unanswered::Unknown) => Err(self.error(file, line, Problem::UnknownName(written()))),
            Err(Unanswered::Ambiguous(entities)) => Err(self.error(file, line, Problem::AmbiguousName { name: written(), entities })),
        }
    }

    fn error(&self, file: usize, line: usize, problem: Problem) -> ReadError {
        ReadError { path: self.paths[file].to_owned(), line, problem }
    }
}

/// `path` with its `.` components dropped and each `..` taking off the component before it.
fn normal(path: &Path) -> PathBuf {
    let mut normal = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir if matches!(normal.components().next_back(), Some(Component::Normal(_))) => {
                normal.pop();
            }
            other => normal.push(other),
        }
    }
    normal
}
