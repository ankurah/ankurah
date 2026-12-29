//! Experimental signed release profile. Verify the final boundary before exposing any code.
use crate::{guest::ABI, wire::ready, Document, Error, Result as ExtensionResult};
use ankurah_derive::Component;
use ankurah_stream::{BaseComponent, ComponentData, Event, Limits, Reader, SigningKey, VerifyingKey, Writer};
use sha2::{Digest, Sha256};
use std::collections::HashSet;

pub const CHUNK: usize = 256 * 1024;
pub const MAX_MODULE: usize = 32 * 1024 * 1024;
const PARTS: usize = MAX_MODULE / CHUNK;
fn limits() -> Limits {
    Limits {
        frame_bytes: CHUNK + 1024,
        total_bytes: (MAX_MODULE + CHUNK) as u64,
        entities: PARTS + 1,
        components: PARTS + 1,
        properties: 5 + 2 * PARTS,
        definitions: 9,
        signatures: 16,
    }
}

#[derive(Debug, Component)]
#[component(stream_path = "::ankurah_stream", no_ffi, must_understand, mint = "../mints/release.evpack")]
struct ReleaseManifest {
    description: Vec<u8>,
    digest: Vec<u8>,
    abi: String,
    length: i64,
    chunks: i64,
}

#[derive(Debug, Component)]
#[component(stream_path = "::ankurah_stream", no_ffi, must_understand, mint = "../mints/chunk.evpack")]
struct ModuleChunk {
    ordinal: i64,
    bytes: Vec<u8>,
}

/// Digest of the exact code plus the separately pinned, publisher-signed transcript.
/// Repackaging the same bytes with different metadata changes the release.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct Release {
    pub publisher: [u8; 32],
    pub transcript: [u8; 32],
    pub module: [u8; 32],
}

#[derive(Debug)]
pub struct Verified {
    document: Document,
    release: Release,
    code: Vec<u8>,
}
impl Verified {
    pub fn document(&self) -> &Document { &self.document }
    pub fn release(&self) -> Release { self.release }
    pub fn code(&self) -> &[u8] { &self.code }
}

pub fn pack(document: &Document, wasm: &[u8], signer: &SigningKey) -> ExtensionResult<Vec<u8>> {
    if wasm.is_empty() || wasm.len() > MAX_MODULE {
        return Err(Error::Package("module size"));
    }
    ready(async {
        let manifest = ReleaseManifest {
            description: document.bytes().to_vec(),
            digest: Sha256::digest(wasm).to_vec(),
            abi: ABI.into(),
            length: wasm.len() as i64,
            chunks: wasm.len().div_ceil(CHUNK) as i64,
        };
        let writer = Writer::in_memory(signer).with_limits(limits())?;
        writer.insert_entry_point(manifest).await?;
        for (ordinal, bytes) in wasm.chunks(CHUNK).enumerate() {
            writer.insert(ModuleChunk { ordinal: ordinal as i64, bytes: bytes.to_vec() }).await?;
        }
        writer.finish().await.map_err(|e| e.error.into())
    })
}

fn exact<C: BaseComponent>(component: &ComponentData) -> bool {
    let d = C::descriptor();
    Some(component.id) == d.explicit_id
        && component.must_understand
        && d.properties.len() == component.properties.len()
        && d.properties.iter().all(|f| f.explicit_id.is_some_and(|id| component.properties.contains_key(&id)))
}

/// The expected key comes from the host's trust decision. The caller must still
/// match the description and authorize activation. Engine validation happens later.
pub fn verify(input: &[u8], expected: &VerifyingKey) -> ExtensionResult<Verified> {
    ready(async {
        let reader = Reader::new(input).with_limits(limits())?.with_required_signer(expected)?;
        let mut targets = HashSet::new();
        let mut parts = Vec::new();
        while let Some(event) = reader.events().next().await? {
            match event {
                Event::Write { entry_point, entity, components } => {
                    if entity.entity_id().is_some() || entry_point != targets.is_empty() || !targets.insert(entity) || components.len() != 1
                    {
                        return Err(Error::Package("expected a manifest followed by unique anonymous chunks"));
                    }
                    if entry_point && exact::<ReleaseManifest>(&components[0]) {
                        continue;
                    }
                    if entry_point || !exact::<ModuleChunk>(&components[0]) {
                        return Err(Error::Package("unexpected component"));
                    }
                    parts.push(entity.reference::<ModuleChunk>());
                }
                Event::Signature(_) | Event::Complete(_) => (),
                _ => return Err(Error::Package("unexpected event")),
            }
        }
        let (graph, rest) = reader.read_all().await?;
        if !rest.is_empty() {
            return Err(Error::Package("trailing bytes"));
        }
        let transcript = graph.require_final_signature(expected)?.boundary().digest;
        let m = graph.entry_point()?.get::<ReleaseManifest>()?;
        let length = usize::try_from(m.length).map_err(|_| Error::Package("invalid length"))?;
        if m.abi != ABI || !(1..=MAX_MODULE).contains(&length) || m.chunks != parts.len() as i64 || length.div_ceil(CHUNK) != parts.len() {
            return Err(Error::Package("ABI or geometry"));
        }
        let mut code = Vec::with_capacity(length);
        for (ordinal, part) in parts.iter().enumerate() {
            let chunk = graph.resolve(part)?.get::<ModuleChunk>()?;
            if chunk.ordinal != ordinal as i64 || chunk.bytes.len() != CHUNK.min(length - code.len()) {
                return Err(Error::Package("chunk order or size"));
            }
            code.extend_from_slice(&chunk.bytes);
        }
        let module: [u8; 32] = Sha256::digest(&code).into();
        if module.as_slice() != m.digest {
            return Err(Error::Package("module digest"));
        }
        Ok(Verified {
            document: Document::read(&m.description)?,
            release: Release { publisher: expected.to_bytes(), transcript, module },
            code,
        })
    })
}
