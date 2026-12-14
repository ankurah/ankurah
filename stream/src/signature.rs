use crate::{wire, Error};
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use sha2::{Digest, Sha256};

const DOMAIN: &[u8] = b"ankurah-envelope/signature/v1\0";

/// The exact cumulative content boundary endorsed by a signer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Boundary {
    pub records: u64,
    pub bytes: u64,
    pub digest: [u8; 32],
    pub finality: bool,
}

/// A verified endorsement; authentication does not imply authorization.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedSignature {
    pub(crate) signer: [u8; 32],
    pub(crate) boundary: Boundary,
}

impl VerifiedSignature {
    pub fn signer(&self) -> &[u8; 32] { &self.signer }
    pub fn boundary(&self) -> &Boundary { &self.boundary }
}

#[derive(Clone)]
pub(crate) struct Transcript {
    hash: Sha256,
    records: u64,
    bytes: u64,
}
impl Transcript {
    pub(crate) fn new() -> Self {
        let mut hash = Sha256::new();
        hash.update(wire::HEADER);
        Self { hash, records: 0, bytes: wire::HEADER.len() as u64 }
    }
    pub(crate) fn include(&mut self, frame: &[u8]) {
        self.hash.update(frame);
        self.records += 1;
        self.bytes += frame.len() as u64;
    }
    pub(crate) fn include_record(&mut self, header: &[u8], payload: &[u8]) {
        self.hash.update(header);
        self.hash.update(payload);
        self.records += 1;
        self.bytes += (header.len() + payload.len()) as u64;
    }
    pub(crate) fn boundary(&self, finality: bool) -> Boundary {
        Boundary { records: self.records, bytes: self.bytes, digest: self.hash.clone().finalize().into(), finality }
    }
}
fn statement(signer: &[u8; 32], boundary: &Boundary) -> Vec<u8> {
    let mut out = Vec::with_capacity(DOMAIN.len() + 82);
    out.extend_from_slice(DOMAIN);
    out.push(1); // Ed25519 over this statement; not Ed25519ph.
    out.extend_from_slice(signer);
    out.push(u8::from(boundary.finality));
    out.extend_from_slice(&boundary.records.to_be_bytes());
    out.extend_from_slice(&boundary.bytes.to_be_bytes());
    out.extend_from_slice(&boundary.digest);
    out
}
pub(crate) fn encode(key: &SigningKey, boundary: &Boundary) -> Vec<u8> {
    let signer = key.verifying_key().to_bytes();
    let statement = statement(&signer, boundary);
    let mut out = statement[DOMAIN.len()..].to_vec();
    out.extend_from_slice(&key.sign(&statement).to_bytes());
    out
}
pub(crate) fn verify(payload: &[u8], expected: &Boundary) -> Result<VerifiedSignature, Error> {
    let mut input = wire::Input::new(payload);
    if input.u8()? != 1 {
        return Err(Error::Invalid("signature scheme"));
    }
    let signer = input.array()?;
    let finality = input.flag()?;
    let records = input.u64()?;
    let bytes = input.u64()?;
    let digest = input.array()?;
    let signature = Signature::from_bytes(&input.array()?);
    input.end()?;
    let boundary = Boundary { records, bytes, digest, finality };
    if boundary != *expected {
        return Err(Error::InvalidSignature);
    }
    let key = VerifyingKey::from_bytes(&signer).map_err(|_| Error::InvalidSignature)?;
    key.verify_strict(&statement(&signer, &boundary), &signature).map_err(|_| Error::InvalidSignature)?;
    Ok(VerifiedSignature { signer, boundary })
}
