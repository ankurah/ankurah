use serde::{Deserialize, Serialize};

use crate::id::EntityId;

/// The wire protocol version this binary speaks.
///
/// Carried in the [`Presence`] handshake and compared with
/// [`protocol_compatible`]; nodes refuse peers whose version is not
/// compatible. Bump this whenever any wire or persisted format changes
/// incompatibly (event or state encodings, request shapes, message
/// framing).
///
/// Versions number RELEASES, not development steps: one bump per published
/// release whose wire or persisted formats changed incompatibly, regardless
/// of how many changes that release accumulated.
///
/// History:
/// - absent: 0.9.x and earlier carried no version in Presence and are unsupported.
/// - 1: 0.10.
/// - 2: 0.11 removes schema registration requests and responses and adds extension data to Presence.
pub const PROTOCOL_VERSION: u32 = 2;

/// Whether a peer advertising `remote` can interoperate with this binary.
///
/// Exact match for now: refuse on mismatch was the #294 decision, because
/// serving an older version would require maintaining dual codecs for every
/// changed message. Isolated here so a future version can widen acceptance
/// to a range without touching the handshake again.
pub fn protocol_compatible(remote: u32) -> bool { remote == PROTOCOL_VERSION }

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct Presence {
    pub node_id: EntityId,
    pub durable: bool,
    /// See [`PROTOCOL_VERSION`].
    pub protocol_version: u32,
    /// Optional application data keyed by the extension's minted ID.
    pub extensions: std::collections::BTreeMap<EntityId, Vec<u8>>,
}

impl Presence {
    /// Advertise a peer on the current protocol with no extensions.
    pub fn new(node_id: EntityId, durable: bool) -> Self {
        Self { node_id, durable, protocol_version: PROTOCOL_VERSION, extensions: Default::default() }
    }

    /// Read the common header even for an incompatible peer so the connector
    /// can send PresenceRejected. Protocol 1 ends immediately after the version.
    pub(crate) fn deserialize_handshake<'de, D: serde::Deserializer<'de>>(decoder: D) -> Result<Self, D::Error> {
        if decoder.is_human_readable() {
            return Self::deserialize(decoder);
        }

        struct Handshake;

        impl<'de> serde::de::Visitor<'de> for Handshake {
            type Value = Presence;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("a versioned Presence") }

            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut fields: A) -> Result<Presence, A::Error> {
                use serde::de::Error;
                let node_id = fields.next_element()?.ok_or_else(|| A::Error::invalid_length(0, &self))?;
                let durable = fields.next_element()?.ok_or_else(|| A::Error::invalid_length(1, &self))?;
                let protocol_version = fields.next_element()?.ok_or_else(|| A::Error::invalid_length(2, &self))?;
                let extensions = if protocol_compatible(protocol_version) {
                    fields.next_element()?.ok_or_else(|| A::Error::invalid_length(3, &self))?
                } else {
                    Default::default()
                };
                Ok(Presence { node_id, durable, protocol_version, extensions })
            }
        }
        decoder.deserialize_tuple(4, Handshake)
    }
}

impl std::fmt::Display for Presence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Presence[{}: durable {} proto v{}]", self.node_id.to_base64_short(), self.durable, self.protocol_version)
    }
}

/// Sent best-effort before closing when a peer's Presence advertises an
/// incompatible protocol version.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct PresenceRejection {
    /// The protocol version the refusing node requires.
    pub expected: u32,
    /// The version the refused peer offered.
    pub received: u32,
}

impl std::fmt::Display for PresenceRejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "incompatible protocol version (required {}, offered {})", self.expected, self.received)
    }
}

impl std::error::Error for PresenceRejection {}

#[cfg(test)]
mod tests {
    use super::*;

    fn presence() -> Presence { Presence::new(EntityId::random(), true) }

    #[test]
    fn presence_round_trip() {
        let mut p = presence();
        p.extensions.insert(EntityId::random(), vec![1, 2, 3]);
        let bytes = bincode::serialize(&crate::Message::Presence(p.clone())).unwrap();
        match bincode::deserialize::<crate::Message>(&bytes).unwrap() {
            crate::Message::Presence(q) => assert_eq!(p, q),
            other => panic!("expected Presence, got {other}"),
        }
    }

    #[test]
    fn compatibility_is_exact_match() {
        assert!(protocol_compatible(PROTOCOL_VERSION));
        assert!(!protocol_compatible(0));
        assert!(!protocol_compatible(PROTOCOL_VERSION + 1));
    }
}
