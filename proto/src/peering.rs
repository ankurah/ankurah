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
/// - 2: 0.11 removes schema registration requests and uses peer streams with optional signatures.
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
    /// Keep this prefix stable across releases. See [`PresenceRejection::for_frame`].
    pub protocol_version: u32,
    /// Public key for signed exchanges in this registration.
    /// It confers no authority beyond the underlying connection.
    pub stream_key: [u8; 32],
    /// This peer can authorize a Fetch selection before its members arrive.
    pub streaming_fetch: bool,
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

impl PresenceRejection {
    /// Inspect the stable Bincode prefix of a Presence before decoding any
    /// version-specific fields. A missing or malformed prefix still goes
    /// through the connector's ordinary malformed-message handling.
    pub fn for_frame(bytes: &[u8]) -> Option<Self> {
        let [0, 0, 0, 0, presence @ ..] = bytes else { return None }; // Message::Presence
        use bincode::Options;
        let (_, _, received) = bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .allow_trailing_bytes()
            .deserialize::<(EntityId, bool, u32)>(presence)
            .ok()?;
        (!protocol_compatible(received)).then_some(Self { expected: PROTOCOL_VERSION, received })
    }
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

    fn presence() -> Presence {
        Presence {
            stream_key: [0; 32],
            streaming_fetch: false,
            node_id: EntityId::random(),
            durable: true,
            protocol_version: PROTOCOL_VERSION,
        }
    }

    #[test]
    fn presence_round_trip() {
        let p = presence();
        let bytes = bincode::serialize(&crate::Message::Presence(p.clone())).unwrap();
        match bincode::deserialize::<crate::Message>(&bytes).unwrap() {
            crate::Message::Presence(q) => assert_eq!(p, q),
            other => panic!("expected Presence, got {other}"),
        }
    }

    #[test]
    fn presence_version_precedes_version_specific_fields() {
        let mut p = presence();
        p.protocol_version = PROTOCOL_VERSION + 1;
        let prefix = bincode::serialize(&(0u32, p.node_id, p.durable, p.protocol_version)).unwrap();
        let full = bincode::serialize(&crate::Message::Presence(p.clone())).unwrap();
        assert!(full.starts_with(&prefix));
        assert!(bincode::deserialize::<crate::Message>(&prefix).is_err());
        let mismatch = PresenceRejection { expected: PROTOCOL_VERSION, received: p.protocol_version };
        assert_eq!(PresenceRejection::for_frame(&prefix), Some(mismatch.clone()));
        assert_eq!(PresenceRejection::for_frame(&full), Some(mismatch.clone()));
        assert_eq!(PresenceRejection::for_frame(&prefix[..prefix.len() - 1]), None);
        assert_eq!(PresenceRejection::for_frame(&bincode::serialize(&crate::Message::PresenceRejected(mismatch)).unwrap()), None);
        assert_eq!(PresenceRejection::for_frame(&bincode::serialize(&crate::Message::Presence(presence())).unwrap()), None);
    }

    #[test]
    fn compatibility_is_exact_match() {
        assert!(protocol_compatible(PROTOCOL_VERSION));
        assert!(!protocol_compatible(0));
        assert!(!protocol_compatible(PROTOCOL_VERSION + 1));
    }
}
