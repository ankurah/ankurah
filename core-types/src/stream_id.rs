/// Identifies a stream across reads. Use a fresh ID for each distinct stream.
// 28 bytes plus the 4-byte slot fit in the space RefTarget already needs for an EntityId.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
pub struct StreamId([u8; 28]);

impl StreamId {
    /// Number of bytes in a stream ID.
    pub const BYTE_LEN: usize = 28;
    /// Generate a random stream ID.
    pub fn random() -> Self { Self(rand::random()) }
    /// Recover an ID from its wire representation.
    pub const fn from_bytes(bytes: [u8; Self::BYTE_LEN]) -> Self { Self(bytes) }
    /// Return the bytes carried by the stream's first record.
    pub const fn to_bytes(self) -> [u8; Self::BYTE_LEN] { self.0 }
}
