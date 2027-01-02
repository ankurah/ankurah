use super::*;
use crate::connection::frames::codec;
use tokio_util::bytes::{BufMut, BytesMut};
use tokio_util::codec::Decoder;

#[test]
fn oversized_handshake_rejected_from_length_prefix() {
    let mut codec = codec(MAX_HANDSHAKE_FRAME_LENGTH);
    let mut header = BytesMut::new();
    header.put_u32((MAX_HANDSHAKE_FRAME_LENGTH + 1) as u32);

    assert!(codec.decode(&mut header).is_err());
}

#[tokio::test(start_paused = true)]
async fn stalled_handshake_times_out() {
    let started = tokio::time::Instant::now();
    // The paused clock advances automatically. Bound the test in case the handshake timeout stops working.
    let outcome = timeout(
        2 * HANDSHAKE_TIMEOUT,
        handshake_step(std::future::pending::<Result<(), ConnectionError>>()),
    )
    .await
    .expect("the handshake step must time out within twice its timeout");

    assert!(matches!(outcome, Err(ConnectionError::HandshakeTimeout)));
    assert_eq!(started.elapsed(), HANDSHAKE_TIMEOUT);
}
