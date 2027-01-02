use super::*;
use crate::fake_node::{large_ack, small_message};

/// Two of these messages exceed the queue budget.
fn over_half_the_byte_budget() -> proto::NodeMessage {
    large_ack(
        proto::EntityId::random(),
        proto::EntityId::random(),
        OUTGOING_BYTE_CAPACITY / 2 + 1,
    )
}

#[test]
fn queued_frame_matches_bincode_encoding() {
    let (sender, mut outgoing, _control) = IrohPeerSender::new(proto::EntityId::random());
    let message = proto::Message::PeerMessage(small_message());
    let expected = bincode::serialize(&message).unwrap();
    let proto::Message::PeerMessage(message) = message else {
        unreachable!("the message was built as a peer message")
    };

    sender.send_message(message).unwrap();
    assert_eq!(outgoing.try_recv().unwrap().data, expected);
}

#[test]
fn queue_accepts_a_thousand_small_messages() {
    let (sender, _outgoing, control) = IrohPeerSender::new(proto::EntityId::random());

    for _ in 0..1000 {
        sender
            .send_message(small_message())
            .expect("a small message must fit in the byte budget");
    }
    assert_eq!(control.stop_reason(), None);
}

#[test]
fn queue_overflow_stops_connection() {
    let (sender, _outgoing, control) = IrohPeerSender::new(proto::EntityId::random());
    sender.send_message(over_half_the_byte_budget()).unwrap();

    assert!(matches!(
        sender.send_message(over_half_the_byte_budget()),
        Err(SendError::ConnectionClosed)
    ));
    assert_eq!(control.stop_reason(), Some(StopReason::OutgoingQueueFull));
}

#[test]
fn cloned_senders_share_queue_budget() {
    let (sender, _outgoing, control) = IrohPeerSender::new(proto::EntityId::random());
    let cloned = sender.cloned();
    sender.send_message(over_half_the_byte_budget()).unwrap();

    assert!(matches!(
        cloned.send_message(over_half_the_byte_budget()),
        Err(SendError::ConnectionClosed)
    ));
    assert_eq!(control.stop_reason(), Some(StopReason::OutgoingQueueFull));
}

#[test]
fn oversized_message_rejected_without_stopping_connection() {
    let (sender, _outgoing, control) = IrohPeerSender::new(proto::EntityId::random());

    match sender.send_message(large_ack(
        proto::EntityId::random(),
        proto::EntityId::random(),
        MAX_FRAME_LENGTH,
    )) {
        Err(SendError::Other(error)) => assert!(matches!(
            error.downcast_ref::<EncodeError>(),
            Some(EncodeError::ExceedsFrameLimit)
        )),
        other => panic!("expected the frame limit to refuse the message, got {other:?}"),
    }
    assert_eq!(control.stop_reason(), None);
}
