use super::*;
use ankurah_core::connector::SendError;
use futures_util::SinkExt;
use std::pin::pin;
use tokio_util::{
    bytes::Bytes,
    codec::{FramedWrite, LengthDelimitedCodec},
};

use crate::{connection::sender::OUTGOING_BYTE_CAPACITY, fake_node::large_ack};

/// The test's runtime has one thread, so no connection task runs between the two sends: each node queues its acknowledgement
/// before its connection has read any of the other's.
#[tokio::test]
async fn frames_over_receive_window_reach_both_nodes() {
    bounded(async {
        let connected = ConnectionPair::new().await;
        let (server_node, client_node) = (FakeNode::new(), FakeNode::new());
        let server = serve_server(&server_node, &registry_of(&server_node), &connected.server);
        let client = serve_client(&client_node, &registry_of(&client_node), &connected.client);
        let (server_id, client_id) = (server_node.id(), client_node.id());
        wait_until("each node to register the other", || {
            server_node.is_registered(client_id) && client_node.is_registered(server_id)
        })
        .await;

        server_node
            .send_to(client_id, large_ack(server_node.id(),client_id,LARGE_ACK))
            .unwrap();
        client_node
            .send_to(server_id, large_ack(client_id,server_id,LARGE_ACK))
            .unwrap();

        for (receiver, sender) in [(&client_node, "server"), (&server_node, "client")] {
            let received = timeout(Duration::from_secs(10), receiver.received())
                .await
                .unwrap_or_else(|_| panic!("the {sender}'s acknowledgement never arrived"));
            assert!(matches!(
                received,
                proto::NodeMessage::UpdateAck(proto::NodeUpdateAck{body:proto::NodeUpdateAckBody::Error(text),..}) if text.len() == LARGE_ACK
            ));
        }

        server.abort();
        client.abort();
        connected.close().await;
    })
    .await
}

#[tokio::test]
async fn replacement_interrupts_blocked_write() {
    bounded(async {
        let connected = ConnectionPair::new().await;
        let server_node = FakeNode::new();
        let registry = registry_of(&server_node);
        let server = serve_server(&server_node, &registry, &connected.server);
        let client_id = proto::EntityId::random();
        let _unread = handshake_as_client(&connected.client, client_id).await;
        wait_until("the server to register the client", || {
            server_node.is_registered(client_id)
        })
        .await;

        server_node
            .send_to(client_id, large_ack(server_node.id(), client_id, LARGE_ACK))
            .unwrap();
        // Give the write time to fill the client's receive window, which the client never empties.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!server.is_finished(), "the exchange must still be writing");

        // A newer connection of the client's node id registers, which stops this one.
        let (sender, _outgoing, control) = IrohPeerSender::new(client_id);
        let _newer = registry.register(presence(client_id), sender, control).await.unwrap();

        let outcome = outcome_of(server, "stopping the connection must end its exchange").await;
        assert!(
            outcome.is_ok(),
            "a replaced connection should close cleanly, got {outcome:?}"
        );
        connected.close().await;
    })
    .await
}

#[tokio::test]
async fn queue_overflow_ends_exchange() {
    bounded(async {
        let connected = ConnectionPair::new().await;
        let server_node = FakeNode::new();
        let server = serve_server(&server_node, &registry_of(&server_node), &connected.server);
        let client_id = proto::EntityId::random();
        let _unread = handshake_as_client(&connected.client, client_id).await;
        wait_until("the server to register the client", || {
            server_node.is_registered(client_id)
        })
        .await;

        // The client reads nothing, so the first acknowledgement keeps its share of the byte budget and the second cannot fit.
        let over_half_the_byte_budget = OUTGOING_BYTE_CAPACITY / 2 + 1;
        server_node
            .send_to(
                client_id,
                large_ack(server_node.id(), client_id, over_half_the_byte_budget),
            )
            .unwrap();
        assert!(matches!(
            server_node.send_to(
                client_id,
                large_ack(server_node.id(), client_id, over_half_the_byte_budget)
            ),
            Err(SendError::ConnectionClosed)
        ));

        let outcome = outcome_of(server, "a full outgoing queue must end the connection").await;
        assert!(
            matches!(outcome, Err(ConnectionError::OutgoingQueueFull)),
            "expected the queue-full error, got {outcome:?}"
        );
        connected.close().await;
    })
    .await
}

/// The client's messages and the end of its stream have all arrived before the server reads the first of them. The
/// exchange returns to the scheduler after each message, so a stop requested after the first ends the exchange before
/// it reads the rest.
#[tokio::test]
async fn stop_interrupts_buffered_reads() {
    bounded(async {
        let connected = ConnectionPair::new().await;
        let server_node = FakeNode::new();
        let registry = registry_of(&server_node);
        let client_id = proto::EntityId::random();

        // The server opens the stream and sends its Presence, as `accept` does.
        let (send, receive) = connected
            .server
            .open_bi()
            .await
            .expect("the server must open the stream");
        let mut server_frames = Frames::new(send, receive, MAX_HANDSHAKE_FRAME_LENGTH);
        send_handshake(
            &mut server_frames,
            &proto::Message::Presence(presence(server_node.id())),
        )
        .await
        .expect("the server's Presence must be sent");

        // The client sends its Presence and three messages, finishes its stream, and waits until the server has
        // acknowledged all of it, so that every frame has arrived before the server reads the first.
        let (send, _receive) = connected
            .client
            .accept_bi()
            .await
            .expect("the server must open the stream");
        let mut client_writer = FramedWrite::new(send, LengthDelimitedCodec::new());
        for message in [
            proto::Message::Presence(presence(client_id)),
            proto::Message::PeerMessage(proto::NodeMessage::UnsubscribeQuery {
                from: client_id,
                query_id: proto::QueryId::new(),
            }),
            proto::Message::PeerMessage(proto::NodeMessage::UnsubscribeQuery {
                from: client_id,
                query_id: proto::QueryId::new(),
            }),
            proto::Message::PeerMessage(proto::NodeMessage::UnsubscribeQuery {
                from: client_id,
                query_id: proto::QueryId::new(),
            }),
        ] {
            let frame = bincode::serialize(&message).expect("the message must encode");
            client_writer
                .send(Bytes::from(frame))
                .await
                .expect("the client's frame must be sent");
        }
        let send = client_writer.get_mut();
        send.finish().expect("the client's stream must finish");
        send.stopped()
            .await
            .expect("the server must acknowledge the client's stream");

        let client_presence = peer_presence(&mut server_frames)
            .await
            .expect("the client's Presence must arrive");
        let registered = register_or_refuse(&connected.server, &registry, &mut server_frames, client_presence)
            .await
            .expect("the test node must register the client");
        let control = registered.control.clone();
        let server = connected.server.clone();
        let mut exchanging = pin!(exchange(&server, &server_node, server_frames, registered));
        assert!(
            futures_util::poll!(exchanging.as_mut()).is_pending(),
            "the exchange read every message and the end of the stream without returning to the scheduler"
        );

        // A stop for a full queue ends the exchange with an error, which the end of the client's stream would not.
        control.stop_connection(StopReason::OutgoingQueueFull);
        let outcome = exchanging.await;
        assert!(
            matches!(outcome, Err(ConnectionError::OutgoingQueueFull)),
            "expected the stop to end the exchange, got {outcome:?}"
        );
        connected.close().await;
    })
    .await
}
