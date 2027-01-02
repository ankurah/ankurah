use super::*;

#[tokio::test]
async fn disconnect_cancels_pending_registration() {
    bounded(async {
        let connected = ConnectionPair::new().await;
        let server_node = FakeNode::new();
        let registry = registry_of(&server_node);
        let mut gate = server_node.hold_next_registration();
        let server = serve_server(&server_node, &registry, &connected.server);
        let client_id = proto::EntityId::random();
        let _unread = handshake_as_client(&connected.client, client_id).await;
        (&mut gate.arrived).await.expect("the registration must reach the gate");

        connected.client.close(0u32.into(), b"");
        let outcome = outcome_of(
            server,
            "the connection's close must end its attempt while registration waits",
        )
        .await;
        assert!(
            matches!(outcome, Err(ConnectionError::Connection(_))),
            "expected the closed connection to end the attempt, got {outcome:?}"
        );
        assert_eq!(
            registry.registrations_of(client_id),
            None,
            "the claim on the node id outlived its connection"
        );
        assert!(!server_node.is_registered(client_id));
        connected.close().await;
    })
    .await
}
