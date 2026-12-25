use super::*;
use async_trait::async_trait;
use std::{sync::OnceLock, time::Duration};

fn builder() -> NodeBuilder<TestStorage, PermissiveAgent> { Node::builder(Arc::new(TestStorage::default()), PermissiveAgent::new()) }

const A: proto::EntityId = proto::EntityId::from_bytes([1; 32]);
const B: proto::EntityId = proto::EntityId::from_bytes([2; 32]);
const REFUSE_ID: proto::EntityId = proto::EntityId::from_bytes([3; 32]);

struct Probe(proto::EntityId);

#[async_trait]
impl NodeExtension<TestStorage, PermissiveAgent> for Probe {
    fn id(&self) -> proto::EntityId { self.0 }
    fn name(&self) -> &'static str { "Probe" }

    async fn provide_presence_data<'a>(
        &'a self,
        _: CallContext<'a, PresenceDataError>,
        _: (),
    ) -> Result<Option<Vec<u8>>, PresenceDataError> {
        Ok(Some(self.0.to_bytes().to_vec()))
    }

    async fn before_peer_registration<'a>(
        &'a self,
        _: CallContext<'a, PeerRefusal>,
        (presence, sender): (&proto::Presence, &dyn PeerSender),
    ) -> Result<Option<()>, PeerRefusal> {
        assert_eq!(sender.recipient_node_id(), presence.node_id);
        assert_eq!(presence.extensions[&self.0], self.0.to_bytes());
        Ok(None)
    }
}

struct Refuse;

#[async_trait]
impl NodeExtension<TestStorage, PermissiveAgent> for Refuse {
    fn id(&self) -> proto::EntityId { REFUSE_ID }
    fn name(&self) -> &'static str { "Refuse" }

    async fn before_peer_registration<'a>(
        &'a self,
        _: CallContext<'a, PeerRefusal>,
        (presence, _): (&proto::Presence, &dyn PeerSender),
    ) -> Result<Option<()>, PeerRefusal> {
        assert!(!presence.extensions.contains_key(&REFUSE_ID));
        Err(PeerRefusal("declined".into()))
    }
}

#[test]
fn extension_rejects_an_already_configured_id() -> anyhow::Result<()> {
    let result = builder().extension(Probe(A))?.extension(Probe(B))?.extension(FailingPresence);
    let error = result.err().unwrap();
    assert_eq!(error.extension_id, A);
    assert_eq!(error.to_string(), format!("extension id {A} is already configured (adding FailingPresence)"));
    let result = builder().extension(Refuse)?.extension(Refuse);
    assert!(matches!(result, Err(ExtensionAlreadyConfigured { extension_id: REFUSE_ID, .. })));
    Ok(())
}

#[tokio::test]
async fn with_ext_lends_a_unique_extension_to_another_hook() -> anyhow::Result<()> {
    struct ReadProbe(OnceLock<WeakNode<TestStorage, PermissiveAgent>>);

    #[async_trait]
    impl NodeExtension<TestStorage, PermissiveAgent> for ReadProbe {
        fn id(&self) -> proto::EntityId { proto::EntityId::from_bytes([5; 32]) }
        fn name(&self) -> &'static str { "ReadProbe" }

        fn inject_node(&self, node: WeakNode<TestStorage, PermissiveAgent>) {
            assert!(self.0.set(node).is_ok());
        }

        async fn provide_presence_data<'a>(
            &'a self,
            _: CallContext<'a, PresenceDataError>,
            _: (),
        ) -> Result<Option<Vec<u8>>, PresenceDataError> {
            let node = self.0.get().unwrap().upgrade().unwrap();
            Ok(node.with_ext(|probe: &Probe| probe.0.to_bytes().to_vec()))
        }
    }

    let reader = ReadProbe(OnceLock::new());
    let id = reader.id();
    let node = builder().extension(reader)?.extension(Probe(A))?.build();
    assert_eq!(node.presence().await?.extensions[&id], A.to_bytes());
    assert!(node.with_ext(|_: &Refuse| panic!("missing extension")).is_none());

    let ambiguous = builder().extension(Probe(A))?.extension(Probe(B))?.build();
    assert!(ambiguous.with_ext(|_: &Probe| panic!("ambiguous extension")).is_none());
    Ok(())
}

#[tokio::test]
async fn call_ext_async_polls_extensions_concurrently() -> anyhow::Result<()> {
    let node = builder().extension(Probe(A))?.extension(Probe(B))?.build();
    let both_started = tokio::sync::Barrier::new(2);
    let calls = node.call_ext_async(
        async |e, _, barrier| {
            barrier.wait().await;
            Ok::<_, PeerRefusal>(Some(e.id()))
        },
        &both_started,
    );
    let results = tokio::time::timeout(Duration::from_secs(2), calls).await??;
    assert!(results.eq([(A, A), (B, B)]));
    Ok(())
}

#[tokio::test]
async fn local_hooks_identify_refusals_without_presence_data() -> anyhow::Result<()> {
    let node = builder().extension(Refuse)?.extension(Reset(OnceLock::new()))?.build();
    assert!(node.presence().await?.extensions.is_empty());
    let id = proto::EntityId::random();
    let result = node.register_peer(presence(id), Box::new(ClosedSender(id))).await;
    let error = result.unwrap_err();
    assert_eq!(error.to_string(), "extension Refuse refused the peer: declined");
    assert!(matches!(error, PeerConnectionError::Refused(ExtensionError { extension_id: REFUSE_ID, .. })));
    Ok(())
}

#[tokio::test]
async fn extensions_are_matched_by_id_regardless_of_registration_order() -> anyhow::Result<()> {
    let server = builder().durable().extension(Probe(A))?.extension(Refuse)?.extension(Probe(B))?.build();
    let presence = server.presence().await?;
    assert_eq!(presence.extensions.len(), 2);
    let node = builder().extension(Probe(B))?.extension(Probe(A))?.build();
    node.register_peer(presence, Box::new(ClosedSender(server.id))).await?;
    assert_eq!(node.get_durable_peers(), [server.id]);
    node.deregister_peer(server.id);
    Ok(())
}

#[tokio::test]
async fn refusal_prevents_publishing_the_peer() -> anyhow::Result<()> {
    let server = builder().durable().extension(Probe(A))?.build();
    let node = builder().extension(Probe(A))?.extension(Refuse)?.extension(Probe(B))?.build();
    let result = node.register_peer(server.presence().await?, Box::new(ClosedSender(server.id))).await;
    assert!(matches!(result, Err(PeerConnectionError::Refused(ExtensionError { extension_id: REFUSE_ID, .. }))));
    assert!(node.peer_connections.is_empty());
    assert!(node.get_durable_peers().is_empty());
    Ok(())
}

struct Reset(OnceLock<WeakNode<TestStorage, PermissiveAgent>>);

#[async_trait]
impl NodeExtension<TestStorage, PermissiveAgent> for Reset {
    fn id(&self) -> proto::EntityId { proto::EntityId::from_bytes([4; 32]) }
    fn name(&self) -> &'static str { "Reset" }

    fn inject_node(&self, node: WeakNode<TestStorage, PermissiveAgent>) {
        assert!(self.0.set(node).is_ok());
    }

    async fn before_peer_registration<'a>(
        &'a self,
        _: CallContext<'a, PeerRefusal>,
        _: (&proto::Presence, &dyn PeerSender),
    ) -> Result<Option<()>, PeerRefusal> {
        self.0.get().unwrap().upgrade().unwrap().reset().await.unwrap();
        Ok(None)
    }
}

#[tokio::test]
async fn reset_inside_a_hook_finishes_and_prevents_registration_even_if_the_hook_accepts() -> anyhow::Result<()> {
    let node = builder().extension(Reset(OnceLock::new()))?.build();
    let id = proto::EntityId::random();
    let result = tokio::time::timeout(Duration::from_secs(2), node.register_peer(presence(id), Box::new(ClosedSender(id)))).await?;
    assert_eq!(result, Err(PeerConnectionError::NodeHalted(NodeHaltReason::Reset)));
    assert!(node.peer_connections.is_empty());
    Ok(())
}

struct FailingPresence;

#[async_trait]
impl NodeExtension<TestStorage, PermissiveAgent> for FailingPresence {
    fn id(&self) -> proto::EntityId { A }
    fn name(&self) -> &'static str { "FailingPresence" }

    async fn provide_presence_data<'a>(
        &'a self,
        _: CallContext<'a, PresenceDataError>,
        _: (),
    ) -> Result<Option<Vec<u8>>, PresenceDataError> {
        Err(PresenceDataError("local data unavailable".into()))
    }
}

#[tokio::test]
async fn a_presence_data_error_aborts_the_handshake() -> anyhow::Result<()> {
    let node = builder().extension(FailingPresence)?.build();
    let error = node.presence().await.unwrap_err();
    assert_eq!(error.to_string(), "extension FailingPresence could not provide presence data: local data unavailable");
    let PeerConnectionError::PresenceData(error) = error else { panic!("expected a presence data error") };
    assert_eq!(error.extension_id, A);
    assert_eq!(error.source, PresenceDataError("local data unavailable".into()));
    Ok(())
}
