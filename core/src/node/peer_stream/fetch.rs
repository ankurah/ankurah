//! One selection, one authorization decision, two independently driven halves.
use super::exchange::WriteRequest;
use super::request::{unexpected, Opening};
use super::*;
use ankurah_proto_stream::{FetchInput, FetchStart, Incoming, Member, Records, Replies};
use futures::stream;
use tokio::sync::mpsc;

// A caller driving both halves can half-close an empty input immediately.
// Even on this path, no local ID or head leaves before verified acceptance.
pub(in crate::node) struct AutomaticFetch(pub(in crate::node) proto::Fetch);

struct Output {
    admission: Option<oneshot::Receiver<()>>,
    input: FetchInput,
    sent: mpsc::Sender<proto::EntityId>,
    finished: oneshot::Sender<()>,
}

#[async_trait::async_trait]
impl WriteRequest<proto::KnownEntity> for Output {
    async fn write(&mut self, known: proto::KnownEntity, more_ready: bool) -> Result<(), RequestError> {
        if let Some(admission) = self.admission.take() {
            admission.await.map_err(|_| RequestError::ConnectionLost)?;
        }
        self.sent.send(known.entity_id).await.map_err(|_| RequestError::ConnectionLost)?;
        tokio::select! {
            _ = self.sent.closed() => Err(RequestError::ConnectionLost),
            result = async {
                if more_ready && self.sent.capacity()>0 { self.input.feed(known).await }
                else { self.input.send(known).await }
            } => result.map_err(failed),
        }
    }

    async fn finish(self: Box<Self>) -> Result<(), RequestError> {
        let mut output = *self;
        drop(output.sent);
        tokio::select! {
            biased;
            _ = output.finished.closed() => return Err(RequestError::ConnectionLost),
            result = output.input.finish() => result.map_err(failed)?,
        }
        output.finished.send(()).map_err(|_| RequestError::ConnectionLost)
    }
}

struct Admission {
    peer: proto::EntityId,
    local: proto::EntityId,
    id: proto::RequestId,
    ready: oneshot::Sender<()>,
}

struct Responses {
    admission: Option<Admission>,
    incoming: Incoming,
    expected: mpsc::Receiver<proto::EntityId>,
    finished: Option<oneshot::Receiver<()>>,
}

impl Responses {
    async fn read(mut self) -> Result<Option<(FetchItem, Self)>, RequestError> {
        if let Some(Admission { peer, local, id, ready }) = self.admission.take() {
            let result = exchange::read_or_cancel(&mut self.finished, self.incoming.fetch_accepted(peer, local, &id)).await?;
            if let Some(error) = result {
                self.incoming.finish().await.map_err(failed)?;
                return Err(RequestError::ServerError(error));
            }
            // An empty producer can already have finished.
            let _ = ready.send(());
        }
        let item = match exchange::read_or_cancel(&mut self.finished, self.incoming.fetch_item()).await {
            Err(RequestError::SelectionChanged) => {
                if !matches!(self.expected.try_recv(), Err(mpsc::error::TryRecvError::Disconnected)) {
                    return Err(unexpected());
                }
                if let Some(finished) = self.finished.take() {
                    finished.await.map_err(|_| RequestError::ConnectionLost)?;
                }
                self.incoming.finish().await.map_err(failed)?;
                return Err(RequestError::SelectionChanged);
            }
            result => result?,
        };
        match self.expected.try_recv() {
            Ok(id) if item.as_ref().map(FetchItem::entity_id) == Some(id) => {}
            Err(mpsc::error::TryRecvError::Disconnected) => {
                if let Some(finished) = self.finished.take() {
                    finished.await.map_err(|_| RequestError::ConnectionLost)?;
                }
                match &item {
                    None => {
                        self.incoming.finish().await.map_err(failed)?;
                        return Ok(None);
                    }
                    Some(FetchItem::Delta(proto::EntityDelta { content: proto::DeltaContent::StateSnapshot { .. }, .. })) => {}
                    _ => return Err(RequestError::ServerError("expected an additional Fetch snapshot".into())),
                }
            }
            _ => return Err(RequestError::ServerError("missing or uncorrelated Fetch reply".into())),
        }
        Ok(item.map(|item| (item, self)))
    }
}

#[async_trait::async_trait]
impl PeerRequest for proto::Fetch {
    type Input = proto::KnownEntity;
    type Output = FetchItem;
    async fn start<SE: StorageEngine + 'static, PA: PolicyAgent>(
        self,
        open: Opening<SE, PA>,
    ) -> Result<RequestStream<Self::Input, Self::Output>, RequestError> {
        start_fetch(self, open, false).await
    }
}

#[async_trait::async_trait]
impl PeerRequest for AutomaticFetch {
    type Input = proto::KnownEntity;
    type Output = FetchItem;
    async fn start<SE: StorageEngine + 'static, PA: PolicyAgent>(
        self,
        open: Opening<SE, PA>,
    ) -> Result<RequestStream<Self::Input, Self::Output>, RequestError> {
        start_fetch(self.0, open, true).await
    }
}

async fn start_fetch<SE: StorageEngine + 'static, PA: PolicyAgent>(
    fetch: proto::Fetch,
    mut open: Opening<SE, PA>,
    automatic: bool,
) -> Result<RequestStream<proto::KnownEntity, FetchItem>, RequestError> {
    let body = proto::NodeRequestBody::Fetch { selection: fetch.selection, known_matches: vec![] };
    let streaming = open.streaming_fetch
        && open.node.policy_agent.fetch_authorization() != FetchAuthorization::Complete
        && !crate::schema::request_bypasses_policy(&body);
    let Some((mut incoming, records)) = open.wire.take_if(|_| streaming) else {
        return open
            .after_close(body, Member::Head, |reply| match reply {
                Replies::Fetch(items) => Ok(items.map_ok(FetchItem::Delta).map_err(failed).boxed()),
                _ => Err(unexpected()),
            })
            .await;
    };
    let (request, auth) = open.node.prepare_request(open.peer, &open.credentials, body)?;
    let id = request.id.clone();
    let input = records.open_fetch(request, auth).await.map_err(failed)?;
    let (write_gate, read_gate) = if automatic {
        let (ready, wait) = oneshot::channel();
        (Some(wait), Some(Admission { peer: open.peer, local: open.node.id, id, ready }))
    } else {
        if let Some(error) = incoming.fetch_accepted(open.peer, open.node.id, &id).await.map_err(failed)? {
            input.finish().await.map_err(failed)?;
            incoming.finish().await.map_err(failed)?;
            return Err(RequestError::ServerError(error));
        }
        (None, None)
    };
    // Only correlation IDs wait here, up to 64 KiB of payload.
    let (sent, expected) = mpsc::channel(64 * 1024 / std::mem::size_of::<proto::EntityId>());
    let (done, finished) = oneshot::channel();
    let replies =
        stream::try_unfold(Responses { admission: read_gate, incoming, expected, finished: Some(finished) }, Responses::read).boxed();
    Ok(RequestStream::new(
        Output { admission: write_gate, input, sent, finished: done },
        replies,
        false,
        open.node.lifecycle.clone(),
        open.closed,
    ))
}

/// A signed checkpoint or an unsigned transport can have more input ready.
/// Flush outstanding replies before waiting for a producer that may depend
/// on them. Keep the same read future across the flush.
async fn next_member(start: &FetchStart, incoming: &mut Incoming, records: &mut Records) -> anyhow::Result<Option<proto::KnownEntity>> {
    let next = start.member(incoming);
    futures::pin_mut!(next);
    if let std::task::Poll::Ready(result) = futures::poll!(&mut next) {
        return result;
    }
    records.flush().await?;
    next.await
}

impl<SE: StorageEngine + 'static, PA: PolicyAgent> Node<SE, PA> {
    pub(super) async fn serve_open_fetch(&self, start: FetchStart, mut incoming: Incoming, mut records: Records) -> anyhow::Result<()> {
        let request = &start.request;
        let peer = request.from;
        let authorization = self.policy_agent.fetch_authorization();
        let prepare = async {
            anyhow::ensure!(
                authorization != FetchAuthorization::Complete && !crate::schema::request_bypasses_policy(&request.body),
                "this selection requires a complete Fetch request"
            );
            let credentials = self.authorize_request(&start.auth, request).await?;
            let proto::NodeRequestBody::Fetch { selection, .. } = &request.body else { anyhow::bail!("expected Fetch") };
            let mut selection = selection.clone();
            let policy = ContextPolicy::from_credentials(&self.policy_agent, &credentials);
            selection.predicate = policy.filter_predicate(selection.predicate)?;
            let states = self.storage.select_heads(&selection).await?;
            Ok::<_, anyhow::Error>((credentials, policy, selection.predicate, states))
        };
        let (credentials, mut policy, admitted, states) = match prepare.await {
            Ok(result) => result,
            Err(error) => {
                records
                    .reply(proto::NodeResponse {
                        from: self.id,
                        to: peer,
                        request_id: request.id.clone(),
                        body: proto::NodeResponseBody::Error(error.to_string()),
                    })
                    .await?;
                records.finish().await?;
                // Dropping an unfinished WebSocket reader sends RESET, which
                // could discard the rejection before the peer consumes it.
                return incoming.finish().await;
            }
        };
        // Recheck the same opening. Never switch principals or
        // silently broaden the captured selection on an existing exchange.
        let revalidate = || async {
            let current = self.authorize_request(&start.auth, request).await?;
            anyhow::ensure!(current == credentials, "Fetch credentials changed");
            // A policy revision can change a predicate for the same principal.
            let policy = ContextPolicy::from_credentials(&self.policy_agent, &current);
            let proto::NodeRequestBody::Fetch { selection, .. } = &request.body else { anyhow::bail!("expected Fetch") };
            anyhow::ensure!(policy.filter_predicate(selection.predicate.clone())? == admitted, "Fetch authorization changed");
            Ok::<_, anyhow::Error>(policy)
        };
        // Preserve the selected order without retaining state buffers or a
        // database transaction while waiting for an arbitrary number of heads.
        let mut selected: indexmap::IndexMap<_, _> = states.into_iter().map(|s| (s.entity_id, Some(s.head))).collect();
        let mut changed = false;
        records.accept_fetch(self.id, peer, &request.id).await?;
        let mut first_reply = true;
        while let Some(known) = next_member(&start, &mut incoming, &mut records).await? {
            if authorization == FetchAuthorization::Revalidate {
                policy = revalidate().await?;
            }
            let id = known.entity_id;
            let state = match selected.get_mut(&id).and_then(Option::take) {
                Some(head) => match self.storage.selected_state(&proto::KnownEntity { entity_id: id, head }).await {
                    Ok(state) => Some(state),
                    Err(RetrievalError::SelectionChanged) => {
                        changed = true;
                        None
                    }
                    Err(error) => return Err(error.into()),
                },
                // A known entity may have left the selection. Repeated IDs
                // also take this path after we release their initial state.
                None => match self.storage.get_state(id).await {
                    Ok(state) => Some(state),
                    Err(RetrievalError::EntityNotFound(_)) => None,
                    Err(error) => return Err(error.into()),
                },
            };
            let delta = match state {
                Some(state) if policy.check_read(&state.payload.entity_id, &state.payload.state).is_ok() => {
                    self.delta_for_head(Some(&known.head), state, &policy).await?
                }
                _ => None,
            };
            if let Some(delta) = delta {
                records.feed_delta(delta).await?;
            } else {
                records.feed_no_delta(id).await?;
            }
            if first_reply {
                first_reply = false;
                records.flush().await?;
            }
        }
        records.flush().await?;
        incoming.finish().await?;
        // Drain and correlate every input before reporting a conflict, so
        // the caller's writer cannot race a retry with a failed half-close.
        let mut first = true;
        for (entity_id, head) in selected {
            let Some(head) = head else { continue };
            if changed {
                break;
            }
            if authorization == FetchAuthorization::Revalidate {
                policy = revalidate().await?;
            }
            let state = match self.storage.selected_state(&proto::KnownEntity { entity_id, head }).await {
                Ok(state) => state,
                Err(RetrievalError::SelectionChanged) => {
                    changed = true;
                    break;
                }
                Err(error) => return Err(error.into()),
            };
            if policy.check_read(&state.payload.entity_id, &state.payload.state).is_ok() {
                if let Some(delta) = self.delta_for_head(None, state, &policy).await? {
                    records.feed_delta(delta).await?;
                    if first {
                        records.flush().await?;
                        first = false;
                    }
                }
            }
        }
        if changed {
            records.selection_changed().await?;
        }
        records.finish().await
    }
}
