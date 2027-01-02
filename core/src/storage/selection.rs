use super::*;
use std::task::Poll;

pub type SelectionStream<'a> = futures::stream::BoxStream<'a, Result<Attested<EntityState>, RetrievalError>>;
pub type SelectionSender = tokio::sync::mpsc::Sender<Attested<EntityState>>;

pub(super) fn head(row: Attested<EntityState>) -> ankurah_proto::KnownEntity {
    ankurah_proto::KnownEntity { entity_id: row.payload.entity_id, head: row.payload.state.head }
}

/// Bridge a native cursor to a caller-driven stream. A blocking worker can read
/// one row ahead of the handoff. Dropping the consumer unblocks a pending send.
/// Join errors and read errors follow the last successful row, never clean EOF.
pub fn selection_stream<'a, F>(start: impl FnOnce(SelectionSender) -> F) -> SelectionStream<'a>
where F: Future<Output = Result<(), RetrievalError>> + Send + 'a {
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let mut producer = Some(Box::pin(start(tx)));
    let mut error = None;
    Box::pin(futures::stream::poll_fn(move |cx| {
        if let Some(future) = &mut producer {
            if let Poll::Ready(result) = future.as_mut().poll(cx) {
                error = result.err();
                producer = None;
            }
        }
        match rx.poll_recv(cx) {
            Poll::Ready(Some(row)) => Poll::Ready(Some(Ok(row))),
            Poll::Ready(None) if producer.is_none() => Poll::Ready(error.take().map(Err)),
            _ => Poll::Pending,
        }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::TryStreamExt;

    fn row() -> Attested<EntityState> { Attested::opt(EntityState { entity_id: EntityId::random(), state: Default::default() }, None) }

    #[tokio::test]
    async fn final_read_failure_follows_the_last_row() {
        let mut scan = selection_stream(|tx| async move {
            tx.send(row()).await.unwrap();
            Err(RetrievalError::SelectionChanged)
        });
        assert!(scan.try_next().await.unwrap().is_some());
        assert!(matches!(scan.try_next().await, Err(RetrievalError::SelectionChanged)));
        assert!(scan.try_next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn dropping_a_partial_scan_releases_the_blocking_cursor() {
        let (done, closed) = tokio::sync::oneshot::channel();
        let mut scan = selection_stream(|tx| async move {
            tokio::task::spawn_blocking(move || {
                let mut sent = 0;
                while tx.blocking_send(row()).is_ok() {
                    sent += 1;
                }
                done.send(sent).unwrap();
            })
            .await?;
            Ok(())
        });
        assert!(scan.try_next().await.unwrap().is_some());
        drop(scan);
        let sent = tokio::time::timeout(std::time::Duration::from_secs(5), closed).await.unwrap().unwrap();
        assert!((1..=2).contains(&sent));
    }
}
