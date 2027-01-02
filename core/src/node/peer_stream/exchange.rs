//! The request half owns the encoder. The reply half owns the decoder.
//! Polling one must never require the other to release a lock.
use super::*;
use futures::{
    future::BoxFuture,
    stream::{self, BoxStream},
    Sink, Stream,
};
use std::{
    pin::Pin,
    task::{ready, Context as TaskContext, Poll},
};

pub(super) type Replies<T> = BoxStream<'static, Result<T, RequestError>>;

#[async_trait::async_trait]
pub(super) trait WriteRequest<I>: Send {
    async fn write(&mut self, input: I, more_ready: bool) -> Result<(), RequestError>;
    async fn finish(self: Box<Self>) -> Result<(), RequestError>;
}

/// Sink of request members and stream of verified replies. Use SinkExt::close
/// to half-close, then keep reading until the stream ends successfully.
#[must_use = "drive the request and consume its replies"]
pub struct RequestStream<I, O> {
    writer: RequestWriter<I>,
    replies: Replies<O>,
    requires_close: bool,
}

/// The sink returned by RequestStream::split. Closing it writes the end of
/// the request. Dropping it without closing abandons the request.
#[must_use]
pub struct RequestWriter<I> {
    state: WriteState<I>,
    cancelled: BoxFuture<'static, RequestError>,
}

type Writer<I> = Box<dyn WriteRequest<I>>;
enum WriteState<I> {
    Ready(Writer<I>),
    Writing(BoxFuture<'static, Result<Writer<I>, RequestError>>),
    Closing(BoxFuture<'static, Result<(), RequestError>>),
    Closed,
    Failed,
}

impl<I: Send + 'static, O: Send + 'static> RequestStream<I, O> {
    pub(super) fn new<W: WriteRequest<I> + 'static>(
        writer: W,
        replies: Replies<O>,
        requires_close: bool,
        lifecycle: NodeLifecycle,
        closed: tokio::sync::watch::Receiver<bool>,
    ) -> Self {
        let mut write_closed = closed.clone();
        let write_lifecycle = lifecycle.clone();
        let cancelled = Box::pin(async move {
            tokio::select! {
                biased;
                reason = write_lifecycle.wait_halted() => reason.into(),
                _ = write_closed.wait_for(|closed| *closed) => RequestError::ConnectionLost,
            }
        });
        let writer = RequestWriter { state: WriteState::Ready(Box::new(writer)), cancelled };
        // Keep the in-progress decode in the stream across cancelled next()
        // futures, including bridges with multiple records.
        let replies = stream::try_unfold((replies, closed), move |(mut replies, mut closed)| {
            let lifecycle = lifecycle.clone();
            async move {
                let item = tokio::select! {
                    biased;
                    reason = lifecycle.wait_halted() => return Err(reason.into()),
                    _ = closed.wait_for(|closed| *closed) => return Err(RequestError::ConnectionLost),
                    result = replies.try_next() => result?,
                };
                Ok(item.map(|item| (item, (replies, closed))))
            }
        })
        .boxed();
        Self { writer, replies, requires_close }
    }

    /// Drive production and replies together, even on a one-frame pipe.
    /// Input is pulled on demand. Draining the returned stream includes
    /// closing the writer and checking the stream ending in the other direction.
    pub fn with_inputs<'a, S>(self, inputs: S) -> BoxStream<'a, Result<O, RequestError>>
    where S: Stream<Item = I> + Send + 'a {
        use futures::SinkExt;
        let (mut writer, replies) = self.split();
        let send = stream::once(async move {
            use futures::FutureExt;
            let inputs = inputs.peekable();
            futures::pin_mut!(inputs);
            while let Some(item) = inputs.next().await {
                // Never hold a checkpoint open across a producer wait. The
                // producer might be waiting for the very reply we owe it.
                let more_ready = matches!(inputs.as_mut().peek().now_or_never(), Some(Some(_)));
                futures::future::poll_fn(|cx| Pin::new(&mut writer).poll_ready(cx)).await?;
                writer.start_item(item, more_ready)?;
                writer.flush().await?;
            }
            writer.close().await?;
            Ok::<Option<O>, RequestError>(None)
        });
        stream::select(replies.map_ok(Some), send).try_filter_map(|item| futures::future::ready(Ok(item))).boxed()
    }

    /// True when authorization or execution needs the whole input.
    pub fn requires_close(&self) -> bool { self.requires_close }

    /// Each half owns its resources. Dropping one wakes a blocked partner.
    pub fn split(self) -> (RequestWriter<I>, Replies<O>) { (self.writer, self.replies) }
}

impl<I: Send + 'static> RequestWriter<I> {
    fn start_item(&mut self, item: I, more_ready: bool) -> Result<(), RequestError> {
        let WriteState::Ready(mut writer) = std::mem::replace(&mut self.state, WriteState::Failed) else {
            return Err(RequestError::ConnectionLost);
        };
        self.state = WriteState::Writing(Box::pin(async move {
            writer.write(item, more_ready).await?;
            Ok(writer)
        }));
        Ok(())
    }
}

impl<I: Send + 'static> Sink<I> for RequestWriter<I> {
    type Error = RequestError;
    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Result<(), Self::Error>> {
        ready!(self.as_mut().poll_flush(cx))?;
        if matches!(self.state, WriteState::Ready(_)) {
            Poll::Ready(Ok(()))
        } else {
            Poll::Ready(Err(RequestError::ConnectionLost))
        }
    }

    fn start_send(mut self: Pin<&mut Self>, item: I) -> Result<(), Self::Error> { self.start_item(item, false) }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Result<(), Self::Error>> {
        if matches!(self.state, WriteState::Closed) {
            return Poll::Ready(Ok(()));
        }
        if matches!(self.state, WriteState::Failed) {
            return Poll::Ready(Err(RequestError::ConnectionLost));
        }
        if let Poll::Ready(error) = self.cancelled.as_mut().poll(cx) {
            self.state = WriteState::Failed;
            return Poll::Ready(Err(error));
        }
        let result = match &mut self.state {
            WriteState::Writing(write) => ready!(write.as_mut().poll(cx)).map(WriteState::Ready),
            WriteState::Closing(close) => ready!(close.as_mut().poll(cx)).map(|()| WriteState::Closed),
            _ => return Poll::Ready(Ok(())),
        };
        // A failed encoder or a partially sent ending cannot be reused.
        self.state = WriteState::Failed;
        self.state = result?;
        Poll::Ready(Ok(()))
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Result<(), Self::Error>> {
        ready!(self.as_mut().poll_flush(cx))?;
        if matches!(self.state, WriteState::Closed) {
            return Poll::Ready(Ok(()));
        }
        let WriteState::Ready(writer) = std::mem::replace(&mut self.state, WriteState::Failed) else {
            return Poll::Ready(Err(RequestError::ConnectionLost));
        };
        self.state = WriteState::Closing(writer.finish());
        self.poll_flush(cx)
    }
}

impl<I: Send + 'static, O> Sink<I> for RequestStream<I, O> {
    type Error = RequestError;
    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Result<(), Self::Error>> {
        Pin::new(&mut self.writer).poll_ready(cx)
    }
    fn start_send(mut self: Pin<&mut Self>, item: I) -> Result<(), Self::Error> { Pin::new(&mut self.writer).start_send(item) }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Result<(), Self::Error>> {
        Pin::new(&mut self.writer).poll_flush(cx)
    }
    fn poll_close(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Result<(), Self::Error>> {
        Pin::new(&mut self.writer).poll_close(cx)
    }
}

impl<I, O> Stream for RequestStream<I, O> {
    type Item = Result<O, RequestError>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> { self.replies.as_mut().poll_next(cx) }
}

/// Dropping a writer must wake an idle reader even when the connector's
/// other half keeps a pipe alive. A normal close must not cancel the read.
pub(super) async fn read_or_cancel<T>(
    finished: &mut Option<oneshot::Receiver<()>>,
    read: impl std::future::Future<Output = anyhow::Result<T>>,
) -> Result<T, RequestError> {
    futures::pin_mut!(read);
    if let Some(done) = finished {
        tokio::select! {
            biased;
            result = done => {
                result.map_err(|_|RequestError::ConnectionLost)?;
                *finished = None;
            }
            result = &mut read => return result.map_err(failed),
        }
    }
    read.await.map_err(failed)
}
