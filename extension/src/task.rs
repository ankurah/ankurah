//! A stackless Rust guest task. Only futures driven by context operations
//! are supported. A host resumes the task after its one pending call completes.
use crate::{
    guest::{Request, Step},
    wire, Error, Result,
};
use ankurah_stream::{BaseComponent, SigningKey};
use std::{
    future::{poll_fn, Future},
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
};

#[derive(Default)]
enum Exchange {
    #[default]
    Idle,
    Outgoing(u32, Vec<u8>),
    Waiting,
    Answer(Vec<u8>),
}

/// The only route from a guest future to its explicitly supplied task services.
/// This contains no node, credentials, database handles or native pointers.
pub struct ExtensionContext(Arc<Mutex<Exchange>>);

impl ExtensionContext {
    pub async fn call(&mut self, slot: u32, input: Vec<u8>) -> Result<Vec<u8>> {
        if input.len() > wire::MAX_MESSAGE {
            return Err(Error::Budget);
        }
        *self.0.lock().unwrap() = Exchange::Outgoing(slot, input);
        poll_fn(|_| {
            let mut state = self.0.lock().unwrap();
            if let Exchange::Answer(answer) = &mut *state {
                let answer = std::mem::take(answer);
                *state = Exchange::Idle;
                Poll::Ready(Ok(answer))
            } else {
                Poll::Pending
            }
        })
        .await
    }

    /// Use a typed, minted request and reply on a host-approved slot.
    pub async fn request<I: BaseComponent, O: BaseComponent>(&mut self, slot: u32, key: &SigningKey, input: I) -> Result<O> {
        let bytes = self.call(slot, wire::encode(key, (input,))?).await?;
        Ok(wire::decode(&bytes)?.entry_point()?.get::<O>()?)
    }
}

type Work = Pin<Box<dyn Future<Output = Result<Vec<u8>>> + Send>>;

#[derive(Default)]
pub struct GuestTask {
    work: Option<Work>,
    exchange: Arc<Mutex<Exchange>>,
    ticket: u64,
}

impl GuestTask {
    /// An async fn supplies the implementation. The SDK owns its pinned
    /// future and enforces in-order resumption within this isolated instance.
    pub fn step<F: Future<Output = Result<Vec<u8>>> + Send + 'static>(
        &mut self,
        request: Request<'_>,
        start: impl FnOnce(ExtensionContext, Vec<u8>) -> F,
    ) -> Result<Step> {
        match request.resume {
            None if self.work.is_none() => {
                self.work = Some(Box::pin(start(ExtensionContext(self.exchange.clone()), request.input.to_vec())));
            }
            Some(token) if self.work.is_some() && token == self.ticket.to_le_bytes() => {
                let mut exchange = self.exchange.lock().unwrap();
                if !matches!(*exchange, Exchange::Waiting) {
                    return Err(Error::Stale);
                }
                *exchange = Exchange::Answer(request.input.to_vec());
            }
            _ => return Err(Error::Stale),
        }
        // A new poll is scheduled by the host reply. Other sources of
        // wakeups (timers, IO, executor-local tasks) need their own service.
        let mut work = self.work.take().ok_or(Error::Stale)?;
        match work.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(reply) => reply.map(Step::Return),
            Poll::Pending => {
                let outgoing = std::mem::replace(&mut *self.exchange.lock().unwrap(), Exchange::Waiting);
                let Exchange::Outgoing(slot, input) = outgoing else { return Err(Error::Unsupported) };
                self.ticket = self.ticket.checked_add(1).ok_or(Error::Budget)?;
                self.work = Some(work);
                Ok(Step::Call { slot, input, state: self.ticket.to_le_bytes().to_vec() })
            }
        }
    }
}
/// A typed service that a host can grant to an individual invocation.
/// Slots are local to the binding. They never identify a global node service.
pub struct Service<I, O> {
    slot: u32,
    marker: std::marker::PhantomData<fn(I) -> O>,
}
impl<I: BaseComponent, O: BaseComponent> Service<I, O> {
    pub const fn new(slot: u32) -> Self { Self { slot, marker: std::marker::PhantomData } }
    pub async fn call(&self, ctx: &mut ExtensionContext, key: &SigningKey, input: I) -> Result<O> {
        ctx.request(self.slot, key, input).await
    }
    /// Grant one asynchronous operation. The callback can borrow host data and
    /// retain resources such as query guards after the guest has returned.
    #[cfg(feature = "host")]
    pub fn once<'a, F, Fut>(&self, key: &'a SigningKey, handler: F) -> impl crate::host::TaskServices + 'a
    where
        F: FnOnce(I) -> Fut + Send + 'a,
        Fut: Future<Output = Result<O>> + Send + 'a,
        I: Send + 'a,
        O: Send + 'a,
    {
        struct Once<'a, F, I, O> {
            key: &'a SigningKey,
            slot: u32,
            handler: Option<F>,
            marker: std::marker::PhantomData<fn(I) -> O>,
        }
        impl<F, Fut, I, O> crate::host::TaskServices for Once<'_, F, I, O>
        where
            F: FnOnce(I) -> Fut + Send,
            Fut: Future<Output = Result<O>> + Send,
            I: BaseComponent + Send,
            O: BaseComponent + Send,
        {
            fn call(&mut self, slot: u32, input: Vec<u8>) -> futures::future::BoxFuture<'_, Result<Vec<u8>>> {
                Box::pin(async move {
                    if slot != self.slot {
                        return Err(Error::Denied);
                    }
                    let handler = self.handler.take().ok_or(Error::Denied)?;
                    crate::Contract::of::<I>()?.check(&input)?;
                    let args = wire::decode(&input)?.entry_point()?.get::<I>()?;
                    wire::encode(self.key, (handler(args).await?,))
                })
            }
        }
        Once::<F, I, O> { key, slot: self.slot, handler: Some(handler), marker: std::marker::PhantomData }
    }
}

impl GuestTask {
    /// Adapt an ordinary async handler to the step ABI with minted Stream
    /// arguments and replies. The first poll consumes the arguments exactly once.
    pub fn respond<I: BaseComponent, O: BaseComponent, F: Future<Output = Result<O>> + Send + 'static>(
        &mut self,
        request: Request<'_>,
        key: SigningKey,
        method: impl FnOnce(ExtensionContext, I) -> F + Send + 'static,
    ) -> Result<Step> {
        self.step(request, move |ctx, bytes| async move {
            let args = wire::decode(&bytes)?.entry_point()?.get::<I>()?;
            wire::encode(&key, (method(ctx, args).await?,))
        })
    }
}
