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
