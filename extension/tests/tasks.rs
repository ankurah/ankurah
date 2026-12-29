#![cfg(feature = "host")]
#[allow(dead_code)]
mod support;
use ankurah_extensions::{
    guest::Request,
    host::*,
    task::{ExtensionContext, GuestTask},
    Error, Result,
};
use futures::{executor::block_on, future::BoxFuture, FutureExt};
use support::*;

async fn label(mut ctx: ExtensionContext, input: Vec<u8>) -> Result<Vec<u8>> {
    let fetched = ctx.call(1, input).await?;
    ctx.call(2, fetched).await
}

fn setup() -> Result<(Registry, Binding)> {
    let host = Registry::default();
    let id = host.install_native_factory(description(), || {
        let mut task = GuestTask::default();
        move |r: Request<'_>| task.step(r, label)
    })?;
    let binding = host.bind(id, selection(&verb(), 1, b""))?;
    host.grant(Caller::Host, 1, binding)?;
    Ok((host, binding))
}

struct Echo;
impl TaskServices for Echo {
    fn call(&mut self, slot: u32, input: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>>> {
        async move {
            match slot {
                1 => Ok(input),
                2 => match uppercase::handle(Request { kind: kind(), verb: verb().id, config: &[], input: &input, resume: None })? {
                    ankurah_extensions::guest::Step::Return(data) => Ok(data),
                    _ => Err(Error::Unsupported),
                },
                _ => Err(Error::Denied),
            }
        }
        .boxed()
    }
}

#[test]
fn ordinary_rust_await_and_bounded_work() -> Result<()> {
    let (host, binding) = setup()?;
    let reply = block_on(host.invoke_task(1, binding, input("hello"), Echo, 2))?;
    assert_eq!(output(&reply), "HELLO");
    assert!(matches!(block_on(host.invoke_task(1, binding, input("hello"), Echo, 1)), Err(Error::Budget)));
    assert!(matches!(block_on(host.invoke_task(2, binding, input("hello"), Echo, 2)), Err(Error::Denied)));
    Ok(())
}

struct Park {
    _guard: futures::channel::oneshot::Sender<()>,
}
impl TaskServices for Park {
    fn call(&mut self, _: u32, _: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>>> { futures::future::pending().boxed() }
}

#[test]
fn cancellation_and_replacement_drop_live_resources() -> Result<()> {
    for action in 0..4 {
        let (host, binding) = setup()?;
        let (guard, released) = futures::channel::oneshot::channel();
        let mut pending = Box::pin(host.invoke_task(1, binding, input("stays pending"), Park { _guard: guard }, 2));
        assert!(pending.as_mut().now_or_never().is_none());
        // A second independent task can run while this one sleeps.
        assert_eq!(output(&block_on(host.invoke_task(1, binding, input("another"), Echo, 2))?), "ANOTHER");
        match action {
            0 => host.revoke(Caller::Host, 1),
            1 => host.grant(Caller::Host, 1, binding)?,
            2 => host.unbind(binding),
            _ => {
                drop(pending);
                assert!(block_on(released).is_err());
                continue;
            }
        }
        assert!(matches!(pending.now_or_never(), Some(Err(Error::Stale))));
        assert!(block_on(released).is_err());
    }
    Ok(())
}

#[test]
fn typed_services_are_single_use_and_scoped_to_the_call() -> Result<()> {
    use ankurah_extensions::task::Service;
    use ankurah_stream::SigningKey;
    use uppercase::{FormatInput, FormatOutput};
    const LOOKUP: Service<FormatInput, FormatOutput> = Service::new(3);
    let key = SigningKey::from_bytes(&[7; 32]);
    let mut retained = String::new();
    {
        let saved = &mut retained;
        let mut service = LOOKUP.once(&key, move |args| async move {
            *saved = args.text;
            Ok(FormatOutput { formatted: "ok".into() })
        });
        assert!(matches!(block_on(service.call(1, input("wrong"))), Err(Error::Denied)));
        assert_eq!(output(&block_on(service.call(3, input("accepted")))?), "ok");
        assert!(matches!(block_on(service.call(3, input("again"))), Err(Error::Denied)));
    }
    assert_eq!(retained, "accepted");
    let mut wrong = LOOKUP.once(&key, |_| async { panic!("wrong contract reached handler") });
    let response = ankurah_extensions::wire::encode(&key, (FormatOutput { formatted: "wrong contract".into() },))?;
    assert!(block_on(wrong.call(3, response)).is_err());
    Ok(())
}
