#![allow(dead_code)]
use ankurah_core_types::{
    BaseComponent, ComponentId, ComponentStructDescriptor, EntityId, PerEpochOnceCell, Property, PropertyError, PropertyId, PropertyReader,
    PropertyWriter, Ref, StructProperty,
};
use ankurah_stream::SigningKey;
use futures::io::{AsyncRead, AsyncWrite};
use std::{
    io,
    pin::Pin,
    sync::{Arc, Mutex, OnceLock},
    task::{Context, Poll},
};

pub fn id(byte: u8) -> EntityId { EntityId::from_bytes([byte; 32]) }
pub fn key(byte: u8) -> SigningKey { SigningKey::from_bytes(&[byte; 32]) }
pub fn descriptor(
    name: &'static str,
    component: u8,
    property: u8,
    value_type: &'static str,
    must_understand: bool,
    optional: bool,
) -> ComponentStructDescriptor {
    ComponentStructDescriptor {
        resolved: PerEpochOnceCell::Pinned(ComponentId::EntityId(id(component))),
        label: name,
        name,
        system: None,
        explicit_id: Some(id(component)),
        minted: None,
        imported: PerEpochOnceCell::per_epoch(),
        build_id: [0; 16],
        must_understand,
        properties: Box::leak(
            vec![StructProperty {
                resolved: PerEpochOnceCell::Pinned(PropertyId::EntityId(id(property))),
                backend: "lww",
                component_label: name,
                field: "value",
                name: "value",
                renamed_from: None,
                value_type,
                optional,
                explicit_id: Some(id(property)),
                build_id: [0; 16],
            }]
            .into_boxed_slice(),
        ),
    }
}
macro_rules! fixture {
    ($name:ident, $ty:ty, $component:literal, $property:literal, $value_type:literal, $required:literal, $optional:literal) => {
        #[derive(Debug, PartialEq)]
        pub struct $name(pub $ty);
        impl BaseComponent for $name {
            fn descriptor() -> &'static ComponentStructDescriptor {
                static DESCRIPTOR: OnceLock<ComponentStructDescriptor> = OnceLock::new();
                DESCRIPTOR.get_or_init(|| descriptor(stringify!($name), $component, $property, $value_type, $required, $optional))
            }
            fn write_properties(&self, writer: &mut dyn PropertyWriter) -> Result<(), PropertyError> {
                writer.write(&Self::descriptor().properties[0], self.0.into_value()?)
            }
            fn read_properties(reader: &dyn PropertyReader) -> Result<Self, PropertyError> {
                Ok(Self(<$ty>::from_value(reader.read(&Self::descriptor().properties[0])?)?))
            }
        }
    };
}
fixture!(Text, String, 1, 21, "string", false, false);
fixture!(Label, String, 2, 21, "string", false, false);
fixture!(Flag, bool, 3, 22, "bool", true, false);
fixture!(Link, Ref<Text>, 4, 23, "entityid", false, false);
fixture!(OptionalLink, Option<Ref<Text>>, 5, 24, "entityid", false, true);
fixture!(Blob, Vec<u8>, 6, 25, "binary", false, false);
fixture!(Float, f64, 7, 26, "f64", false, false);
fixture!(OtherFloat, f64, 8, 26, "f64", false, false);
fixture!(Durable, EntityId, 9, 23, "entityid", false, false);

#[derive(Default, Debug)]
pub struct Probe {
    pub bytes: Vec<u8>,
    pub chunk: usize,
    pub fail_after: Option<usize>,
    pub pending_after: Option<usize>,
    pub fail_flush: bool,
    pub pending_flush: bool,
    pub flushes: usize,
    pub closes: usize,
    pub drops: usize,
}
#[derive(Clone, Debug)]
pub struct Sink(pub Arc<Mutex<Probe>>);
impl Sink {
    pub fn new() -> Self { Self(Arc::new(Mutex::new(Probe::default()))) }
}
impl Drop for Sink {
    fn drop(&mut self) { self.0.lock().unwrap().drops += 1; }
}
impl AsyncWrite for Sink {
    fn poll_write(self: Pin<&mut Self>, _: &mut Context<'_>, bytes: &[u8]) -> Poll<io::Result<usize>> {
        let mut p = self.0.lock().unwrap();
        if p.fail_after.is_some_and(|limit| p.bytes.len() >= limit) {
            return Poll::Ready(Err(io::Error::other("write refused")));
        }
        if p.pending_after.is_some_and(|limit| p.bytes.len() >= limit) {
            return Poll::Pending;
        }
        let mut n = if p.chunk == 0 { bytes.len() } else { p.chunk.min(bytes.len()) };
        for limit in [p.fail_after, p.pending_after].into_iter().flatten() {
            n = n.min(limit - p.bytes.len());
        }
        p.bytes.extend_from_slice(&bytes[..n]);
        Poll::Ready(Ok(n))
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut p = self.0.lock().unwrap();
        if p.pending_flush {
            return Poll::Pending;
        }
        p.flushes += 1;
        Poll::Ready(if p.fail_flush { Err(io::Error::other("flush refused")) } else { Ok(()) })
    }
    fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.0.lock().unwrap().closes += 1;
        Poll::Ready(Ok(()))
    }
}
pub struct Source {
    pub bytes: Vec<u8>,
    pub at: usize,
    pub chunk: usize,
    pub pending_after: Option<usize>,
}
impl Source {
    pub fn new(bytes: Vec<u8>) -> Self { Self { bytes, at: 0, chunk: 3, pending_after: None } }
}
impl AsyncRead for Source {
    fn poll_read(mut self: Pin<&mut Self>, _: &mut Context<'_>, out: &mut [u8]) -> Poll<io::Result<usize>> {
        if self.pending_after.is_some_and(|limit| self.at >= limit) {
            self.pending_after = None;
            return Poll::Pending;
        }
        let mut n = out.len().min(self.chunk).min(self.bytes.len() - self.at);
        if let Some(limit) = self.pending_after {
            n = n.min(limit - self.at);
        }
        out[..n].copy_from_slice(&self.bytes[self.at..self.at + n]);
        self.at += n;
        Poll::Ready(Ok(n))
    }
}
pub fn poll<F: std::future::Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(futures::task::noop_waker_ref()))
}
pub fn frames(bytes: &[u8]) -> Vec<std::ops::Range<usize>> {
    let mut at = 8;
    let mut out = Vec::new();
    while at < bytes.len() {
        let n = u32::from_be_bytes(bytes[at + 1..at + 5].try_into().unwrap()) as usize;
        out.push(at..at + 5 + n);
        at += 5 + n;
    }
    out
}
