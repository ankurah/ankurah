//! Typed host clients and guest entry points for three experimental extensions.
#![forbid(unsafe_code)]

use ankurah::{stream::SigningKey, BaseComponent, EntityId};
pub use ankurah_extensions as runtime;
use runtime::{
    guest::{Request, Step},
    wire, Contract, Verb,
};
pub use runtime::{Error, Result as ExtensionResult};

#[cfg(feature = "host")]
pub mod host;

/// The build verifies the event pack. An implicit model name is never an identity.
pub fn id<C: BaseComponent>() -> EntityId { C::descriptor().explicit_id.expect("SDK identity requires a mint") }

pub trait Configuration: Clone {
    fn encode(&self, key: &SigningKey) -> ExtensionResult<Vec<u8>>;
    fn decode(data: &[u8]) -> ExtensionResult<Self>;
}
impl Configuration for () {
    fn encode(&self, _: &SigningKey) -> ExtensionResult<Vec<u8>> { Ok(vec![]) }
    fn decode(data: &[u8]) -> ExtensionResult<Self> {
        if data.is_empty() {
            Ok(())
        } else {
            Err(Error::Incompatible)
        }
    }
}

/// Most messages are single components. Richer APIs can expose Rust collections
/// and map them to a minted envelope carrying its own bounded Stream.
pub trait Message: Sized {
    type Envelope: BaseComponent;
    fn into_envelope(self, key: &SigningKey) -> ExtensionResult<Self::Envelope>;
    fn from_envelope(value: Self::Envelope) -> ExtensionResult<Self>;
}
impl<C: BaseComponent> Message for C {
    type Envelope = Self;
    fn into_envelope(self, _: &SigningKey) -> ExtensionResult<Self> { Ok(self) }
    fn from_envelope(value: Self) -> ExtensionResult<Self> { Ok(value) }
}

fn read<M: Message>(bytes: &[u8]) -> ExtensionResult<M> { M::from_envelope(wire::decode(bytes)?.entry_point()?.get::<M::Envelope>()?) }
fn write<M: Message>(key: &SigningKey, message: M) -> ExtensionResult<Vec<u8>> { wire::encode(key, (message.into_envelope(key)?,)) }

/// The same declaration drives negotiation, type checking and dispatch.
pub trait Operation: Message + Clone {
    type Kind: BaseComponent;
    type Method: BaseComponent;
    type Output: Message;
    type Config: Configuration;
    fn verb() -> ExtensionResult<Verb> {
        Ok(Verb {
            id: id::<Self::Method>(),
            arguments: Contract::of::<Self::Envelope>()?,
            returns: Contract::of::<<Self::Output as Message>::Envelope>()?,
        })
    }
    fn check_input(&self, _: &Self::Config) -> ExtensionResult<()> { Ok(()) }
    fn check_output(&self, _: &Self::Output) -> ExtensionResult<()> { Ok(()) }
}

fn run<I: Operation>(
    request: Request<'_>,
    key: &SigningKey,
    method: impl FnOnce(&I, &I::Config) -> ExtensionResult<I::Output>,
) -> ExtensionResult<Step> {
    let config = I::Config::decode(request.config)?;
    let args = read::<I>(request.input)?;
    args.check_input(&config)?;
    let reply = method(&args, &config)?;
    args.check_output(&reply)?;
    Ok(Step::Return(write(key, reply)?))
}

// One list of methods produces both sides and their runtime description.
// Scope the generated items to their family module, so every family has
// the same describe, dispatch and Client::bind API.
macro_rules! extension_type {
    ($provider:ident, $kind:ident, $config:ty, $(
        $method:ident: $verb:ident ($input:ident) -> $output:ident
        $(, input = $pre:path)? $(, output = $post:path)?;
    )+) => {
        pub trait $provider {
            $(fn $method(&mut self, input: &$input, config: &$config) -> crate::ExtensionResult<$output>;)+
        }
        $(impl crate::Operation for $input {
            type Kind = $kind;
            type Method = $verb;
            type Output = $output;
            type Config = $config;
            $(fn check_input(&self, config: &$config) -> crate::ExtensionResult<()> { $pre(self, config) })?
            $(fn check_output(&self, output: &$output) -> crate::ExtensionResult<()> { $post(self, output) })?
        })+
        pub fn describe(instance: ankurah::EntityId) -> crate::ExtensionResult<crate::runtime::Description> {
            let ty = crate::runtime::ExtensionType {
                id: crate::id::<$kind>(),
                verbs: vec![$(<$input as crate::Operation>::verb()?),+],
            };
            Ok(crate::runtime::Description::new(instance, vec![ty]))
        }
        pub fn dispatch(guest: &mut impl $provider, request: crate::runtime::guest::Request<'_>, key: &ankurah::stream::SigningKey)
            -> crate::ExtensionResult<crate::runtime::guest::Step> {
            if request.kind != crate::id::<$kind>() || request.resume.is_some() {
                return Err(crate::Error::Incompatible);
            }
            $(if request.verb == crate::id::<$verb>() {
                return crate::run::<$input>(request, key, |input, config| guest.$method(input, config));
            })+
            Err(crate::Error::Incompatible)
        }
        #[cfg(feature = "host")]
        pub struct Client<'a> {
            $(pub $method: crate::host::Endpoint<'a, $input>,)+
        }
        #[cfg(feature = "host")]
        impl<'a> Client<'a> {
            /// Bind every method for this type. A failed bind releases earlier bindings.
            /// Each method still needs a separate local grant.
            pub fn bind(registry: &'a crate::runtime::host::Registry, target: &crate::host::Target,
                        key: &'a ankurah::stream::SigningKey, config: &$config) -> crate::ExtensionResult<Self> {
                Ok(Self { $($method: crate::host::Endpoint::bind(registry, target, key, config)?,)+ })
            }
        }
    };
}
pub mod peering;
pub mod policy;
mod records;
pub mod render;
pub mod tasks;

/// Generate a native entry point and the core Wasm exports from the same
/// implementation. The value expression creates a fresh handler per call.
/// The public codec key conveys no publisher identity or host authority.
#[macro_export]
macro_rules! export {
    ($family:ident, $instance:ty, $implementation:expr $(, metadata = $metadata:expr)?) => {
        pub fn description() -> $crate::ExtensionResult<$crate::runtime::Description> {
            let description = $crate::$family::describe($crate::id::<$instance>())?;
            $(let description = $metadata.attach(description, &$crate::codec_key())?;)?
            Ok(description)
        }
        pub fn handle(request: $crate::runtime::guest::Request<'_>) -> $crate::ExtensionResult<$crate::runtime::guest::Step> {
            $crate::$family::dispatch(&mut $implementation, request, &$crate::codec_key())
        }
        $crate::runtime::export_guest!(super::handle);
    };
}

#[doc(hidden)]
pub fn codec_key() -> SigningKey { SigningKey::from_bytes(&[1; 32]) }
