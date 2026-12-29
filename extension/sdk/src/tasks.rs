//! Helpers for a provider mixing immediate decisions and asynchronous work.
pub use crate::runtime::task::{ExtensionContext, GuestTask, Service};
use crate::{
    runtime::{
        guest::{Request, Step},
        wire,
    },
    Configuration, Error, ExtensionResult, Operation,
};
use ankurah::{stream::SigningKey, BaseComponent};

/// Immutable, already encoded binding configuration. The guest decides
/// when to decode and cache it. A new revision always gets a new instance.
#[derive(Clone, Default)]
pub struct BindingBytes(pub Vec<u8>);
impl Configuration for BindingBytes {
    fn encode(&self, _: &SigningKey) -> ExtensionResult<Vec<u8>> { Ok(self.0.clone()) }
    fn decode(bytes: &[u8]) -> ExtensionResult<Self> { Ok(Self(bytes.to_vec())) }
}

#[doc(hidden)]
pub fn immediate<I>(request: Request<'_>, handler: impl FnOnce(I, &[u8]) -> ExtensionResult<I::Output>) -> ExtensionResult<Step>
where I: Operation<Output: BaseComponent> + BaseComponent {
    if request.resume.is_some() {
        return Err(Error::Stale);
    }
    let args = wire::decode(request.input)?.entry_point()?.get::<I>()?;
    let reply = handler(args, request.config)?;
    Ok(Step::Return(wire::encode(&crate::codec_key(), (reply,))?))
}

/// Declare a mixed interface using minted component types. Generates
/// `Operation` implementations, `description()` and `Guest::step` for both
/// native and Wasm. Each input type belongs to one verb. Async handlers are
/// free async functions taking (ExtensionContext, Input). Immediate handlers
/// take (&mut self, Input, &[u8]) with immutable per-binding configuration.
/// See the JWT agent's guest.rs for an executable implementation.
#[macro_export]
macro_rules! guest_interface {
    (
        $guest:ident implements $kind:ident as $instance:ident;
        async ($tasks:ident) {
            $($verb:ident ($args:ident) -> $reply:ident => $function:path; )*
        }
        sync {
            $($now:ident ($input:ident) -> $output:ident => $method:ident; )*
        }
    ) => {
        $(impl $crate::Operation for $args {
            type Kind=$kind;
            type Method=$verb;
            type Output=$reply;
            type Config=();
        })*
        $(impl $crate::Operation for $input {
            type Kind=$kind;
            type Method=$now;
            type Output=$output;
            type Config=$crate::tasks::BindingBytes;
        })*
        /// The methods and complete Stream contracts provided by this implementation.
        pub fn description()->$crate::ExtensionResult<$crate::runtime::Description>{
            Ok($crate::runtime::Description::new($crate::id::<$instance>(),vec![
                $crate::runtime::ExtensionType{
                    id:$crate::id::<$kind>(),
                    verbs:vec![$(<$args as $crate::Operation>::verb()?,)*$(<$input as $crate::Operation>::verb()?,)*],
                }
            ]))
        }
        impl $guest {
            pub fn step(&mut self,request:$crate::runtime::guest::Request<'_>)->$crate::ExtensionResult<$crate::runtime::guest::Step>{
                if request.kind!=$crate::id::<$kind>(){return Err($crate::Error::Incompatible)}
                $(if request.verb==$crate::id::<$verb>(){
                    if !request.config.is_empty(){return Err($crate::Error::Incompatible)}
                    return self.$tasks.respond::<$args,$reply,_>(request,$crate::codec_key(),$function);
                })*
                $(if request.verb==$crate::id::<$now>(){
                    return $crate::tasks::immediate::<$input>(request,|args,config|self.$method(args,config))
                })*
                Err($crate::Error::Incompatible)
            }
        }
    };
}
