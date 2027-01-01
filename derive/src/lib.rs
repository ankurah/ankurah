mod component;
mod property;
mod selection;
#[cfg(feature = "wasm")]
mod tsify;
#[cfg(feature = "wasm")]
mod wasm_signal;
#[cfg(any(feature = "wasm", feature = "uniffi"))]
mod wrapper_macros;

use proc_macro::TokenStream;
use quote::quote;
use syn::{parse_macro_input, DeriveInput};

/// Load a constant entity ID from a single creation event in a source-relative
/// `.evpack` file. The event must match its header. No component or catalog entry
/// is created.
#[proc_macro]
pub fn minted_id(input: TokenStream) -> TokenStream {
    let file = parse_macro_input!(input as syn::LitStr);
    component::mint::minted_id(&file).unwrap_or_else(|error| syn::Error::new(file.span(), error).into_compile_error()).into()
}

/// Guard an async operation with the node's lifecycle. Use `#[cancel_on_halt]`
/// on Node methods or `#[cancel_on_halt(node)]` for an explicit node argument.
#[cfg(feature = "core")]
#[doc(hidden)]
#[proc_macro_attribute]
pub fn cancel_on_halt(args: TokenStream, item: TokenStream) -> TokenStream {
    let node: syn::Expr = if args.is_empty() { syn::parse_quote!(self) } else { parse_macro_input!(args as syn::Expr) };
    let syn::ItemFn { attrs, vis, sig, block } = parse_macro_input!(item as syn::ItemFn);
    if sig.asyncness.is_none() {
        return syn::Error::new_spanned(sig.fn_token, "cancel_on_halt requires an async function").to_compile_error().into();
    }
    quote! {
        #(#attrs)* #vis #sig {
            (#node).lifecycle.cancel_on_halt(async #block).await
        }
    }
    .into()
}

#[doc = include_str!("component/derive.md")]
#[proc_macro_derive(Component, attributes(active_type, ephemeral, component, property))]
pub fn derive_component(input: TokenStream) -> TokenStream { expand_component(input, None) }

// Cargo unifies proc-macro features across consumers. The facade re-exports
// the derive that matches its own runtimes, even when other crates use more.
#[derive(Clone, Copy)]
struct Features {
    core: bool,
    stream: bool,
    ffi: bool,
}

// Each entry point calls the same generator with the facade's features.
macro_rules! facade_derive {
    ($name:ident, $function:ident, $features:expr) => {
        #[doc(hidden)]
        #[doc = include_str!("component/derive.md")]
        #[proc_macro_derive($name, attributes(active_type, ephemeral, component, property))]
        pub fn $function(input: TokenStream) -> TokenStream { expand_component(input, Some($features)) }
    };
}

facade_derive!(__BaseComponent, derive_base, Features { core: false, stream: false, ffi: false });
#[cfg(feature = "core")]
facade_derive!(__CoreComponent, derive_core, Features { core: true, stream: false, ffi: false });
#[cfg(feature = "stream")]
facade_derive!(__StreamComponent, derive_stream, Features { core: false, stream: true, ffi: false });
#[cfg(all(feature = "core", feature = "stream"))]
facade_derive!(__CoreStreamComponent, derive_both, Features { core: true, stream: true, ffi: false });
#[cfg(all(feature = "core", any(feature = "wasm", feature = "uniffi")))]
facade_derive!(__CoreComponentWithBindings, derive_core_ffi, Features { core: true, stream: false, ffi: true });
#[cfg(all(feature = "core", feature = "stream", any(feature = "wasm", feature = "uniffi")))]
facade_derive!(__CoreStreamComponentWithBindings, derive_both_ffi, Features { core: true, stream: true, ffi: true });

fn expand_component(input: TokenStream, facade: Option<Features>) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);

    // Parse the model description
    let desc =
        match component::description::ComponentDescription::parse(&input, facade, proc_macro::Span::call_site().local_file().as_deref()) {
            Ok(model) => model,
            Err(e) => return e.to_compile_error().into(),
        };

    // Report schema errors before generating the views and accessors.
    let mut implementations = match component::schema::schema_impl(&desc) {
        Ok(schema) => schema,
        Err(e) => return e.to_compile_error().into(),
    };

    let hygiene_module = quote::format_ident!("__ankurah_derive_impl_{}", to_snake_case(&desc.name().to_string()));
    implementations.extend(component::component::component_impl(&desc));
    if let Some(core) = desc.core_path() {
        implementations.extend(component::view::view_impl(&desc, core));
        implementations.extend(component::mutable::mutable_impl(&desc, core));
    }
    #[cfg(feature = "stream")]
    if let Some(stream) = desc.stream_path() {
        implementations.extend(component::stream::stream_impl(&desc, stream));
    }

    if !desc.no_ffi() {
        #[cfg(feature = "wasm")]
        {
            implementations.extend(quote! {
                use ::ankurah::derive_deps::wasm_bindgen::prelude::*;
                use ::ankurah::derive_deps::wasm_bindgen_futures;
            });
            implementations.extend(component::wasm::wasm_impl(&input, &desc));
        }
        #[cfg(all(feature = "uniffi", not(feature = "wasm")))]
        implementations.extend(component::uniffi::uniffi_impl(&desc));
    }

    let visibility = &input.vis;
    // A named-field struct leaves its value name free. Give the marker the
    // struct's visibility so one import brings both into scope.
    let marker = desc.core_path().filter(|_| !desc.no_marker()).map(|core| {
        let name = desc.name();
        let doc = format!("Use `{name}` as a component argument in `MEMBEROF` predicates.\n\nSee also [`struct@{name}`].");
        quote! {
            #[doc = #doc]
            #[allow(non_upper_case_globals, dead_code)]
            #visibility const #name: #core::ankql::ast::ComponentType<#name> =
                #core::ankql::ast::ComponentType(::core::marker::PhantomData);
        }
    });
    let expanded = quote! {
        #marker
        mod #hygiene_module {
            use super::*;
            #implementations
        }
        #visibility use #hygiene_module::*;
    };

    expanded.into()
}

/// Convert a PascalCase identifier to snake_case
fn to_snake_case(ident: &str) -> String {
    ident
        .chars()
        .enumerate()
        .flat_map(|(i, c)| {
            if c.is_uppercase() && i > 0 {
                vec!['_', c.to_lowercase().next().unwrap()]
            } else {
                vec![c.to_lowercase().next().unwrap()]
            }
        })
        .collect()
}

#[cfg(feature = "wasm")]
#[proc_macro_derive(WasmSignal)]
pub fn derive_wasm_signal(input: TokenStream) -> TokenStream { wasm_signal::derive_wasm_signal_impl(input) }

/// Derive a JSON string property from a Serde type.
///
/// Use `#[property(no_ffi)]` to omit foreign binding wrappers.
#[proc_macro_derive(Property, attributes(property))]
pub fn derive_property(input: TokenStream) -> TokenStream {
    property::derive_property_impl(input, cfg!(all(feature = "core", feature = "wasm")))
}

/// Derive a JSON string property from a Serde type.
#[doc(hidden)]
#[proc_macro_derive(__PlainProperty, attributes(property))]
pub fn derive_plain_property(input: TokenStream) -> TokenStream { property::derive_property_impl(input, false) }

/// Generate a predicate at compile time
///
/// This macro supports both quoted and unquoted syntax for building predicates at compile time.
/// Variable values are captured from the local scope and embedded into the generated predicate.
///
/// # Examples
///
/// **Unquoted form** - The most terse syntax. Supports inlined variable substitution:
/// ```rust,ignore
/// // Expand variables into comparisons of the same name. Equivalent to status = {status}
/// let result = selection!({status});
/// // Default comparison is equality but you can prefix with >, <, >=, <=, !=
/// let result = selection!({name} AND {>age});
/// // Equivalent to the above
/// let result = selection!({name} AND age > {age});
/// // Use a derived component or its ID as a membership argument.
/// let result = selection!(memberof({Playable}) ORDER BY name);
/// let playable_id = ctx.resolve_model_id::<Playable>().await?;
/// let result = selection!(memberof({playable_id}) ORDER BY name);
/// ```
///
/// **Quoted form** - Required for quoted string literals and positional arguments:
/// ```rust,ignore
/// let result = selection!("status = 'active'");              // Pure literals
/// let result = selection!("status = 'active' AND {name}");   // Mixed: variable + literal
/// let result = selection!("status = 'active' AND {}", name); // Equivalent to the above
/// ```
#[proc_macro]
pub fn selection(input: TokenStream) -> TokenStream { selection::selection_macro(input) }

/// Convenience macro for fetch operations with predicate syntax.
///
/// This macro uses the same syntax as `selection!` and infers the requested views
/// from the result type. To choose the projection explicitly, use `ctx.fetch::<User>(selection!(...))`.
///
/// # Examples
///
/// **Unquoted form** - The most terse syntax. Supports inlined variable substitution:
/// ```rust,ignore
/// // Expand variables into comparisons of the same name. Equivalent to status = {status}
/// let results: Vec<UserView> = fetch!(ctx, {status}).await?;
/// // Default comparison is equality but you can prefix with >, <, >=, <=, !=
/// let results: Vec<UserView> = fetch!(ctx, {name} AND {>age}).await?;
/// // Equivalent to the above
/// let results: Vec<UserView> = fetch!(ctx, {name} AND age > {age}).await?;
/// // Equivalent to:
/// let results = ctx.fetch::<User>(selection!({name} AND {>age})).await?;
/// ```
///
/// **Quoted form** - Required for quoted string literals and positional arguments:
/// ```rust,ignore
/// let results: Vec<UserView> = fetch!(ctx, "status = 'active'").await?;              // Pure literals
/// let results: Vec<UserView> = fetch!(ctx, "status = 'active' AND {name}").await?;   // Mixed: variable + literal
/// let results: Vec<UserView> = fetch!(ctx, "status = 'active' AND {}", name).await?; // Equivalent to the above
/// ```
///
/// See [`ankurah_derive::selection!`] documentation for complete syntax details.
#[proc_macro]
pub fn fetch(input: TokenStream) -> TokenStream { selection::fetch_macro(input) }

/// Convenience macro for subscribe operations with predicate syntax.
///
/// This macro forwards all arguments (except the context and callback) to the `selection!` macro
/// and then calls `subscribe` on the context with the resulting predicate and callback,
/// returning a subscription handle.
///
/// # Examples
///
/// **Unquoted form** - The most terse syntax. Supports inlined variable substitution:
/// ```rust,ignore
/// // Expand variables into comparisons of the same name. Equivalent to status = {status}
/// let handle = livequery!(ctx, callback, {status}).await?;
/// // Default comparison is equality but you can prefix with >, <, >=, <=, !=
/// let handle = livequery!(ctx, callback, {name} AND {>age}).await?;
/// // Equivalent to the above
/// let handle = livequery!(ctx, callback, {name} AND age > {age}).await?;
/// // To subscribe to a query directly:
/// let handle = ctx.query::<User>(selection!({name} AND {>age}))?.subscribe(callback);
/// ```
///
/// **Quoted form** - Required for quoted string literals and positional arguments:
/// ```rust,ignore
/// let handle = livequery!(ctx, callback, "status = 'active'").await?;              // Pure literals
/// let handle = livequery!(ctx, callback, "status = 'active' AND {name}").await?;   // Mixed: variable + literal
/// let handle = livequery!(ctx, callback, "status = 'active' AND {}", name).await?; // Equivalent to the above
/// ```
///
/// See [`ankurah_derive::selection!`] documentation for complete syntax details.
#[proc_macro]
pub fn livequery(input: TokenStream) -> TokenStream { selection::subscribe_macro(input) }

/// Generate the active binding's wrappers for the backend's built-in types.
#[cfg(any(feature = "wasm", feature = "uniffi"))]
#[proc_macro]
pub fn impl_provided_wrapper_types(input: TokenStream) -> TokenStream {
    let config_filename = parse_macro_input!(input as syn::LitStr);
    wrapper_macros::provided(&config_filename.value()).unwrap_or_else(syn::Error::into_compile_error).into()
}

/// Generate the active binding's wrappers for a custom property type.
#[cfg(any(feature = "wasm", feature = "uniffi"))]
#[proc_macro]
pub fn impl_wrapper_type(input: TokenStream) -> TokenStream {
    let custom_type = parse_macro_input!(input as syn::Type);
    wrapper_macros::custom(&custom_type).unwrap_or_else(syn::Error::into_compile_error).into()
}
