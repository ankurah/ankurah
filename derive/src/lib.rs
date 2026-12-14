mod component;
mod property;
mod selection;
#[cfg(feature = "wasm")]
mod tsify;
#[cfg(feature = "wasm")]
mod wasm_signal;
mod wrapper_macros;

use proc_macro::TokenStream;
use quote::quote;
use syn::{parse_macro_input, DeriveInput};

/// Derive a component from a Rust struct.
///
/// By default, `#[derive(Component)]` on `Artist` generates all three types.
/// - The `core` feature adds `ArtistView` and `ArtistMut` for queries and transactions.
///   Use `#[component(no_core)]` to omit them for this component.
/// - The `stream` feature adds `ArtistStreamView` for reading a stream.
///   Use `#[component(no_stream)]` to omit it for this component.
///
/// Every component implements `BaseComponent`, even with both features disabled.
/// Writing a component to a stream requires a mint or explicit component and
/// property IDs. Use `#[component(must_understand)]` to require typed readers
/// to include this component whenever the entity has it.
///
/// Applications import the derive from `ankurah`. For internal crates that use
/// the macro directly, `core_path` and `stream_path` each enable the corresponding
/// views using the supplied path.
///
/// Reference getters recognize `Ref<T>` and `Option<Ref<T>>`, including qualified paths, and return
/// awaitable `ViewRef`s. A stream view requires a stream view for each reference target.
/// Type aliases remain ordinary property values. Use `Ref::get` to follow an aliased reference.
/// Materialization and foreign bindings retain plain reference values.
#[proc_macro_derive(Component, attributes(active_type, ephemeral, component, property))]
pub fn derive_component(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);

    // Parse the model description
    let desc = match component::description::ComponentDescription::parse(&input) {
        Ok(model) => model,
        Err(e) => return e.to_compile_error().into(),
    };

    // Validate schema-affecting attributes early (reserved collection
    // prefix, explicit-id shape) so a bad model
    // yields ONE actionable diagnostic instead of a cascade of downstream
    // trait-bound errors from the other generated impls.
    if let Err(e) = component::schema::validate_schema_attrs(&desc) {
        return e.to_compile_error().into();
    }

    let hygiene_module = quote::format_ident!("__ankurah_derive_impl_{}", to_snake_case(&desc.name().to_string()));
    // A `no_ffi` model generates no binding layer, so it must not pull the
    // bindgen prelude in either: it is declared where the `ankurah` facade
    // that re-exports those dependencies may not even be reachable.
    let no_ffi = desc.no_ffi();
    let wasm_imports = if cfg!(feature = "wasm") && !no_ffi {
        quote! {
            use ::ankurah::derive_deps::wasm_bindgen::prelude::*;
            use ::ankurah::derive_deps::wasm_bindgen_futures;
        }
    } else {
        quote! {}
    };

    // Generate implementations using the modular approach
    let component_impl = component::component::component_impl(&desc);
    let view_impl = component::view::view_impl(&desc);
    let mutable_impl = component::mutable::mutable_impl(&desc);
    let stream_impl = component::stream::stream_impl(&desc);
    #[cfg(feature = "wasm")]
    let wasm_impl = if no_ffi {
        quote! {}
    } else {
        component::wasm::wasm_impl(&input, &desc)
    };
    #[cfg(not(feature = "wasm"))]
    let wasm_impl = quote! {};
    #[cfg(all(feature = "uniffi", not(feature = "wasm")))]
    let uniffi_impl = if no_ffi {
        quote! {}
    } else {
        component::uniffi::uniffi_impl(&desc)
    };
    #[cfg(any(not(feature = "uniffi"), feature = "wasm"))]
    let uniffi_impl = quote! {};

    let visibility = &input.vis;
    let expanded = quote! {
        mod #hygiene_module {
            use super::*;
            #wasm_imports

            #component_impl
            #view_impl
            #mutable_impl
            #stream_impl
            #wasm_impl
            #uniffi_impl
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
pub fn derive_property(input: TokenStream) -> TokenStream { property::derive_property_impl(input) }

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
/// This macro forwards all arguments (except the context) to the `selection!` macro
/// and then calls `fetch` on the context with the resulting predicate.
///
/// # Examples
///
/// **Unquoted form** - The most terse syntax. Supports inlined variable substitution:
/// ```rust,ignore
/// // Expand variables into comparisons of the same name. Equivalent to status = {status}
/// let results = fetch!(ctx, {status}).await?;
/// // Default comparison is equality but you can prefix with >, <, >=, <=, !=
/// let results = fetch!(ctx, {name} AND {>age}).await?;
/// // Equivalent to the above
/// let results = fetch!(ctx, {name} AND age > {age}).await?;
/// // Equivalent to:
/// let results = ctx.fetch(selection!({name} AND {>age})).await?;
/// ```
///
/// **Quoted form** - Required for quoted string literals and positional arguments:
/// ```rust,ignore
/// let results = fetch!(ctx, "status = 'active'").await?;              // Pure literals
/// let results = fetch!(ctx, "status = 'active' AND {name}").await?;   // Mixed: variable + literal
/// let results = fetch!(ctx, "status = 'active' AND {}", name).await?; // Equivalent to the above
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
/// // Equivalent to:
/// let livequery = ctx.query(selection!({name} AND {>age}), callback).await?;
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

/// Generate WASM wrappers for all types marked as "provided" in the backend config
///
/// This macro should be called once per property backend to generate standard wrappers.
/// Example usage in core/src/property/value/lww.rs:
/// ```rust,ignore
/// impl_provided_wrapper_types!("src/property/value/lww.ron");
/// ```
#[proc_macro]
pub fn impl_provided_wrapper_types(input: TokenStream) -> TokenStream {
    let config_filename = parse_macro_input!(input as syn::LitStr);
    let wasm_result = wrapper_macros::impl_provided_wrapper_types_impl(&config_filename.value());
    let uniffi_result = wrapper_macros::impl_provided_wrapper_types_uniffi_impl(&config_filename.value());

    match (wasm_result, uniffi_result) {
        (Ok(wasm_tokens), Ok(uniffi_tokens)) => {
            let combined = quote::quote! {
                #wasm_tokens
                #uniffi_tokens
            };
            combined.into()
        }
        (Err(err), _) | (_, Err(err)) => err.to_compile_error().into(),
    }
}

/// Generate a WASM wrapper for a specific custom type
///
/// This macro generates a wrapper for types not covered by the "provided" set.
/// Example usage:
/// ```rust,ignore
/// impl_wrapper_type!(Complex);  // Generates LWWComplex, YrsStringComplex, etc.
/// ```
#[proc_macro]
pub fn impl_wrapper_type(input: TokenStream) -> TokenStream {
    let custom_type = parse_macro_input!(input as syn::Type);
    let wasm_result = wrapper_macros::impl_wrapper_type_impl(&custom_type);
    let uniffi_result = wrapper_macros::impl_wrapper_type_uniffi_impl(&custom_type);

    match (wasm_result, uniffi_result) {
        (Ok(wasm_tokens), Ok(uniffi_tokens)) => {
            let combined = quote::quote! {
                #wasm_tokens
                #uniffi_tokens
            };
            combined.into()
        }
        (Err(err), _) | (_, Err(err)) => err.to_compile_error().into(),
    }
}
