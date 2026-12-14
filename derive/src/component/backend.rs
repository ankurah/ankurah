//! Active property types and their Wasm and UniFFI wrappers.
//!
//! Active types (LWW, Yrs, etc.) need WASM wrappers because wasm-bindgen doesn't support
//! generics. This module handles:
//! - Wrapper struct generation (e.g., `LWWString`, `Connection_LWWRefSession`)
//! - Method generation with proper TypeScript types
//! - `Ref<T>` → `TRef` conversion for type-safe entity references

#[cfg(any(feature = "wasm", feature = "uniffi", test))]
use proc_macro2::TokenStream;
#[cfg(any(feature = "wasm", feature = "uniffi", test))]
use quote::format_ident;
use quote::quote;
#[cfg(feature = "wasm")]
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
#[cfg(any(feature = "wasm", feature = "uniffi"))]
use syn::Type;

// --- Type string helpers for Ref<T> handling in WASM wrappers ---

/// Rewrite `Ref<Component>` to its associated WASM reference wrapper.
#[cfg(feature = "wasm")]
fn convert_ref_to_wrapper(type_str: &str) -> String {
    Regex::new(r"Ref<(\w+)>")
        .unwrap()
        .replace_all(type_str, |caps: &regex::Captures| format!("<{} as ::ankurah::component::wasm::WasmComponent>::RefWrapper", &caps[1]))
        .to_string()
}

/// Check for `Option<Ref<T>>` pattern.
#[cfg(feature = "wasm")]
fn has_option_ref(type_str: &str) -> bool { Regex::new(r"Option<\s*Ref<\w+>").unwrap().is_match(type_str) }

/// Check for bare `Ref<T>` (not wrapped in Option).
#[cfg(feature = "wasm")]
fn has_bare_ref(type_str: &str) -> bool { type_str.contains("Ref<") && !has_option_ref(type_str) }

/// Extract model name from `Ref<Component>` (e.g., `"Ref<User>"` → `Some("User")`).
#[cfg(feature = "wasm")]
fn extract_ref_component_name(type_str: &str) -> Option<String> {
    Regex::new(r"Ref<(\w+)>").unwrap().captures(type_str).map(|caps| caps[1].to_string())
}

/// Backend configuration for code generation
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackendConfig {
    pub backend_name: String,
    pub namespace: String,
    pub provided_wrapper_types: Vec<String>,
    /// Optional separate list for UniFFI-compatible types. If None, uses provided_wrapper_types.
    #[serde(default)]
    pub uniffi_provided_wrapper_types: Option<Vec<String>>,
    pub values: Vec<ValueConfig>,
}

#[cfg(any(feature = "wasm", feature = "uniffi", test))]
impl BackendConfig {
    pub fn provided_types(&self) -> &[String] {
        #[cfg(all(feature = "uniffi", not(feature = "wasm")))]
        if let Some(types) = &self.uniffi_provided_wrapper_types {
            return types;
        }
        &self.provided_wrapper_types
    }
}

/// Configuration for a specific value type within a backend
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValueConfig {
    pub type_pattern: String,
    pub fully_qualified_type: String,
    pub accepts: String,
    pub generic_params: Vec<String>,
    pub materialized_pattern: String,
    pub methods: Vec<Method>,
}

/// Method configuration for code generation
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Method {
    pub name: String,
    pub args: Vec<(String, String)>, // (name, type)
    pub return_type: String,
    #[serde(default = "default_true")]
    pub wasm: bool,
    #[serde(default = "default_true")]
    pub uniffi: bool,
}

fn default_true() -> bool { true }

/// Describes how to generate wrappers for a specific active field type
pub struct ActiveTypeDesc {
    pub(crate) backend_config: BackendConfig,
    pub(crate) value_config: ValueConfig,               // The specific ValueConfig that matched
    pub(crate) concrete_types: HashMap<String, String>, // {T} -> Complex, etc.
}

impl ActiveTypeDesc {
    /// Create an ActiveTypeDesc from config, value config, and concrete types
    pub fn new(backend_config: BackendConfig, value_config: ValueConfig, concrete_types: HashMap<String, String>) -> Self {
        Self { backend_config, value_config, concrete_types }
    }
}

#[cfg(any(feature = "wasm", feature = "uniffi", test))]
impl ActiveTypeDesc {
    /// Get the wrapper type name for the active bindings.
    pub fn wrapper_type_name(&self) -> String {
        let mut pattern = self.value_config.materialized_pattern.clone();

        // Substitute all generic parameters with their concrete types
        for param in &self.value_config.generic_params {
            if let Some(concrete_type) = self.concrete_types.get(param) {
                let placeholder = format!("{{{}}}", param);
                // Strip non-alphanumeric characters from each concrete type
                let sanitized_type: String = concrete_type.chars().filter(|c| c.is_alphanumeric()).collect();
                pattern = pattern.replace(&placeholder, &sanitized_type);
            }
        }

        pattern
    }

    /// Get a model-scoped wrapper type name for WASM bindings.
    /// This includes the model name to avoid collisions when multiple models use
    /// the same custom type (e.g., Ref<Artist> in both Album and Track).
    /// Format: {ComponentName}_{BaseWrapperName} e.g., "Album_LWWRefArtist"
    pub fn wrapper_type_name_for_component(&self, model_name: &str) -> String { format!("{}_{}", model_name, self.wrapper_type_name()) }

    pub fn is_provided_type(&self) -> bool { self.concrete_types.values().any(|ty| self.backend_config.provided_types().contains(ty)) }

    /// Core supplies built-in wrappers. Custom wrappers live beside the generated mutable.
    pub fn wrapper_type(&self, core: &syn::Path, model: &str) -> TokenStream {
        if self.is_provided_type() {
            let namespace: syn::Path = syn::parse_str(&self.backend_config.namespace).expect("invalid backend namespace");
            let name = format_ident!("{}", self.wrapper_type_name());
            quote!(#core::#namespace::#name)
        } else {
            let name = format_ident!("{}", self.wrapper_type_name_for_component(model));
            quote!(#name)
        }
    }
}

impl ActiveTypeDesc {
    /// Resolve the configured backend relative to the selected Core crate.
    pub fn rust_type(&self, core: &syn::Path) -> syn::Result<syn::Type> {
        syn::parse_str(&self.substitute(&self.value_config.fully_qualified_type, &quote!(#core).to_string()))
    }

    /// WASM methods for this active type wrapper.
    ///
    /// - `get()` → Projected value (e.g., `SessionRef` for `LWW<Ref<Session>>`)
    /// - `set(value)` → Accepts `TRef | TView` through the same conversion as create
    ///
    /// Returns `(methods, ts_override)` - ts_override provides union type for set().
    #[cfg(feature = "wasm")]
    fn wasm_methods(&self, core: &str) -> (Vec<TokenStream>, Option<String>) {
        let value_config = &self.backend_config.values[0];

        let mut ts_set_override: Option<String> = None;

        let methods = value_config
            .methods
            .iter()
            .filter(|method| method.wasm)
            .map(|method| {
                let method_name = format_ident!("{}", method.name);

                // Check if any arg is a Ref<T> type for set method
                let ref_model_for_set: Option<String> = if method.name == "set" {
                    method.args.iter().find_map(|(_, arg_type)| {
                        let substituted = self.substitute(arg_type, core);
                        if has_bare_ref(&substituted) {
                            extract_ref_component_name(&substituted)
                        } else {
                            None
                        }
                    })
                } else {
                    None
                };

                // Share reference conversion with the generated create method.
                if let Some(ref model_name) = ref_model_for_set {
                    let model_ident = format_ident!("{}", model_name);
                    ts_set_override = Some(format!("{}Ref | {}View | string", model_name, model_name));

                    return quote! {
                        #[wasm_bindgen(skip_typescript)]
                        pub fn set(&self, value: JsValue) -> Result<(), JsValue> {
                            let target = ::ankurah::core::component::js_ref_target(&value)?;
                            let r = ::ankurah::property::Ref::<#model_ident>::from_target(target);
                            self.0.set(&r).map_err(|e| JsValue::from(e.to_string()))
                        }
                    };
                }

                // Regular method handling
                let args: Vec<TokenStream> = method
                    .args
                    .iter()
                    .map(|(arg_name, arg_type)| {
                        let arg_name = format_ident!("{}", arg_name);
                        let substituted = self.substitute(arg_type, core);
                        let arg_type_str = convert_ref_to_wrapper(&substituted);
                        let arg_type: Type = syn::parse_str(&arg_type_str).expect("Failed to parse arg type");
                        quote! { #arg_name: #arg_type }
                    })
                    .collect();

                let original_return_type_str = self.substitute(&method.return_type, core);
                let return_has_ref = original_return_type_str.contains("Ref<");
                let return_has_option_ref = has_option_ref(&original_return_type_str);
                let return_type_str = convert_ref_to_wrapper(&original_return_type_str);

                let arg_names: Vec<syn::Ident> = method.args.iter().map(|(name, _)| format_ident!("{}", name)).collect();
                let converted_args: Vec<TokenStream> = method
                    .args
                    .iter()
                    .zip(arg_names.iter())
                    .map(|((_, arg_type), arg_name)| {
                        let substituted = self.substitute(arg_type, core);
                        let is_ref_arg = has_bare_ref(&substituted);
                        let is_option_ref_arg = has_option_ref(&substituted);
                        if arg_type == "{T}" && method.name == "set" {
                            if is_option_ref_arg {
                                quote! { &#arg_name.map(Into::into) }
                            } else if is_ref_arg {
                                quote! { &(#arg_name.into()) }
                            } else {
                                quote! { &#arg_name }
                            }
                        } else if is_option_ref_arg {
                            quote! { #arg_name.map(Into::into) }
                        } else if is_ref_arg {
                            quote! { #arg_name.into() }
                        } else {
                            quote! { #arg_name }
                        }
                    })
                    .collect();

                let (wasm_return_type_str, method_call) = if return_type_str.starts_with("Result<") {
                    let inner = return_type_str.strip_prefix("Result<").unwrap().strip_suffix(">").unwrap();
                    let ok_type = inner.split(", ").next().unwrap();
                    let call = if return_has_option_ref {
                        quote! { self.0.#method_name(#(#converted_args),*).map(|opt| opt.map(Into::into)).map_err(|e| ::wasm_bindgen::JsValue::from(e.to_string())) }
                    } else if return_has_ref {
                        quote! { self.0.#method_name(#(#converted_args),*).map(Into::into).map_err(|e| ::wasm_bindgen::JsValue::from(e.to_string())) }
                    } else {
                        quote! { self.0.#method_name(#(#converted_args),*).map_err(|e| ::wasm_bindgen::JsValue::from(e.to_string())) }
                    };
                    (format!("Result<{}, ::wasm_bindgen::JsValue>", ok_type), call)
                } else if return_has_option_ref {
                    (return_type_str.clone(), quote! { self.0.#method_name(#(#converted_args),*).map(Into::into) })
                } else if return_has_ref {
                    (return_type_str.clone(), quote! { self.0.#method_name(#(#converted_args),*).into() })
                } else {
                    (return_type_str.clone(), quote! { self.0.#method_name(#(#converted_args),*) })
                };

                let wasm_return_type: Type = syn::parse_str(&wasm_return_type_str).expect("Failed to parse return type");
                quote! {
                    pub fn #method_name(&self, #(#args),*) -> #wasm_return_type {
                        #method_call
                    }
                }
            })
            .collect();

        (methods, ts_set_override)
    }

    /// Generate WASM wrapper struct and impl block.
    /// Called when ankurah-derive is compiled with the `wasm` feature.
    #[cfg(feature = "wasm")]
    pub fn wrapper(&self, core: &syn::Path, model_scope: Option<&str>) -> TokenStream {
        let wrapper_name_str = match model_scope {
            Some(model) => self.wrapper_type_name_for_component(model),
            None => self.wrapper_type_name(),
        };
        let wrapper_name = format_ident!("{}", wrapper_name_str);
        let original_type: Type = self.rust_type(core).expect("Failed to parse original type");

        let (wasm_methods, ts_set_override) = self.wasm_methods(&quote!(#core).to_string());

        let ts_custom_section = if let Some(ref union_type) = ts_set_override {
            let ts_decl = format!("interface {} {{ set(value: {}): void; }}", wrapper_name_str, union_type);
            quote! {
                #[wasm_bindgen(typescript_custom_section)]
                const _: &'static str = #ts_decl;
            }
        } else {
            quote! {}
        };

        quote! {
            #[wasm_bindgen]
            pub struct #wrapper_name(
                #[wasm_bindgen(skip)]
                pub #original_type
            );

            #[wasm_bindgen]
            impl #wrapper_name {
                #(#wasm_methods)*
            }

            #ts_custom_section
        }
    }

    /// Generate UniFFI wrapper struct and impl block.
    /// Called when ankurah-derive is compiled with the `uniffi` feature (and wasm is not enabled).
    #[cfg(all(feature = "uniffi", not(feature = "wasm")))]
    pub fn wrapper(&self, core: &syn::Path, model_scope: Option<&str>) -> TokenStream {
        let wrapper_name_str = match model_scope {
            Some(model) => self.wrapper_type_name_for_component(model),
            None => self.wrapper_type_name(),
        };
        let wrapper_name = format_ident!("{}", wrapper_name_str);
        let original_type: Type = self.rust_type(core).expect("Failed to parse original type");

        let uniffi_methods = self.uniffi_methods(&quote!(#core).to_string());

        quote! {
            #[derive(::uniffi::Object)]
            pub struct #wrapper_name(pub #original_type);

            #[::uniffi::export]
            impl #wrapper_name {
                #(#uniffi_methods)*
            }
        }
    }

    /// UniFFI methods - generates methods with PropertyAccessError for error handling.
    /// PropertyAccessError has #[uniffi(flat_error)] so it serializes via ToString.
    /// Ids (EntityId, NodeId or Ref<T>, optional or not) cross as the objects `IdBinding` describes,
    /// as in the Input record.
    #[cfg(all(feature = "uniffi", not(feature = "wasm")))]
    fn uniffi_methods(&self, core: &str) -> Vec<TokenStream> {
        use super::uniffi::IdBinding;

        self.value_config.methods.iter().filter(|method| method.uniffi).map(|method| {
            let method_name = format_ident!("{}", method.name);

            // Special case: set with an entity id, optional or not, which arrives as its object
            if method.name == "set" {
                let id_arg = method.args.iter().find_map(|(_, arg_type)| {
                    let arg_type: Type = syn::parse_str(&self.substitute(arg_type, core)).expect("Failed to parse arg type");
                    IdBinding::of(&arg_type).map(|id| (arg_type, id))
                });
                if let Some((value_type, id)) = id_arg {
                    let carried_type = id.carried_type();
                    let value = id.to_component(quote! { value });
                    return quote! {
                        pub fn set(&self, value: #carried_type) -> Result<(), ::ankurah::property::PropertyAccessError> {
                            let value: #value_type = #value;
                            self.0.set(&value)
                        }
                    };
                }
            }

            // Build args (&str -> String for FFI)
            let args: Vec<TokenStream> = method.args.iter().map(|(arg_name, arg_type)| {
                let arg_name = format_ident!("{}", arg_name);
                let substituted = self.substitute(arg_type, core);
                let arg_type_str = if substituted == "&str" { "String".to_string() } else { substituted };
                let arg_type: Type = syn::parse_str(&arg_type_str).expect("Failed to parse arg type");
                quote! { #arg_name: #arg_type }
            }).collect();

            let return_type_str = self.substitute(&method.return_type, core);
            let arg_names: Vec<syn::Ident> = method.args.iter().map(|(name, _)| format_ident!("{}", name)).collect();

            let converted_args: Vec<TokenStream> = method.args.iter().zip(arg_names.iter()).map(|((_, arg_type), arg_name)| {
                let substituted = self.substitute(arg_type, core);
                if substituted == "&str" || (arg_type == "{T}" && method.name == "set") { quote! { &#arg_name } } else { quote! { #arg_name } }
            }).collect();

            if return_type_str.starts_with("Result<") {
                let inner = return_type_str.strip_prefix("Result<").unwrap().strip_suffix(">").unwrap();
                let ok_type_str = inner.split(", ").next().unwrap();
                let ok_type: Type = syn::parse_str(ok_type_str).expect("Failed to parse ok type");
                // Parse and use the original error type from the method signature
                let err_type_str = inner.split(", ").nth(1).unwrap_or("::ankurah::property::PropertyAccessError");
                let err_type: Type = syn::parse_str(err_type_str).expect("Failed to parse error type");
                if let Some(id) = IdBinding::of(&ok_type) {
                    let carried_type = id.carried_type();
                    let carried = id.to_carried(quote! { value });
                    quote! { pub fn #method_name(&self, #(#args),*) -> Result<#carried_type, #err_type> { self.0.#method_name(#(#converted_args),*).map(|value| #carried) } }
                } else {
                    quote! { pub fn #method_name(&self, #(#args),*) -> Result<#ok_type, #err_type> { self.0.#method_name(#(#converted_args),*) } }
                }
            } else {
                let return_type: Type = syn::parse_str(&return_type_str).expect("Failed to parse return type");
                if let Some(id) = IdBinding::of(&return_type) {
                    let carried_type = id.carried_type();
                    let carried = id.to_carried(quote! { self.0.#method_name(#(#converted_args),*) });
                    quote! { pub fn #method_name(&self, #(#args),*) -> #carried_type { #carried } }
                } else {
                    quote! { pub fn #method_name(&self, #(#args),*) -> #return_type { self.0.#method_name(#(#converted_args),*) } }
                }
            }
        }).collect()
    }

    fn substitute(&self, pattern: &str, core: &str) -> String {
        let mut result = pattern.replace("{CORE}", core);
        for (param, concrete_type) in &self.concrete_types {
            let placeholder = format!("{{{}}}", param);
            result = result.replace(&placeholder, concrete_type);
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use maplit::hashmap;

    use super::*;

    #[test]
    fn test_materialized_name_simple() {
        let backend_config = BackendConfig {
            backend_name: "LWW".to_string(),
            namespace: "test".to_string(),
            provided_wrapper_types: vec![],
            uniffi_provided_wrapper_types: None,
            values: vec![],
        };

        let value_config = ValueConfig {
            type_pattern: "LWW(?:<(.+)>)?".to_string(),
            fully_qualified_type: "LWW<{T}>".to_string(),
            accepts: ".*".to_string(),
            generic_params: vec!["T".to_string()],
            materialized_pattern: "LWW{T}".to_string(),
            methods: vec![],
        };

        let desc = ActiveTypeDesc::new(backend_config.clone(), value_config.clone(), hashmap! { "T".into() => "String".into() });
        assert_eq!(desc.wrapper_type_name(), "LWWString");

        let desc =
            ActiveTypeDesc::new(backend_config.clone(), value_config.clone(), hashmap! { "T".into() => "HashMap<String, i32>".into() });
        assert_eq!(desc.wrapper_type_name(), "LWWHashMapStringi32");
    }
}
