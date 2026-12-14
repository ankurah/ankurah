use proc_macro2::TokenStream;
use quote::quote;

use crate::component::backend::ActiveTypeDesc;

/// Load backend config from RON file
fn load_backend_config(config_filename: &str) -> syn::Result<crate::component::backend::BackendConfig> {
    let manifest_dir = std::env::var("CARGO_MANIFEST_DIR")
        .map_err(|_| syn::Error::new(proc_macro2::Span::call_site(), "CARGO_MANIFEST_DIR not available"))?;

    let config_path = std::path::Path::new(&manifest_dir).join(config_filename);
    let config_bytes = std::fs::read(&config_path)
        .map_err(|e| syn::Error::new(proc_macro2::Span::call_site(), format!("Failed to read config file {:?}: {}", config_path, e)))?;

    ron::de::from_bytes(&config_bytes)
        .map_err(|e| syn::Error::new(proc_macro2::Span::call_site(), format!("Failed to parse config file {:?}: {}", config_path, e)))
}

/// The active bindings use the same backend descriptions and wrapper names.
pub fn provided(config_filename: &str) -> syn::Result<TokenStream> {
    let config = load_backend_config(config_filename)?;
    let core = syn::parse_quote!(crate);
    let mut wrappers = Vec::new();
    for value in &config.values {
        for ty in config.provided_types() {
            let params = value.generic_params.iter().cloned().zip([ty.clone()]).collect();
            wrappers.push(ActiveTypeDesc::new(config.clone(), value.clone(), params).wrapper(&core, None));
        }
    }

    let module = quote::format_ident!("__ankurah_provided_wrappers_{}", config.backend_name);
    Ok(wrapper_module(module, wrappers))
}

pub fn custom(custom_type: &syn::Type) -> syn::Result<TokenStream> {
    let registry = crate::component::backend_registry::BackendRegistry::new()?;
    let ty = quote!(#custom_type).to_string().replace(' ', "");
    let core = syn::parse_quote!(::ankurah::core);
    let mut wrappers = Vec::new();
    for config in registry.configs {
        if config.provided_types().contains(&ty) {
            continue;
        }
        for value in &config.values {
            if regex::Regex::new(&value.accepts).expect("invalid backend pattern").is_match(&ty) {
                let params = value.generic_params.iter().cloned().zip([ty.clone()]).collect();
                wrappers.push(ActiveTypeDesc::new(config.clone(), value.clone(), params).wrapper(&core, None));
            }
        }
    }
    let name = ty.replace(['<', ','], "_").replace('>', "").replace("::", "_");
    let module = quote::format_ident!("__ankurah_custom_wrappers_{}", name);
    Ok(wrapper_module(module, wrappers))
}

fn wrapper_module(module: syn::Ident, wrappers: Vec<TokenStream>) -> TokenStream {
    #[cfg(feature = "wasm")]
    let imports = quote! { use ::wasm_bindgen::prelude::*; };
    #[cfg(not(feature = "wasm"))]
    let imports = quote! {};
    quote! {
        mod #module {
            use super::*;
            #imports
            #(#wrappers)*
        }
        pub use #module::*;
    }
}
