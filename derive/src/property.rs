use proc_macro::TokenStream;
use quote::quote;
use syn::{parse_macro_input, DeriveInput};

pub fn derive_property_impl(input: TokenStream, _wasm: bool) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    let name = input.ident.clone();
    let mut no_ffi = false;
    for attr in input.attrs.iter().filter(|attr| attr.path().is_ident("property")) {
        if let Err(error) = attr.parse_nested_meta(|meta| {
            if !meta.path.is_ident("no_ffi") {
                return Err(meta.error("expected `no_ffi`"));
            }
            if no_ffi {
                return Err(meta.error("duplicate `no_ffi`"));
            }
            no_ffi = true;
            Ok(())
        }) {
            return error.to_compile_error().into();
        }
    }

    // Generate the Property trait implementation
    let property_impl = quote! {
        impl ::ankurah::Property for #name {
            // Pinned to match into_value below: derived Property types
            // serialize as JSON in a string register, so their normative
            // catalog value_type is "string". A hand-written impl
            // producing a different Value variant overrides this to match.
            const VALUE_TYPE: &'static str = "string";

            fn into_value(&self) -> std::result::Result<Option<::ankurah::Value>, ::ankurah::types::PropertyError> {
                let json_str = match ::ankurah::derive_deps::serde_json::to_string(self) {
                    Ok(s) => s,
                    Err(err) => return Err(::ankurah::types::PropertyError::SerializeError(Box::new(err))),
                };

                Ok(Some(::ankurah::Value::String(json_str)))
            }

            fn from_value(value: Option<::ankurah::Value>) -> Result<Self, ::ankurah::types::PropertyError> {
                match value {
                    Some(::ankurah::Value::String(s)) => {
                        match ::ankurah::derive_deps::serde_json::from_str(&s) {
                            Ok(value) => Ok(value),
                            Err(err) => Err(::ankurah::types::PropertyError::DeserializeError(Box::new(err))),
                        }
                    },
                    Some(other) => Err(::ankurah::types::PropertyError::InvalidVariant {
                        given: other,
                        ty: stringify!(#name).to_owned()
                    }),
                    None => Err(::ankurah::types::PropertyError::Missing),
                }
            }
        }
    };

    #[cfg(feature = "wasm")]
    if _wasm && !no_ffi {
        let ty = syn::parse_quote!(#name);
        let wrappers = crate::wrapper_macros::custom(&ty).unwrap_or_else(syn::Error::into_compile_error);
        return quote!(#property_impl #wrappers).into();
    }
    property_impl.into()
}
