//! Compiled-schema emission for `#[derive(Component)]`.

use ankurah_core_types::SystemProperty;
use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use syn::{spanned::Spanned, Type};

use crate::component::description::ComponentDescription;
use crate::component::mint::{Mint, MintedProperty};

struct FieldSchemaType<'a> {
    optional: bool,
    inner: &'a Type,
}

pub fn validate_schema_attrs(model: &ComponentDescription) -> syn::Result<()> {
    let collection = model.collection_str();
    if model.system().is_none() && collection.starts_with(crate::component::RESERVED_COLLECTION_PREFIX) {
        return Err(syn::Error::new(
            model.name().span(),
            format!("collection '{collection}' uses the reserved `_ankurah_` prefix, which is reserved for system collections; rename the model"),
        ));
    }

    let mut property_names = std::collections::BTreeSet::new();
    for field in model.active_fields() {
        let ident = field.ident.as_ref().expect("named field");
        let name = ident.to_string().to_lowercase();
        if !property_names.insert(name.clone()) {
            return Err(syn::Error::new(ident.span(), format!("duplicate property name '{name}' after lowercasing")));
        }
        if let Some(mint) = model.mint() {
            minted_property(mint, field)?;
        }
        if let Some(id) = property_str_attr(&field.attrs, "id")? {
            validate_explicit_id(&id).map_err(|msg| syn::Error::new(field.ty.span(), msg))?;
        }
    }

    if let Some(id) = model.explicit_id() {
        validate_explicit_id(id).map_err(|msg| syn::Error::new(model.name().span(), msg))?;
    }
    // A struct that left out a property of its model would create entities without it.
    if let Some(mint) = model.mint() {
        if let Some(undeclared) = mint.properties.keys().find(|name| !property_names.contains(*name)) {
            let message = format!("{} gives the model a property `{undeclared}`, and this struct declares no such field", mint.file);
            return Err(syn::Error::new(model.name().span(), message));
        }
    }

    Ok(())
}

/// The property that `mint` gives the model for `field`, which must declare it as optional
/// exactly where the mint does. Its backend and value type are known only once the field's
/// type resolves, so it is the node that compares them with the mint's, when the struct first
/// binds there.
fn minted_property<'m>(mint: &'m Mint, field: &syn::Field) -> syn::Result<&'m MintedProperty> {
    let ident = field.ident.as_ref().expect("named field");
    let (file, name) = (&mint.file, ident.to_string().to_lowercase());
    let refused = |message: String| syn::Error::new(ident.span(), message);
    if property_str_attr(&field.attrs, "id")?.is_some() {
        return Err(refused(format!("{file} gives each property its id, so #[property(id = ...)] cannot stand on a field of this struct")));
    }
    let minted = mint.properties.get(&name).ok_or_else(|| refused(format!("{file} defines no property `{name}` of the model")))?;
    match (minted.optional, option_inner(&field.ty).is_some()) {
        (true, false) => Err(refused(format!("{file} lets an entity lack `{name}`, and this field is not an `Option`"))),
        (false, true) => Err(refused(format!("{file} requires `{name}` of every entity, and this field is an `Option`"))),
        _ => Ok(minted),
    }
}

pub fn schema_impl(model: &ComponentDescription) -> syn::Result<TokenStream> {
    let base = model.base();
    let collection = model.collection_str();

    let name = model.name();
    let name_str = name.to_string();

    let system_tokens = match model.system() {
        Some(system) => {
            let variant = format_ident!("{}", <&str>::from(system));
            quote! { ::core::option::Option::Some(#base::proto::SystemModel::#variant) }
        }
        None => quote! { ::core::option::Option::None },
    };
    let model_resolved = match model.system() {
        Some(system) => {
            let variant = format_ident!("{}", <&str>::from(system));
            quote! { #base::schema::PerSystemOnceCell::Pinned(#base::proto::ModelId::System(#base::proto::SystemModel::#variant)) }
        }
        None => quote! { #base::schema::PerSystemOnceCell::per_epoch() },
    };

    let active_types = model.active_field_types()?;
    let mut field_tokens = Vec::with_capacity(model.active_fields().len());
    for (field, active_type) in model.active_fields().iter().zip(active_types.iter()) {
        let field_ident = field.ident.as_ref().expect("named field");
        let field_name = field_ident.to_string();
        let display_name = field_name.to_lowercase();
        let field_resolved = match model.system() {
            Some(_) => {
                let system = SystemProperty::from_name(&display_name).ok_or_else(|| {
                    syn::Error::new(
                        field_ident.span(),
                        format!(
                            "field '{display_name}' is not a built-in system property; a #[component(system = \"...\")] model may only declare fields named after ankurah_proto::SystemProperty variants"
                        ),
                    )
                })?;
                let variant = format_ident!("{}", <&str>::from(system));
                quote! { #base::schema::PerSystemOnceCell::Pinned(#base::proto::PropertyId::System(#base::proto::SystemProperty::#variant)) }
            }
            None => quote! { #base::schema::PerSystemOnceCell::per_epoch() },
        };

        let mapping = map_value_type(&field.ty);
        let optional = mapping.optional;
        let inner = mapping.inner;
        let value_type = quote! { <#inner as #base::property::Property>::VALUE_TYPE };

        let backend = quote! { <#active_type as #base::property::ActiveType>::BACKEND };

        let renamed_from = property_str_attr(&field.attrs, "renamed_from")?;
        let renamed_from_tokens = option_str_tokens(renamed_from.as_deref());

        let explicit_id = match model.mint() {
            Some(mint) => Some(minted_property(mint, field)?.id.to_base64()),
            None => property_str_attr(&field.attrs, "id")?,
        };
        if let Some(ref id) = explicit_id {
            validate_explicit_id(id).map_err(|msg| syn::Error::new(field.ty.span(), msg))?;
        }
        let explicit_id_tokens = option_str_tokens(explicit_id.as_deref());

        let field_build_id = ulid::Ulid::new().to_bytes();
        field_tokens.push(quote! {
            #base::schema::StructProperty {
                model_label: #collection,
                field: #field_name,
                name: #display_name,
                renamed_from: #renamed_from_tokens,
                backend: #backend,
                value_type: #value_type,
                optional: #optional,
                explicit_id: #explicit_id_tokens,
                build_id: [#(#field_build_id),*],
                resolved: #field_resolved,
            }
        });
    }

    let model_explicit_id = model.explicit_id();
    if let Some(id) = model_explicit_id {
        validate_explicit_id(id).map_err(|msg| syn::Error::new(name.span(), msg))?;
    }
    let model_explicit_id_tokens = option_str_tokens(model_explicit_id);

    let minted_tokens = match model.mint() {
        Some(mint) => {
            let path = mint.path.to_str().ok_or_else(|| syn::Error::new(name.span(), "the mint's path is not valid UTF-8"))?;
            let events = proc_macro2::Literal::byte_string(&mint.events);
            // Track the source file on stable Rust without retaining its text in the descriptor.
            quote! {{
                let _ = ::core::include_bytes!(#path);
                ::core::option::Option::Some(#events as &[u8])
            }}
        }
        None => quote! { ::core::option::Option::None },
    };
    // A struct that expanded without the mint it names must not compile into a program.
    let unread_mint = model.unread_mint().map(|file| {
        let unread = format!("the compiler did not tell which file declares `{name}`, so its mint {file} was not read");
        quote! { const _: () = ::core::panic!("{}", #unread); }
    });

    let field_count = field_tokens.len();
    let model_build_id = ulid::Ulid::new().to_bytes();
    Ok(quote! {
        #unread_mint
        static __ANKURAH_MODEL_PROPERTIES: [#base::schema::StructProperty; #field_count] = [
            #(#field_tokens),*
        ];
        static __ANKURAH_MODEL_SCHEMA: #base::schema::ComponentStructDescriptor = #base::schema::ComponentStructDescriptor {
            label: #collection,
            name: #name_str,
            properties: &__ANKURAH_MODEL_PROPERTIES,
            system: #system_tokens,
            explicit_id: #model_explicit_id_tokens,
            minted: #minted_tokens,
            build_id: [#(#model_build_id),*],
            resolved: #model_resolved,
        };
    })
}

fn map_value_type(ty: &Type) -> FieldSchemaType<'_> {
    if let Some(inner) = option_inner(ty) {
        return FieldSchemaType { optional: true, inner };
    }
    FieldSchemaType { optional: false, inner: ty }
}

/// If `ty` is `Option<Inner>`, return `Inner`.
fn option_inner(ty: &Type) -> Option<&Type> {
    let Type::Path(p) = ty else { return None };
    let seg = p.path.segments.last()?;
    if seg.ident != "Option" {
        return None;
    }
    let syn::PathArguments::AngleBracketed(args) = &seg.arguments else { return None };
    args.args.iter().find_map(|a| if let syn::GenericArgument::Type(t) = a { Some(t) } else { None })
}

fn property_str_attr(attrs: &[syn::Attribute], key: &str) -> syn::Result<Option<String>> {
    let mut found = None;
    for attr in attrs {
        if !attr.path().is_ident("property") {
            continue;
        }
        attr.parse_nested_meta(|meta| {
            let ident = meta.path.get_ident().map(|i| i.to_string());
            match ident.as_deref() {
                Some("renamed_from") | Some("id") => {
                    let value = meta.value()?;
                    let lit: syn::LitStr = value.parse()?;
                    if meta.path.is_ident(key) {
                        found = Some(lit.value());
                    }
                    Ok(())
                }
                _ => Err(meta.error("unsupported #[property(...)] key; expected `renamed_from` or `id`")),
            }
        })?;
    }
    Ok(found)
}

/// Emit `Some("...")` or `None` for an `Option<&'static str>` field.
fn option_str_tokens(value: Option<&str>) -> TokenStream {
    match value {
        Some(s) => quote! { ::core::option::Option::Some(#s) },
        None => quote! { ::core::option::Option::None },
    }
}

/// Validate an explicit-id attribute value as a well-formed EntityId
/// encoding, by the same parse the runtime performs.
fn validate_explicit_id(s: &str) -> Result<(), String> {
    ankurah_core_types::EntityId::from_base64(s)
        .map(|_| ())
        .map_err(|error| format!("explicit id {s:?} is not a valid EntityId encoding: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_id_validation_matches_the_runtime_parse() {
        // 32 zero bytes -> 43 'A' characters.
        assert!(validate_explicit_id("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA").is_ok());
        // A 22-character (16-byte) string does not decode.
        assert!(validate_explicit_id("AAAAAAAAAAAAAAAAAAAAAA").is_err());
        // Bad charset, padding, and noncanonical trailing bits all refuse.
        assert!(validate_explicit_id("******UGBwgJCgsMDQ4PEAAAAAAAAAAAAAAAAAAAAAA").is_err());
        assert!(validate_explicit_id("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=").is_err());
        assert!(validate_explicit_id("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAB").is_err());
    }

    /// `Option<T>` unwraps to the inner type (whose `Property` impl
    /// declares the value_type) with `optional = true`; a bare type is
    /// itself, required.
    #[test]
    fn option_unwraps_to_inner() {
        let ty: Type = syn::parse_str("Option < Visibility >").unwrap();
        let m = map_value_type(&ty);
        assert!(m.optional);
        let inner: Type = syn::parse_str("Visibility").unwrap();
        assert_eq!(m.inner, &inner);

        let ty: Type = syn::parse_str("String").unwrap();
        assert!(!map_value_type(&ty).optional);
    }
}
