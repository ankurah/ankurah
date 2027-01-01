//! Compiled-schema emission for `#[derive(Component)]`.

use ankurah_core_types::{EntityId, SystemProperty};
use proc_macro2::TokenStream;
use quote::{format_ident, quote, quote_spanned};
use syn::Type;

use crate::component::description::{ComponentDescription, Definition};
use crate::component::mint::{Mint, MintedProperty};

struct FieldSchemaType<'a> {
    optional: bool,
    inner: &'a Type,
}

/// Find the field in the mint and check that its optionality matches.
// Generated const assertions check the type and backend after Rust resolves the field type.
fn minted_property<'m>(mint: &'m Mint, field: &syn::Field) -> syn::Result<&'m MintedProperty> {
    let ident = field.ident.as_ref().expect("named field");
    let (file, name) = (&mint.file, ident.to_string().to_lowercase());
    let refused = |message: String| syn::Error::new(ident.span(), message);
    let minted = mint.properties.get(&name).ok_or_else(|| refused(format!("{file} defines no property `{name}` of the model")))?;
    match (minted.optional, option_inner(&field.ty).is_some()) {
        (true, false) => Err(refused(format!("{file} lets an entity lack `{name}`, and this field is not an `Option`"))),
        (false, true) => Err(refused(format!("{file} requires `{name}` of every entity, and this field is an `Option`"))),
        _ => Ok(minted),
    }
}

pub fn schema_impl(model: &ComponentDescription) -> syn::Result<TokenStream> {
    let core = model.core_path();
    let core_types = model.core_types_path();
    let collection = model.collection_str();

    let name = model.name();
    let name_str = name.to_string();

    let definition = match &model.definition {
        Definition::System(system) => {
            let variant = format_ident!("{}", <&str>::from(*system));
            quote! { #core_types::ComponentDefinition::System(#core_types::SystemComponent::#variant) }
        }
        Definition::Minted(mint) => {
            if collection.starts_with(crate::component::RESERVED_COLLECTION_PREFIX) {
                return Err(syn::Error::new(name.span(), format!("the label '{collection}' uses the reserved system prefix")));
            }
            let path = mint.path.to_str().ok_or_else(|| syn::Error::new(name.span(), "the mint's path is not valid UTF-8"))?;
            let events = proc_macro2::Literal::byte_string(&mint.events);
            let id = entity_id_tokens(core_types, mint.model);
            // Track the source file without retaining its text in the descriptor.
            quote! {{
                let _ = ::core::include_bytes!(#path);
                #core_types::ComponentDefinition::Minted { id: #id, events: #events }
            }}
        }
        Definition::SourceUnknown(file) => {
            // Keep generated accessors visible in editors, but never compile without a mint.
            let error = format!("cannot locate {file} because the source path for {name} is unavailable");
            return Ok(quote! {
                static __ANKURAH_COMPONENT_DESCRIPTOR: #core_types::ComponentStructDescriptor = ::core::panic!("{}", #error);
                static __ANKURAH_COMPONENT_PROPERTIES: &[#core_types::StructProperty] = __ANKURAH_COMPONENT_DESCRIPTOR.properties;
            });
        }
    };

    // A descriptor must also be available when this component has no Core view.
    let backends: Vec<_> = if let Some(core) = core {
        model.active_field_types()?.iter().map(|ty| quote! { <#ty as #core::property::ActiveType>::BACKEND }).collect()
    } else {
        model
            .active_field_descs()?
            .iter()
            .map(|field| {
                let name = &field.backend_config.backend_name;
                quote! { #name }
            })
            .collect()
    };
    let mut property_names = std::collections::BTreeSet::new();
    let mut field_tokens = Vec::with_capacity(model.active_fields().len());
    let mut mint_checks = Vec::new();
    for (index, field) in model.active_fields().iter().enumerate() {
        let field_ident = field.ident.as_ref().expect("named field");
        let field_name = field_ident.to_string();
        let display_name = field_name.to_lowercase();
        if !property_names.insert(display_name.clone()) {
            return Err(syn::Error::new(field_ident.span(), format!("duplicate property name '{display_name}' after lowercasing")));
        }

        let mapping = map_value_type(&field.ty);
        let optional = mapping.optional;
        let inner = mapping.inner;
        let value_type = quote! { <#inner as #core_types::Property>::VALUE_TYPE };

        let id = match &model.definition {
            Definition::System(_) => {
                let system = SystemProperty::from_name(&display_name).ok_or_else(|| {
                    syn::Error::new(field_ident.span(), format!("field '{display_name}' is not a built-in system property"))
                })?;
                let variant = format_ident!("{}", <&str>::from(system));
                quote! { #core_types::PropertyId::System(#core_types::SystemProperty::#variant) }
            }
            Definition::Minted(mint) => {
                let minted = minted_property(mint, field)?;
                // Detached components read values without selecting a Core storage backend.
                let checks = std::iter::once(("value_type", &minted.value_type)).chain(core.map(|_| ("backend", &minted.backend)));
                for (attr, expected) in checks {
                    let file = &mint.file;
                    let expected = expected.as_deref().ok_or_else(|| {
                        syn::Error::new(field_ident.span(), format!("{file} defines no {attr} for property `{display_name}`"))
                    })?;
                    let message = format!("{file} requires {attr} `{expected}` for property `{display_name}`");
                    let expected = proc_macro2::Literal::byte_string(expected.as_bytes());
                    let attr = format_ident!("{attr}");
                    mint_checks.push(quote_spanned! {field_ident.span()=>
                        const _: () = ::core::assert!(
                            ::core::matches!(__ANKURAH_COMPONENT_PROPERTIES[#index].#attr.as_bytes(), #expected),
                            "{}", #message
                        );
                    });
                }
                let id = entity_id_tokens(core_types, minted.id);
                quote! { #core_types::PropertyId::EntityId(#id) }
            }
            Definition::SourceUnknown(_) => unreachable!(),
        };

        let backend = &backends[index];
        field_tokens.push(quote! {
            #core_types::StructProperty {
                backend: #backend,
                component_label: #collection,
                field: #field_name,
                name: #display_name,
                value_type: #value_type,
                optional: #optional,
                id: #id,
            }
        });
    }

    if let Definition::Minted(mint) = &model.definition {
        if let Some(undeclared) = mint.properties.keys().find(|name| !property_names.contains(*name)) {
            let message = format!("{} gives the model a property `{undeclared}`, and this struct declares no such field", mint.file);
            return Err(syn::Error::new(name.span(), message));
        }
    }

    let field_count = field_tokens.len();
    let must_understand = model.must_understand();
    Ok(quote! {
        static __ANKURAH_COMPONENT_PROPERTIES: [#core_types::StructProperty; #field_count] = [
            #(#field_tokens),*
        ];
        static __ANKURAH_COMPONENT_DESCRIPTOR: #core_types::ComponentStructDescriptor = #core_types::ComponentStructDescriptor {
            label: #collection,
            name: #name_str,
            properties: &__ANKURAH_COMPONENT_PROPERTIES,
            definition: #definition,
            must_understand: #must_understand,
        };
        #(#mint_checks)*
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

fn entity_id_tokens(core_types: &syn::Path, id: EntityId) -> TokenStream {
    let bytes = id.to_bytes();
    quote! { #core_types::EntityId::from_bytes([#(#bytes),*]) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn system_components_need_no_mint() {
        let input = syn::parse_quote! {
            #[component(system = "Model")]
            struct Model { label: String, name: String }
        };
        let model = ComponentDescription::parse(&input, None, None).unwrap();
        assert_eq!(model.collection_str(), "_ankurah_model");
        schema_impl(&model).unwrap();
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
