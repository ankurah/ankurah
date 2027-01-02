use proc_macro2::TokenStream;
use quote::{format_ident, quote};

/// Implement `BaseComponent` and, with `core`, Core's `Component`.
pub fn component_impl(model: &crate::component::description::ComponentDescription) -> TokenStream {
    let core_types = model.core_types_path();
    let name = model.name();
    let view_name = model.view_name();
    let mutable_name = model.mutable_name();
    let active_field_names = model.active_field_names();
    let ephemeral_field_types = model.ephemeral_field_types();
    let ephemeral_field_names = model.ephemeral_field_names();
    let active_field_indices: Vec<syn::Index> = (0..active_field_names.len()).map(syn::Index::from).collect();
    let prepared_names: Vec<_> = (0..active_field_names.len()).map(|i| format_ident!("prepared_{i}")).collect();
    let active_field_types = match model.active_field_types() {
        Ok(types) => types,
        Err(e) => return e.into_compile_error(),
    };

    let stream_impl = model.stream_path().map(|_| quote! {
        fn into_properties(mut self, writer: &mut dyn #core_types::PropertyWriter) -> Result<(), #core_types::PropertyError> {
            #( writer.write(&__ANKURAH_COMPONENT_PROPERTIES[#active_field_indices], #core_types::Property::take_value(&mut self.#active_field_names)?)?; )*
            Ok(())
        }

        fn take_properties(reader: &mut dyn #core_types::PropertyReader) -> Result<Self, #core_types::PropertyError> {
            Ok(Self {
                #( #active_field_names: #core_types::Property::from_value(reader.take(&__ANKURAH_COMPONENT_PROPERTIES[#active_field_indices])?)?, )*
                #( #ephemeral_field_names: ::core::default::Default::default(), )*
            })
        }
    });

    let core_impl = model.core_path().map(|core| {
        quote! {
        use #core::schema::{ComponentDescriptorExt as _, StructPropertyExt as _};

        fn __ankurah_materialize(
            _entity: &#core::entity::Entity,
            #( #ephemeral_field_names: #ephemeral_field_types, )*
        ) -> Result<#name, #core::property::PropertyAccessError> {
            Ok(#name {
                #( #active_field_names: __ANKURAH_COMPONENT_PROPERTIES[#active_field_indices].read(_entity)?, )*
                #( #ephemeral_field_names, )*
            })
        }

        impl #core::component::Component for #name {
            type View = #view_name;
            type Mutable = #mutable_name;

            fn from_entity(entity: &#core::entity::Entity) -> Result<Self, #core::error::RetrievalError> {
                __ANKURAH_COMPONENT_DESCRIPTOR.check_membership(entity)?;
                Ok(__ankurah_materialize(entity, #( <#ephemeral_field_types as ::core::default::Default>::default(), )*)?)
            }

            fn prepare_fields(
                &self,
            ) -> Result<
                impl FnOnce(&#core::entity::LocalTrxEntity) -> Result<(), #core::property::PropertyAccessError>,
                #core::property::PropertyAccessError,
            > {
                #(
                    let #prepared_names = __ANKURAH_COMPONENT_PROPERTIES[#active_field_indices]
                        .prepare::<#active_field_types, _>(&self.#active_field_names)?;
                )*
                Ok(move |_entity: &#core::entity::LocalTrxEntity| {
                    #( #prepared_names(_entity)?; )*
                    Ok(())
                })
            }
        }
        }
    });

    quote! {
        impl #core_types::BaseComponent for #name {
            #stream_impl

            fn descriptor() -> &'static #core_types::ComponentStructDescriptor { &__ANKURAH_COMPONENT_DESCRIPTOR }

            fn write_properties(&self, writer: &mut dyn #core_types::PropertyWriter) -> Result<(), #core_types::PropertyError> {
                #( __ANKURAH_COMPONENT_PROPERTIES[#active_field_indices].write_to(writer, &self.#active_field_names)?; )*
                Ok(())
            }

            fn read_properties(reader: &dyn #core_types::PropertyReader) -> Result<Self, #core_types::PropertyError> {
                Ok(Self {
                    #( #active_field_names: __ANKURAH_COMPONENT_PROPERTIES[#active_field_indices].read_from(reader)?, )*
                    #( #ephemeral_field_names: ::core::default::Default::default(), )*
                })
            }
        }

        #core_impl
    }
}
