use proc_macro2::TokenStream;
use quote::{format_ident, quote};

/// Generate stream views whose reference getters use the reader's resolver.
pub fn stream_impl(model: &crate::component::description::ComponentDescription, stream: &syn::Path) -> TokenStream {
    let core_types = model.core_types_path();
    let name = model.name();
    let take = model.view_helper("take", "take_entity");
    let materialize = model.view_helper("materialize", "materialize_component");
    let visibility = &model.generated_visibility;
    let view_name = format_ident!("{}StreamView", name);
    let validate_mint = model.mint().map(|_| quote! { __ankurah_validate_mint()?; });
    let getters = model.active_fields().iter().enumerate().map(|(index, field)| {
        let field_name = field.ident.as_ref().expect("named field");
        let ty = &field.ty;
        let target_view = |target| quote! { #core_types::ViewRef<#target, #stream::ReaderResolver<'source>> };
        let (ty, read) = match super::description::referenced_component(ty) {
            Some((target, false)) => (target_view(target), quote! { reference }),
            Some((target, true)) => {
                let view_ref = target_view(target);
                (quote! { Option<#view_ref> }, quote! { optional_reference })
            }
            None => (quote! { #ty }, quote! { value }),
        };
        quote! {
            pub fn #field_name(&self) -> Result<#ty, #stream::Error> { self.0.#read(&__ANKURAH_COMPONENT_PROPERTIES[#index]) }
        }
    });

    quote! {
        /// Typed reads of this component from a retained stream graph.
        #[derive(Clone, Debug)]
        #visibility struct #view_name<'source>(#stream::StreamEntity<#stream::ReadAccess<'source>>);

        impl<'source> ::std::ops::Deref for #view_name<'source> {
            type Target = #stream::StreamEntity<#stream::ReadAccess<'source>>;
            fn deref(&self) -> &Self::Target { &self.0 }
        }

        #stream::__impl_stream_signals!(#view_name);

        impl<'source> #stream::IntoEntity<#view_name<'source>> for &#view_name<'source> {
            type Components = (#name,);
            type Error = #stream::Error;
            fn into_entity(self) -> ::std::result::Result<#stream::Insert<Self::Components>, Self::Error> {
                self.0.to_insert::<#name>()
            }
        }

        impl<'source> #stream::StreamComponent<'source> for #name {
            type View = #view_name<'source>;
            fn view_in(resolver: &#stream::ReaderResolver<'source>, reference: #core_types::Ref<Self>) -> Result<Self::View, #stream::Error> {
                #validate_mint
                Ok(#view_name(#stream::StreamEntity::typed::<Self>(resolver.clone(), reference.target())?))
            }
        }

        impl<'source> #view_name<'source> {
            #(#getters)*

            /// Release this entity from the graph after its last view or pending delivery drops.
            pub fn #take(self) -> Self { Self(self.0.take()) }

            /// Construct the component from its represented values. References remain plain values.
            pub fn #materialize(&self) -> Result<#name, #stream::Error> { self.0.get::<#name>() }
        }
    }
}
