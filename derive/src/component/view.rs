use proc_macro2::TokenStream;
use quote::quote;

/// Generate the View struct and all its implementations
pub fn view_impl(model: &crate::component::description::ComponentDescription, core: &syn::Path) -> TokenStream {
    let view_name = model.view_name();
    let cast = model.view_helper("cast", "cast_components");
    let history = model.view_helper("history", "entity_history");
    let name = model.name();
    let visibility = &model.generated_visibility;
    let mutable_name = model.mutable_name();
    let ephemeral_field_visibility = model.ephemeral_field_visibility();
    let ephemeral_field_names = model.ephemeral_field_names();
    let ephemeral_field_types = model.ephemeral_field_types();
    let core_types = model.core_types_path();
    let active_field_names = model.active_field_names();
    // Reference getters capture the current target and the view's context.
    let (getter_types, getter_values): (Vec<_>, Vec<_>) = model
        .active_fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            let ty = &field.ty;
            let Some((target, optional)) = super::description::referenced_component(ty) else {
                return (quote! { #ty }, quote! { __ANKURAH_COMPONENT_PROPERTIES[#index].read(&self.entity) });
            };
            let ty = quote! { #core_types::ViewRef<#target, #core::context::Context> };
            let read = quote! { self.entity.read_reference(&__ANKURAH_COMPONENT_PROPERTIES[#index]) };
            if optional {
                (quote! { Option<#ty> }, read)
            } else {
                (ty, quote! { #read?.ok_or_else(|| #core_types::PropertyError::Missing.into()) })
            }
        })
        .unzip();

    // WASM field getters (conditionally generated; a `no_ffi` model has no
    // binding layer at all).
    #[cfg(feature = "wasm")]
    let wasm_field_getters_impl = if model.no_ffi() {
        quote! {}
    } else {
        let wasm_getters = model.wasm_getters();
        quote! {
            #[wasm_bindgen]
            impl #view_name {
                #(#wasm_getters)*
            }
        }
    };
    #[cfg(not(feature = "wasm"))]
    let wasm_field_getters_impl = quote! {};

    // UniFFI field getters (conditionally generated - only when uniffi enabled WITHOUT wasm)
    #[cfg(all(feature = "uniffi", not(feature = "wasm")))]
    let uniffi_field_getters_impl = if model.no_ffi() {
        quote! {}
    } else {
        let uniffi_getters = model.uniffi_view_getters();
        quote! {
            #[::uniffi::export]
            impl #view_name {
                #(#uniffi_getters)*
            }
        }
    };
    #[cfg(any(not(feature = "uniffi"), feature = "wasm"))]
    let uniffi_field_getters_impl = quote! {};

    // Get FFI-specific attributes from the appropriate module
    // wasm takes precedence when both features are enabled
    let plain_attrs =
        || super::ViewAttributes { struct_attr: quote! {}, impl_attr: quote! {}, id_method_attr: quote! {}, extra_impl: quote! {} };

    #[cfg(feature = "wasm")]
    let ffi_attrs = if model.no_ffi() { plain_attrs() } else { super::wasm::view_attributes(&view_name, &mutable_name, &name) };

    #[cfg(all(feature = "uniffi", not(feature = "wasm")))]
    let ffi_attrs = if model.no_ffi() { plain_attrs() } else { super::uniffi::view_attributes() };

    #[cfg(not(any(feature = "wasm", feature = "uniffi")))]
    let ffi_attrs = plain_attrs();

    let struct_attr = ffi_attrs.struct_attr;
    let impl_attr = ffi_attrs.impl_attr;
    let id_method_attr = ffi_attrs.id_method_attr;
    let ffi_extra_impl = ffi_attrs.extra_impl;

    let expanded = quote! {

            #struct_attr
            #[derive(Clone, Debug, PartialEq)]
            #visibility struct #view_name {
                entity: #core::entity::EntityAndContext,
                #(
                    #ephemeral_field_visibility #ephemeral_field_names: #ephemeral_field_types,
                )*
            }

            impl<S: #core::ankql::ast::Stage> From<#view_name> for #core::ankql::ast::Expr<S> {
                fn from(view: #view_name) -> #core::ankql::ast::Expr<S> {
                    view.entity.id().into()
                }
            }

            impl<S: #core::ankql::ast::Stage> From<&#view_name> for #core::ankql::ast::Expr<S> {
                fn from(view: &#view_name) -> #core::ankql::ast::Expr<S> {
                    view.entity.id().into()
                }
            }

            impl #core::component::View for #view_name {
                type Model = #name;
                type Mutable = #mutable_name;

                fn to_model(&self) -> Result<Self::Model, #core::property::PropertyAccessError> {
                    self.track();
                    __ankurah_materialize(&self.entity, #( self.#ephemeral_field_names.clone(), )*)
                }

                fn entity(&self) -> &#core::entity::Entity {
                    &self.entity
                }

                fn from_entity(entity: #core::entity::EntityAndContext) -> Result<Self, #core::error::RetrievalError> {
                    __ANKURAH_COMPONENT_DESCRIPTOR.check_membership(&entity)?;
                    Ok(#view_name {
                        entity,
                        #(
                            #ephemeral_field_names: Default::default(),
                        )*
                    })
                }
            }

            impl ::std::ops::Deref for #view_name {
                type Target = #core::entity::Entity;
                fn deref(&self) -> &Self::Target {
                    &self.entity
                }
            }

            impl #core::signals::Signal for #view_name {
                fn listen(&self, listener: #core::signals::signal::Listener) -> #core::signals::signal::ListenerGuard {
                    self.entity.broadcast().reference().listen(listener).into()
                }
                fn broadcast_id(&self) -> #core::signals::broadcast::BroadcastId {
                    self.entity.broadcast().id()
                }
            }

            impl #core::signals::Subscribe<#view_name> for #view_name {
                fn subscribe<F>(&self, listener: F) -> #core::signals::SubscriptionGuard
                where
                    F: #core::signals::subscribe::IntoSubscribeListener<#view_name>,
                {
                    #core::component::view_subscribe(self, listener)
                }
            }

            impl #view_name {
                /// Walk this entity's history from its current head using the view's context.
                pub fn #history(&self) -> #core::entity::EntityHistoryView { self.entity.history() }

                /// Read the whole entity, a component or a tuple of views through the same context.
                pub fn #cast<V: #core::component::Views>(&self) -> Result<V, #core::error::RetrievalError> {
                    V::views_of(self.entity.clone())
                }

                /// Edit this entity in a transaction (Rust version - returns MutableBorrow with lifetime)
                pub fn edit<'rec, 'trx: 'rec>(&self, trx: &'trx #core::transaction::Transaction) -> Result<#core::component::MutableBorrow<'rec, #mutable_name>, #core::error::RetrievalError> {
                    trx.edit::<#name>(&self.entity)
                }
            }

            #ffi_extra_impl

            // id() and track() - with conditional FFI attributes
            #impl_attr
            impl #view_name {
                #id_method_attr
                pub fn id(&self) -> #core_types::EntityId {
                    self.entity.id()
                }

                /// Manually track this View in the current observer
                pub fn track(&self) {
                    #core::signals::CurrentObserver::track(self);
                }
            }

            // Rust-only impl block: r() and all field getters (no wasm_bindgen/uniffi)
            impl #view_name {
                /// Get a typed reference to this entity.
                ///
                /// This is useful when creating related entities that reference this one:
                /// ```ignore
                /// trx.create(&Album {
                ///     name: "OK Computer".to_string(),
                ///     artist: artist_view.r(),
                /// })
                /// ```
                pub fn r(&self) -> #core_types::Ref<#name> {
                    #core_types::Ref::new(self.entity.id())
                }

                #(
                    pub fn #active_field_names(&self) -> Result<#getter_types, #core::property::PropertyAccessError> {
                        self.track();
                        #getter_values
                    }
                )*
            }

            #wasm_field_getters_impl

            #uniffi_field_getters_impl

            impl<'a> Into<#core_types::EntityId> for &'a #view_name {
                fn into(self) -> #core_types::EntityId {
                    self.entity.id()
                }
            }

            impl From<&#view_name> for #core_types::Ref<#name> {
                fn from(view: &#view_name) -> Self {
                    #core_types::Ref::new(view.entity.id())
                }
            }

            impl From<#view_name> for #core_types::Ref<#name> {
                fn from(view: #view_name) -> Self {
                    #core_types::Ref::new(view.entity.id())
                }
            }
    };
    expanded
}
