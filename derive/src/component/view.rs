use proc_macro2::TokenStream;
use quote::quote;

/// Generate the View struct and all its implementations
pub fn view_impl(model: &crate::component::description::ComponentDescription) -> TokenStream {
    let base = model.base();
    let view_name = model.view_name();
    let name = model.name();
    let mutable_name = model.mutable_name();
    let ephemeral_field_visibility = model.ephemeral_field_visibility();
    let ephemeral_field_names = model.ephemeral_field_names();
    let ephemeral_field_types = model.ephemeral_field_types();
    let active_field_names = model.active_field_names();
    let active_field_indices: Vec<syn::Index> = (0..active_field_names.len()).map(syn::Index::from).collect();
    let projected_field_types = model.projected_field_types();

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
            pub struct #view_name {
                entity: #base::entity::Entity,
                #(
                    #ephemeral_field_visibility #ephemeral_field_names: #ephemeral_field_types,
                )*
            }

            impl<S: #base::ankql::ast::Stage> From<#view_name> for #base::ankql::ast::Expr<S> {
                fn from(view: #view_name) -> #base::ankql::ast::Expr<S> {
                    view.entity.id().into()
                }
            }

            impl<S: #base::ankql::ast::Stage> From<&#view_name> for #base::ankql::ast::Expr<S> {
                fn from(view: &#view_name) -> #base::ankql::ast::Expr<S> {
                    view.entity.id().into()
                }
            }

            impl #base::component::View for #view_name {
                type Component = #name;
                type Mutable = #mutable_name;

                // THINK ABOUT: to_component is the only thing that forces a clone requirement
                // Even though most Models will be clonable, maybe we shouldn't force it?
                // Also: nothing seems to be using this. Maybe it could be opt in
                fn to_component(&self) -> Result<Self::Component, #base::property::PropertyError> {
                    Ok(#name {
                        #( #active_field_names: self.#active_field_names()?, )*
                        #( #ephemeral_field_names: self.#ephemeral_field_names.clone(), )*
                    })
                }

                fn entity(&self) -> &#base::entity::Entity {
                    &self.entity
                }

                fn from_entity(entity: #base::entity::Entity) -> Result<Self, #base::error::RetrievalError> {
                    if !entity.is_alive() {
                        return Err(#base::property::PropertyError::TransactionClosed.into());
                    }
                    let model = __ANKURAH_MODEL_SCHEMA.model_id(entity.system_epoch())?;
                    if !entity.has_membership(&model) {
                        return Err(#base::error::RetrievalError::MissingComponent { entity_id: entity.id(), model_id: model });
                    }
                    Ok(#view_name {
                        entity,
                        #(
                            #ephemeral_field_names: Default::default(),
                        )*
                    })
                }
            }

            // A view is its entity seen through one component: `task.cast::<AssignmentView>()` reaches `Entity::cast`.
            impl ::std::ops::Deref for #view_name {
                type Target = #base::entity::Entity;
                fn deref(&self) -> &Self::Target {
                    &self.entity
                }
            }

            impl #base::signals::Signal for #view_name {
                fn listen(&self, listener: #base::signals::signal::Listener) -> #base::signals::signal::ListenerGuard {
                    self.entity.broadcast().reference().listen(listener).into()
                }
                fn broadcast_id(&self) -> #base::signals::broadcast::BroadcastId {
                    self.entity.broadcast().id()
                }
            }

            impl #base::signals::Subscribe<#view_name> for #view_name {
                fn subscribe<F>(&self, listener: F) -> #base::signals::SubscriptionGuard
                where
                    F: #base::signals::subscribe::IntoSubscribeListener<#view_name>,
                {
                    #base::component::view_subscribe(self, listener)
                }
            }

            impl #view_name {
                /// Edit this entity in a transaction (Rust version - returns MutableBorrow with lifetime)
                pub fn edit<'rec, 'trx: 'rec>(&self, trx: &'trx #base::transaction::Transaction) -> Result<#base::component::MutableBorrow<'rec, #mutable_name>, #base::error::RetrievalError> {
                    use #base::component::View;
                    // TODO - get rid of this in favor of directly cloning the entity of the ModelView struct
                    trx.edit::<#name>(&self.entity)
                }
            }

            #ffi_extra_impl

            // id() and track() - with conditional FFI attributes
            #impl_attr
            impl #view_name {
                #id_method_attr
                pub fn id(&self) -> #base::proto::EntityId {
                    self.entity.id().clone()
                }

                /// Manually track this View in the current observer
                pub fn track(&self) {
                    #base::signals::CurrentObserver::track(self);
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
                pub fn r(&self) -> #base::property::Ref<#name> {
                    #base::property::Ref::new(self.entity.id())
                }

                #(
                    pub fn #active_field_names(&self) -> Result<#projected_field_types, #base::property::PropertyError> {
                        const PROPERTY: &#base::schema::StructProperty = &__ANKURAH_MODEL_PROPERTIES[#active_field_indices];
                        #base::signals::CurrentObserver::track(self);
                        let property_id = PROPERTY.resolved_id(self.entity.system_epoch())?;
                        let value = self.entity.read_property(PROPERTY.backend, &property_id)?;
                        <#projected_field_types as #base::property::Property>::from_value(value)
                    }
                )*
            }

            #wasm_field_getters_impl

            #uniffi_field_getters_impl

            impl<'a> Into<#base::proto::EntityId> for &'a #view_name {
                fn into(self) -> #base::proto::EntityId {
                    self.entity.id()
                }
            }

            // From<&View> for Ref<Component> is implemented via blanket impl in entity_ref.rs

            impl From<#view_name> for #base::property::Ref<#name> {
                fn from(view: #view_name) -> Self {
                    #base::property::Ref::new(view.entity.id())
                }
            }
    };
    expanded
}
