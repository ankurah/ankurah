use ankurah_core_types::SystemModel;
#[cfg(any(feature = "wasm", feature = "uniffi"))]
use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use syn::{meta::ParseNestedMeta, Data, DeriveInput, Fields, Ident, LitStr, Type, Visibility};

use crate::component::mint::Mint;

#[derive(Default)]
struct ComponentOptions {
    base: Option<String>,
    label: Option<String>,
    system: Option<String>,
    explicit_id: Option<String>,
    mint: Option<String>,
    no_ffi: bool,
}

/// Encapsulates all the parsed information about a model and provides clean accessors
pub struct ComponentDescription {
    // Basic identifiers
    name: Ident,

    // Field collections - only store what we actually parsed
    active_fields: Vec<syn::Field>,
    ephemeral_fields: Vec<syn::Field>,

    // Backend manager for configuration lookup
    pub(crate) backend_registry: crate::component::backend_registry::BackendRegistry,

    base: syn::Path,
    uses_crate_paths: bool,
    no_ffi: bool,
    label: Option<String>,
    system: Option<SystemModel>,
    explicit_id: Option<String>,
    mint: NamedMint,
}

/// What became of the mint a struct names.
enum NamedMint {
    None,
    Read(Mint),
    /// The file, where the macro's host did not tell which source file declares the struct,
    /// so that the mint beside it could not be found.
    SourceUnknown(String),
}

impl ComponentDescription {
    /// Parse a DeriveInput and create a ComponentDescription
    pub fn parse(input: &DeriveInput) -> syn::Result<Self> {
        let name = input.ident.clone();
        let options = parse_component_options(&input.attrs)?;
        if options.label.is_some() && options.system.is_some() {
            return Err(syn::Error::new_spanned(&name, "#[component(label = ...)] cannot override a built-in system model's label"));
        }
        let mint = match &options.mint {
            Some(_) if options.label.is_some() || options.explicit_id.is_some() || options.system.is_some() => {
                let message =
                    "#[component(mint = ...)] gives the model its label and its id, so `label`, `id` and `system` cannot stand beside it";
                return Err(syn::Error::new_spanned(&name, message));
            }
            Some(file) => match proc_macro::Span::call_site().local_file() {
                Some(declared_in) => {
                    let refused = |message: String| syn::Error::new_spanned(&name, format!("#[component(mint = {file:?})]: {message}"));
                    NamedMint::Read(Mint::read(file, &declared_in).map_err(refused)?)
                }
                // A macro host may not tell which source file a macro expands in, as
                // rust-analyzer does not. The struct then expands as one without a mint, which
                // is all that an editor reads of it, and the code generated for it refuses to
                // compile.
                None => NamedMint::SourceUnknown(file.clone()),
            },
            None => NamedMint::None,
        };
        let read = match &mint {
            NamedMint::Read(mint) => Some(mint),
            NamedMint::None | NamedMint::SourceUnknown(_) => None,
        };
        let (minted_label, minted_id) = (read.map(|mint| mint.label.clone()), read.map(|mint| mint.model.to_base64()));

        let fields = match &input.data {
            Data::Struct(data) => match &data.fields {
                Fields::Named(fields) => fields.named.clone(),
                fields => return Err(syn::Error::new_spanned(fields, format!("Only named fields are supported this is a {:#?}", fields))),
            },
            _ => return Err(syn::Error::new_spanned(&name, "Only structs are supported")),
        };

        let mut active_fields = Vec::new();
        let mut ephemeral_fields = Vec::new();
        for field in fields.into_iter() {
            if get_component_flag(&field.attrs, "ephemeral") {
                ephemeral_fields.push(field);
            } else {
                active_fields.push(field);
            }
        }

        let backend_registry = crate::component::backend_registry::BackendRegistry::new()?;

        let base: syn::Path = match &options.base {
            Some(path) => syn::parse_str(path)
                .map_err(|_| syn::Error::new_spanned(&name, format!("#[component(base = {path:?})] is not a valid path")))?,
            None => syn::parse_str("::ankurah::core").expect("the default base path parses"),
        };
        let uses_crate_paths = base.is_ident("crate");
        let system = match &options.system {
            Some(variant) => Some(SystemModel::from_variant_name(variant).ok_or_else(|| {
                syn::Error::new_spanned(&name, format!("#[component(system = {variant:?})] is not a built-in system model"))
            })?),
            None => None,
        };

        Ok(Self {
            name,
            active_fields,
            ephemeral_fields,
            backend_registry,
            base,
            uses_crate_paths,
            no_ffi: options.no_ffi,
            label: minted_label.or(options.label),
            system,
            explicit_id: minted_id.or(options.explicit_id),
            mint,
        })
    }

    // Basic identifier accessors
    pub fn name(&self) -> &Ident { &self.name }
    pub fn collection_str(&self) -> String {
        match self.system {
            // A built-in lives at its own reserved label, never at a name
            // derived from whatever struct happens to declare it.
            Some(model) => format!("{}{}", crate::component::RESERVED_COLLECTION_PREFIX, to_snake(model.into())),
            None => self.label.clone().unwrap_or_else(|| self.name.to_string().to_lowercase()),
        }
    }
    /// The path generated code reaches the core crate through.
    pub fn base(&self) -> &syn::Path { &self.base }
    /// Whether this model deliberately omits WASM and UniFFI bindings.
    pub fn no_ffi(&self) -> bool { self.no_ffi }
    /// The built-in identity this model pins, when it is a system model.
    pub fn system(&self) -> Option<SystemModel> { self.system }
    /// The explicit durable catalog model identity, when supplied.
    pub fn explicit_id(&self) -> Option<&str> { self.explicit_id.as_deref() }
    /// The mint the struct names, which then gives the model its label and its ids.
    pub fn mint(&self) -> Option<&Mint> {
        match &self.mint {
            NamedMint::Read(mint) => Some(mint),
            NamedMint::None | NamedMint::SourceUnknown(_) => None,
        }
    }
    /// The mint the struct names, where the macro's host did not tell which file declares the
    /// struct, so that the mint beside it could not be read.
    pub fn unread_mint(&self) -> Option<&str> {
        match &self.mint {
            NamedMint::SourceUnknown(file) => Some(file),
            NamedMint::None | NamedMint::Read(_) => None,
        }
    }
    pub fn view_name(&self) -> Ident { format_ident!("{}View", self.name) }
    pub fn mutable_name(&self) -> Ident { format_ident!("{}Mut", self.name) }

    #[cfg(any(feature = "wasm", feature = "uniffi"))]
    pub fn resultset_name(&self) -> Ident { format_ident!("{}ResultSet", self.name) }
    #[cfg(any(feature = "wasm", feature = "uniffi"))]
    pub fn livequery_name(&self) -> Ident { format_ident!("{}LiveQuery", self.name) }
    #[cfg(any(feature = "wasm", feature = "uniffi"))]
    pub fn changeset_name(&self) -> Ident { format_ident!("{}ChangeSet", self.name) }
    #[cfg(any(feature = "wasm", feature = "uniffi"))]
    pub fn ref_name(&self) -> Ident { format_ident!("{}Ref", self.name) }

    // Computed accessors for active fields
    pub fn active_fields(&self) -> &[syn::Field] { &self.active_fields }
    pub fn active_field_names(&self) -> Vec<&Option<Ident>> { self.active_fields.iter().map(|f| &f.ident).collect() }
    pub fn projected_field_types(&self) -> Vec<&Type> { self.active_fields.iter().map(|f| &f.ty).collect() }
    /// Get ActiveTypeDesc for each active field
    pub fn active_field_descs(&self) -> syn::Result<Vec<crate::component::backend::ActiveTypeDesc>> {
        let mut results = Vec::new();
        let active_type_ident = format_ident!("active_type");

        for field in &self.active_fields {
            // Check if there's an explicit attribute, otherwise use field type for inference
            let input_type =
                if let Some(active_type_attr) = field.attrs.iter().find(|attr| attr.path().get_ident() == Some(&active_type_ident)) {
                    active_type_attr.parse_args::<syn::Type>()?
                } else {
                    field.ty.clone()
                };

            // Resolve the active type using the unified method
            if let Some(backend_desc) = self.backend_registry.resolve_active_type(field) {
                results.push(backend_desc);
            } else {
                // No backend match found
                let field_name = field.ident.as_ref().map(|i| i.to_string()).unwrap_or_else(|| "unnamed".to_string());
                let type_str = quote!(#input_type).to_string();
                return Err(syn::Error::new_spanned(
                    &field.ty,
                    format!(
                        "No active value type found for field '{}' (type: {}). Please specify using #[active_type(Type)] attribute or ensure the type matches a backend pattern",
                        field_name, type_str
                    ),
                ));
            }
        }
        Ok(results)
    }

    /// Get Rust types for active fields (for accessor method generation)
    pub fn active_field_types(&self) -> syn::Result<Vec<syn::Type>> {
        let descs = self.active_field_descs()?;
        let mut results = Vec::new();
        let context = if self.uses_crate_paths { "local" } else { "external" };

        for (i, desc) in descs.iter().enumerate() {
            let rust_type = desc.rust_type_with_context(context).map_err(|e| {
                let field = &self.active_fields[i];
                syn::Error::new_spanned(&field.ty, format!("Failed to generate Rust type: {}", e))
            })?;
            results.push(rust_type);
        }

        Ok(results)
    }

    // Computed accessors for ephemeral fields
    pub fn ephemeral_field_names(&self) -> Vec<&Option<Ident>> { self.ephemeral_fields.iter().map(|f| &f.ident).collect() }
    pub fn ephemeral_field_types(&self) -> Vec<&Type> { self.ephemeral_fields.iter().map(|f| &f.ty).collect() }
    pub fn ephemeral_field_visibility(&self) -> Vec<&Visibility> { self.ephemeral_fields.iter().map(|f| &f.vis).collect() }

    /// Get the WASM wrapper name for a `Ref<T>` type (e.g., `Ref<Artist>` → `ArtistRef`).
    #[cfg(feature = "wasm")]
    pub fn wasm_wrapper_for_type(ty: &Type) -> Option<Ident> {
        if let Type::Path(type_path) = ty {
            let segment = type_path.path.segments.last()?;

            // Check if it's Ref<T>
            if segment.ident == "Ref" {
                if let syn::PathArguments::AngleBracketed(args) = &segment.arguments {
                    if let Some(syn::GenericArgument::Type(inner_type)) = args.args.first() {
                        // Extract the inner type name (e.g., "Artist" from Ref<Artist>)
                        if let Type::Path(inner_path) = inner_type {
                            let inner_name = inner_path.path.segments.last()?.ident.to_string();
                            return Some(format_ident!("{}Ref", inner_name));
                        }
                    }
                }
            }
        }
        None
    }

    /// Get fields that need WASM wrappers for their projected types (generics like Ref<T>)
    #[cfg(feature = "wasm")]
    pub fn ref_fields(&self) -> Vec<(&syn::Field, Ident)> {
        self.active_fields.iter().filter_map(|field| Self::wasm_wrapper_for_type(&field.ty).map(|wrapper| (field, wrapper))).collect()
    }

    /// Generate WASM getters for View - returns projected values (not active type wrappers).
    ///
    /// - `Ref<T>` → `TRef` (via `<T as WasmComponent>::RefWrapper`)
    /// - `Option<Ref<T>>` → `Option<TRef>`
    /// - Other → direct value
    ///
    /// Uses `__wasm_` prefix + `#[doc(hidden)]` to hide from Rust callers.
    #[cfg(feature = "wasm")]
    pub fn wasm_getters(&self) -> Vec<TokenStream> {
        let model_name = &self.name;
        let ref_field_names: std::collections::HashSet<_> =
            self.ref_fields().iter().map(|(f, _)| f.ident.as_ref().unwrap().to_string()).collect();

        // r() method - returns ModelRef for this model
        let r_method = quote! {
            #[doc(hidden)]
            #[wasm_bindgen(js_name = r)]
            pub fn __wasm_r(&self) -> <#model_name as ::ankurah::component::wasm::WasmComponent>::RefWrapper {
                self.r().into()
            }
        };

        let field_getters = self.active_fields.iter().map(|field| {
            let field_name = field.ident.as_ref().unwrap();
            let wasm_method_name = format_ident!("__wasm_{}", field_name);
            let is_ref = ref_field_names.contains(&field_name.to_string());

            let field_name_str = field_name.to_string();
            let model_name_str = model_name.to_string();

            if is_ref {
                // Ref<T> field: return RefModel wrapper
                let inner_model = Self::extract_ref_inner_type(&field.ty).expect("ref_fields should only contain Ref<T> types");
                quote! {
                    #[doc(hidden)]
                    #[wasm_bindgen(getter, js_name = #field_name)]
                    pub fn #wasm_method_name(&self) -> Result<<#inner_model as ::ankurah::component::wasm::WasmComponent>::RefWrapper, JsValue> {
                        ::ankurah::core::component::wasm_prop(self.#field_name(), #field_name_str, #model_name_str)
                            .map(|r| <#inner_model as ::ankurah::component::wasm::WasmComponent>::RefWrapper::from(r))
                    }
                }
            } else if let Some(inner_model) = Self::extract_option_ref_inner_type(&field.ty) {
                // Option<Ref<T>> field: return Option<RefModel>
                quote! {
                    #[doc(hidden)]
                    #[wasm_bindgen(getter, js_name = #field_name)]
                    pub fn #wasm_method_name(&self) -> Result<Option<<#inner_model as ::ankurah::component::wasm::WasmComponent>::RefWrapper>, JsValue> {
                        ::ankurah::core::component::wasm_prop(self.#field_name(), #field_name_str, #model_name_str)
                            .map(|opt| opt.map(|r| <#inner_model as ::ankurah::component::wasm::WasmComponent>::RefWrapper::from(r)))
                    }
                }
            } else {
                // Non-Ref field: simple wrapper
                let projected_type = &field.ty;
                quote! {
                    #[doc(hidden)]
                    #[wasm_bindgen(getter, js_name = #field_name)]
                    pub fn #wasm_method_name(&self) -> Result<#projected_type, JsValue> {
                        ::ankurah::core::component::wasm_prop(self.#field_name(), #field_name_str, #model_name_str)
                    }
                }
            }
        });

        std::iter::once(r_method).chain(field_getters).collect()
    }

    /// Extract the inner type from Ref<T>, returning the T as a syn::Type
    #[cfg(feature = "wasm")]
    fn extract_ref_inner_type(ty: &Type) -> Option<Type> {
        if let Type::Path(type_path) = ty {
            let segment = type_path.path.segments.last()?;
            if segment.ident == "Ref" {
                if let syn::PathArguments::AngleBracketed(args) = &segment.arguments {
                    if let Some(syn::GenericArgument::Type(inner_type)) = args.args.first() {
                        return Some(inner_type.clone());
                    }
                }
            }
        }
        None
    }

    /// Extract the inner model type from Option<Ref<T>>, returning T as a syn::Type
    #[cfg(feature = "wasm")]
    fn extract_option_ref_inner_type(ty: &Type) -> Option<Type> {
        if let Type::Path(type_path) = ty {
            let segment = type_path.path.segments.last()?;
            if segment.ident == "Option" {
                if let syn::PathArguments::AngleBracketed(args) = &segment.arguments {
                    if let Some(syn::GenericArgument::Type(inner_type)) = args.args.first() {
                        // inner_type is Ref<T>, extract T
                        return Self::extract_ref_inner_type(inner_type);
                    }
                }
            }
        }
        None
    }

    /// Generate UniFFI getter methods for View fields.
    /// Returns projected field values (String, i64, etc.) via the underlying View methods.
    /// Entity id fields return the EntityId and Ref objects that `IdBinding` describes, as the
    /// Input record takes them.
    /// Uses `uniffi_` prefix internally with `#[uniffi::method(name = "...")]` to expose
    /// with original field names, avoiding conflicts with core Rust methods.
    #[cfg(all(feature = "uniffi", not(feature = "wasm")))]
    pub fn uniffi_view_getters(&self) -> Vec<TokenStream> {
        use crate::component::uniffi::IdBinding;

        self.active_fields
            .iter()
            .map(|field| {
                let field_name = field.ident.as_ref().unwrap();
                let uniffi_method_name = format_ident!("uniffi_{}", field_name);
                let field_name_str = field_name.to_string();
                let projected_type = &field.ty;

                if let Some(id) = IdBinding::of(projected_type) {
                    let carried_type = id.carried_type();
                    let carried = id.to_carried(quote! { value });
                    quote! {
                        #[uniffi::method(name = #field_name_str)]
                        pub fn #uniffi_method_name(&self) -> Result<#carried_type, ::ankurah::property::PropertyError> {
                            self.#field_name().map(|value| #carried)
                        }
                    }
                } else {
                    // Regular field - return as-is
                    quote! {
                        #[uniffi::method(name = #field_name_str)]
                        pub fn #uniffi_method_name(&self) -> Result<#projected_type, ::ankurah::property::PropertyError> {
                            self.#field_name()
                        }
                    }
                }
            })
            .collect()
    }

    /// Generate model-scoped WASM wrappers for custom active types.
    ///
    /// "Custom" = NOT in `provided_wrapper_types` (e.g., `LWW<Ref<Session>>`).
    /// Scoped as `Connection_LWWRefSession` to prevent symbol collisions.
    pub fn custom_active_type_wrappers(&self) -> Vec<proc_macro2::TokenStream> {
        let mut wrappers = Vec::new();
        let mut seen_wrappers = std::collections::HashSet::new();
        let model_name = self.name.to_string();

        for field in self.active_fields().iter() {
            if let Some(backend_desc) = self.backend_registry.resolve_active_type(field) {
                // Only generate wrapper for custom types (not provided by backend)
                if !backend_desc.is_provided_type() {
                    // Use model-scoped name to avoid collisions across models
                    let wrapper_name = backend_desc.wrapper_type_name_for_component(&model_name);
                    // Avoid generating duplicate wrappers for same type within this model
                    if !seen_wrappers.contains(&wrapper_name) {
                        seen_wrappers.insert(wrapper_name);
                        let wrapper = backend_desc.wasm_wrapper("external", Some(&model_name));
                        wrappers.push(wrapper);
                    }
                }
            }
        }

        wrappers
    }

    /// Generate WASM getters for Mutable - returns active type wrappers (e.g., `Connection_LWWRefSession`).
    ///
    /// Unlike View getters (which return projected values), these return the wrapper itself
    /// so callers can use `.get()` and `.set()`.
    pub fn mutable_wasm_getters(&self) -> Vec<proc_macro2::TokenStream> {
        let mut getter_methods = Vec::new();
        let model_name = self.name.to_string();

        for field in self.active_fields().iter() {
            let field_name = field.ident.as_ref().unwrap();

            if let Some(backend_desc) = self.backend_registry.resolve_active_type(field) {
                // For provided types, use the standard path; for custom types, use model-scoped name
                let wrapper_type_path = if backend_desc.is_provided_type() {
                    backend_desc.wrapper_type_path("local")
                } else {
                    // Custom type: use model-scoped wrapper name
                    backend_desc.wrapper_type_name_for_component(&model_name)
                };

                // Parse the wrapper type path as a syn::Type
                let wrapper_type: syn::Type = match syn::parse_str(&wrapper_type_path) {
                    Ok(ty) => ty,
                    Err(_) => {
                        // Fallback: just use the wrapper name as an identifier
                        let wrapper_name = if backend_desc.is_provided_type() {
                            backend_desc.wrapper_type_name()
                        } else {
                            backend_desc.wrapper_type_name_for_component(&model_name)
                        };
                        syn::parse_str(&wrapper_name).unwrap_or_else(|_| {
                            syn::Type::Path(syn::TypePath { qself: None, path: syn::Path::from(quote::format_ident!("UnknownWrapper")) })
                        })
                    }
                };

                // Generate the WASM getter method name (prefixed to avoid conflicts)
                let wasm_method_name = quote::format_ident!("wasm_{}", field_name);

                let getter_method = quote::quote! {
                    #[wasm_bindgen(getter, js_name = #field_name)]
                    pub fn #wasm_method_name(&self) -> Result<#wrapper_type, JsValue> {
                        Ok(#wrapper_type(self.#field_name()?))
                    }
                };

                getter_methods.push(getter_method);
            }
        }

        getter_methods
    }
}

fn parse_component_options(attrs: &[syn::Attribute]) -> syn::Result<ComponentOptions> {
    let mut options = ComponentOptions::default();
    for attr in attrs {
        if !attr.path().is_ident("component") {
            continue;
        }
        attr.parse_nested_meta(|meta| {
            let key = meta.path.get_ident().map(|ident| ident.to_string()).unwrap_or_default();
            match key.as_str() {
                "base" => set_component_option(&mut options.base, component_option_str(&meta, "base")?, &meta, "base"),
                "label" => set_component_option(&mut options.label, component_option_str(&meta, "label")?, &meta, "label"),
                "system" => set_component_option(&mut options.system, component_option_str(&meta, "system")?, &meta, "system"),
                "id" => set_component_option(&mut options.explicit_id, component_option_str(&meta, "id")?, &meta, "id"),
                "mint" => set_component_option(&mut options.mint, component_option_str(&meta, "mint")?, &meta, "mint"),
                "no_ffi" => {
                    if !meta.input.is_empty() && meta.input.peek(syn::Token![=]) {
                        return Err(meta.error("#[component(no_ffi)] is a bare flag and does not take a value"));
                    }
                    if options.no_ffi {
                        return Err(meta.error("duplicate #[component(no_ffi)] option"));
                    }
                    options.no_ffi = true;
                    Ok(())
                }
                _ => Err(meta.error("unknown #[component(...)] option; expected `base`, `label`, `system`, `id`, `mint`, or `no_ffi`")),
            }
        })?;
    }
    Ok(options)
}

fn component_option_str(meta: &ParseNestedMeta<'_>, key: &str) -> syn::Result<String> {
    if !meta.input.peek(syn::Token![=]) {
        return Err(meta.error(format!("#[component({key} = ...)] expects a string literal")));
    }
    let value = meta.value()?;
    let literal = value
        .parse::<LitStr>()
        .map_err(|_| syn::Error::new_spanned(&meta.path, format!("#[component({key} = ...)] expects a string literal")))?;
    Ok(literal.value())
}

fn set_component_option(slot: &mut Option<String>, value: String, meta: &ParseNestedMeta<'_>, key: &str) -> syn::Result<()> {
    if slot.replace(value).is_some() {
        return Err(meta.error(format!("duplicate #[component({key} = ...)] option")));
    }
    Ok(())
}

fn get_component_flag(attrs: &Vec<syn::Attribute>, flag_name: &str) -> bool {
    attrs.iter().any(|attr| {
        attr.path().segments.iter().any(|seg| seg.ident == "component")
            && attr.meta.require_list().ok().and_then(|list| list.parse_args::<syn::Ident>().ok()).is_some_and(|ident| ident == flag_name)
    })
}

fn to_snake(ident: &str) -> String {
    let mut out = String::new();
    for (i, c) in ident.chars().enumerate() {
        if c.is_uppercase() && i > 0 {
            out.push('_');
        }
        out.push(c.to_ascii_lowercase());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_invalid_label_options() {
        for (attribute, expected) in [
            (quote! { #[component(label = "one", label = "two")] }, "duplicate"),
            (quote! { #[component(label = 42)] }, "string literal"),
            (quote! { #[component(system = "Model", label = "custom")] }, "cannot override"),
            (quote! { #[component(label = "_ankurah_custom")] }, "reserved"),
        ] {
            let input = syn::parse2(quote! { #attribute struct Example { title: String } }).unwrap();
            let error =
                ComponentDescription::parse(&input).and_then(|model| crate::component::schema::validate_schema_attrs(&model)).unwrap_err();
            assert!(error.to_string().contains(expected), "{error}");
        }
    }

    #[test]
    fn test_resolve_active_type() {
        let mystruct = quote! {
            #[derive(Component)]
            pub struct Entry {
                total: i32, // defaults to LWW for numbers
                #[active_type(LWW)]
                pub count: i32,
                #[active_type(LWW<i32>)]
                pub timestamp: i32,
                #[active_type(LWW)]
                pub added: String,
                #[active_type(LWW<String>)]
                pub ip_address: String,
                pub node_id: String, // defaults to YrsString for strings
                #[active_type(YrsString<String>)]
                pub description: String,
                pub complex: Complex,
            }
        };

        let derive_input: syn::DeriveInput = syn::parse2(mystruct).unwrap();
        let desc = ComponentDescription::parse(&derive_input).unwrap();

        let active_descs = desc.active_field_descs().unwrap();
        let active_types = desc.active_field_types().unwrap();

        // Test that all fields get resolved to active types
        assert_eq!(active_descs.len(), 8); // 8 fields

        // Test each field using the descriptors we already have
        let active_type_names = active_descs.iter().map(|desc| desc.rust_type_name().replace(" ", "")).collect::<Vec<String>>();
        let wrapper_type_paths = active_descs.iter().map(|desc| desc.get_wrapper_type_path()).collect::<Vec<String>>();

        assert_eq!(
            active_type_names,
            vec![
                "::ankurah::property::value::LWWMut<i32>",
                "::ankurah::property::value::LWWMut<i32>",
                "::ankurah::property::value::LWWMut<i32>",
                "::ankurah::property::value::LWWMut<String>",
                "::ankurah::property::value::LWWMut<String>",
                "::ankurah::property::value::YrsStringMut<String>",
                "::ankurah::property::value::YrsStringMut<String>",
                "::ankurah::property::value::LWWMut<Complex>" // Complex is assumed to be in scope
            ]
        );
        assert_eq!(
            wrapper_type_paths,
            vec![
                "::ankurah::property::value::lww::LWWi32",
                "::ankurah::property::value::lww::LWWi32",
                "::ankurah::property::value::lww::LWWi32",
                "::ankurah::property::value::lww::LWWString",
                "::ankurah::property::value::lww::LWWString",
                "::ankurah::property::value::yrs::YrsStringString",
                "::ankurah::property::value::yrs::YrsStringString",
                "LWWComplex", // Wrapper type for Complex is assumed to be in scope, generated by impl_wrapper_type!()
            ]
        );
    }
}
