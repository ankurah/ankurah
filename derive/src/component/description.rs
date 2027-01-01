use ankurah_core_types::SystemComponent;
#[cfg(any(feature = "wasm", feature = "uniffi"))]
use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use syn::{meta::ParseNestedMeta, Data, DeriveInput, Fields, Ident, LitStr, Type, Visibility};

use crate::component::mint::Mint;

#[derive(Default)]
struct ComponentOptions {
    core_path: Option<syn::Path>,
    stream_path: Option<syn::Path>,
    system: Option<String>,
    mint: Option<String>,
    no_ffi: bool,
    no_core: bool,
    no_marker: bool,
    no_stream: bool,
    must_understand: bool,
}

/// Encapsulates all the parsed information about a model and provides clean accessors
pub struct ComponentDescription {
    // Basic identifiers
    name: Ident,
    pub(crate) generated_visibility: Visibility,

    // Field collections - only store what we actually parsed
    active_fields: Vec<syn::Field>,
    ephemeral_fields: Vec<syn::Field>,

    // Backend manager for configuration lookup
    pub(crate) backend_registry: crate::component::backend_registry::BackendRegistry,

    core_path: Option<syn::Path>,
    core_types_path: syn::Path,
    #[cfg(feature = "stream")]
    stream_path: Option<syn::Path>,
    no_ffi: bool,
    no_marker: bool,
    must_understand: bool,
    pub(super) definition: Definition,
}

pub(super) enum Definition {
    System(SystemComponent),
    Minted(Mint),
    /// Editors such as rust-analyzer can expand the API without a source path.
    SourceUnknown(String),
}

impl ComponentDescription {
    /// Parse a DeriveInput and create a ComponentDescription
    pub fn parse(input: &DeriveInput, facade: Option<crate::Features>, declared_in: Option<&std::path::Path>) -> syn::Result<Self> {
        let name = input.ident.clone();
        let options = parse_component_options(&input.attrs)?;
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
            if let Some(attr) = field.attrs.iter().find(|attr| attr.path().is_ident("property")) {
                return Err(syn::Error::new_spanned(attr, "the mint defines property identities and names; remove this attribute"));
            }
            if get_component_flag(&field.attrs, "ephemeral") {
                ephemeral_fields.push(field);
            } else {
                active_fields.push(field);
            }
        }

        let backend_registry = crate::component::backend_registry::BackendRegistry::new()?;

        let features = facade.unwrap_or(crate::Features {
            core: cfg!(feature = "core"),
            stream: cfg!(feature = "stream"),
            ffi: cfg!(any(feature = "wasm", feature = "uniffi")),
        });
        let core_path = options.core_path.filter(|_| features.core);
        let stream_path = options.stream_path.filter(|_| features.stream);
        // A direct consumer that names its runtimes may not have the facade.
        let use_facade = facade.is_some() || (core_path.is_none() && stream_path.is_none());
        let core_types_path = match core_path.as_ref().or(stream_path.as_ref()) {
            Some(path) => syn::parse_quote!(#path::types),
            None => syn::parse_quote!(::ankurah::types),
        };
        let core_path = core_path.or_else(|| (use_facade && features.core && !options.no_core).then(|| syn::parse_quote!(::ankurah::core)));
        #[cfg(feature = "stream")]
        let stream_path =
            stream_path.or_else(|| (use_facade && features.stream && !options.no_stream).then(|| syn::parse_quote!(::ankurah::stream)));
        let definition = match (options.system, options.mint) {
            (Some(_), Some(_)) => return Err(syn::Error::new_spanned(&name, "a system component cannot also declare a mint")),
            (Some(variant), None) => Definition::System(SystemComponent::from_variant_name(&variant).ok_or_else(|| {
                syn::Error::new_spanned(&name, format!("#[component(system = {variant:?})] is not a built-in system model"))
            })?),
            (None, file) => {
                let file = file.unwrap_or_else(|| format!("{}.evpack", crate::to_snake_case(&name.to_string())));
                match declared_in {
                    Some(source) => Definition::Minted(
                        Mint::read(&file, source, |path| missing_mint(path, &name, &active_fields, &backend_registry))
                            .map_err(|error| syn::Error::new_spanned(&name, format!("cannot load mint {file:?} for {name}: {error}")))?,
                    ),
                    None => Definition::SourceUnknown(file),
                }
            }
        };

        // Generated types live one module deeper than the component.
        let generated_visibility = match &input.vis {
            Visibility::Inherited => syn::parse_quote!(pub(super)),
            Visibility::Restricted(vis) if vis.path.is_ident("self") => syn::parse_quote!(pub(super)),
            Visibility::Restricted(vis) if vis.path.segments[0].ident == "super" => {
                let path = &vis.path;
                syn::parse_quote!(pub(in super::#path))
            }
            vis => vis.clone(),
        };

        Ok(Self {
            name,
            generated_visibility,
            active_fields,
            ephemeral_fields,
            backend_registry,
            no_ffi: !features.ffi || !use_facade || options.no_ffi || core_path.is_none(),
            no_marker: options.no_marker,
            core_path,
            core_types_path,
            #[cfg(feature = "stream")]
            stream_path,
            must_understand: options.must_understand,
            definition,
        })
    }

    // Basic identifier accessors
    pub fn name(&self) -> &Ident { &self.name }
    pub fn collection_str(&self) -> String {
        match &self.definition {
            Definition::System(model) => {
                format!("{}{}", crate::component::RESERVED_COLLECTION_PREFIX, crate::to_snake_case((*model).into()))
            }
            Definition::Minted(mint) => mint.label.clone(),
            Definition::SourceUnknown(_) => self.name.to_string().to_lowercase(),
        }
    }
    /// The path to `ankurah_core` when generating Core views and mutables.
    pub fn core_path(&self) -> Option<&syn::Path> { self.core_path.as_ref() }
    /// The Core Types re-export on the facade or the explicitly configured crate.
    pub fn core_types_path(&self) -> &syn::Path { &self.core_types_path }
    /// The path to `ankurah_stream` when generating stream views.
    #[cfg(feature = "stream")]
    pub fn stream_path(&self) -> Option<&syn::Path> { self.stream_path.as_ref() }
    /// Whether typed reads of a stream entity must include this component when present.
    pub fn must_understand(&self) -> bool { self.must_understand }
    /// Whether to omit WASM and UniFFI bindings.
    pub fn no_ffi(&self) -> bool { self.no_ffi }
    /// Whether to omit the same-name constant for MEMBEROF.
    pub fn no_marker(&self) -> bool { self.no_marker }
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
    /// Preserve the property getter when a field has the name of a view helper.
    pub fn view_helper(&self, name: &str, fallback: &str) -> Ident {
        let mut candidate = name.to_owned();
        while self.active_fields.iter().any(|f| f.ident.as_ref().is_some_and(|id| id == candidate.as_str())) {
            candidate = if candidate == name { fallback.to_owned() } else { format!("{candidate}_") };
        }
        format_ident!("{}", candidate)
    }

    pub fn active_field_names(&self) -> Vec<&Option<Ident>> { self.active_fields.iter().map(|f| &f.ident).collect() }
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
        let Some(core) = self.core_path() else { return Ok(Vec::new()) };
        let descs = self.active_field_descs()?;
        let mut results = Vec::new();

        for (i, desc) in descs.iter().enumerate() {
            let rust_type = desc.rust_type(core).map_err(|e| {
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

    // Bindings return plain refs. Read those directly to avoid capturing and then dropping a lookup.
    #[cfg(any(feature = "wasm", feature = "uniffi"))]
    fn binding_getter(index: usize, field: &syn::Field) -> TokenStream {
        let name = &field.ident;
        let ty = &field.ty;
        if referenced_component(ty).is_some() {
            quote! {{ self.track(); __ANKURAH_COMPONENT_PROPERTIES[#index].read::<#ty>(&self.entity) }}
        } else {
            quote! { self.#name() }
        }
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

        let field_getters = self.active_fields.iter().enumerate().map(|(index, field)| {
            let field_name = field.ident.as_ref().unwrap();
            let wasm_method_name = format_ident!("__wasm_{}", field_name);
            let is_ref = ref_field_names.contains(&field_name.to_string());

            let field_name_str = field_name.to_string();
            let model_name_str = model_name.to_string();

            let read = Self::binding_getter(index, field);
            if is_ref {
                // Ref<T> field: return ComponentRef wrapper
                let (inner_model, _) = referenced_component(&field.ty).expect("ref_fields should only contain Ref<T> types");
                quote! {
                    #[doc(hidden)]
                    #[wasm_bindgen(getter, js_name = #field_name)]
                    pub fn #wasm_method_name(&self) -> Result<<#inner_model as ::ankurah::component::wasm::WasmComponent>::RefWrapper, JsValue> {
                        ::ankurah::core::component::wasm_prop(#read, #field_name_str, #model_name_str)
                            .map(|r| <#inner_model as ::ankurah::component::wasm::WasmComponent>::RefWrapper::from(r))
                    }
                }
            } else if let Some((inner_model, true)) = referenced_component(&field.ty) {
                // Option<Ref<T>> field: return Option<ComponentRef>
                quote! {
                    #[doc(hidden)]
                    #[wasm_bindgen(getter, js_name = #field_name)]
                    pub fn #wasm_method_name(&self) -> Result<Option<<#inner_model as ::ankurah::component::wasm::WasmComponent>::RefWrapper>, JsValue> {
                        ::ankurah::core::component::wasm_prop(#read, #field_name_str, #model_name_str)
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
                        ::ankurah::core::component::wasm_prop(#read, #field_name_str, #model_name_str)
                    }
                }
            }
        });

        std::iter::once(r_method).chain(field_getters).collect()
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
            .enumerate()
            .map(|(index, field)| {
                let field_name = field.ident.as_ref().unwrap();
                let uniffi_method_name = format_ident!("uniffi_{}", field_name);
                let read = Self::binding_getter(index, field);
                let field_name_str = field_name.to_string();
                let projected_type = &field.ty;

                if let Some(id) = IdBinding::of(projected_type) {
                    let carried_type = id.carried_type();
                    let carried = id.to_carried(quote! { value });
                    quote! {
                        #[uniffi::method(name = #field_name_str)]
                        pub fn #uniffi_method_name(&self) -> Result<#carried_type, ::ankurah::property::PropertyAccessError> {
                            #read.map(|value| #carried)
                        }
                    }
                } else {
                    // Regular field - return as-is
                    quote! {
                        #[uniffi::method(name = #field_name_str)]
                        pub fn #uniffi_method_name(&self) -> Result<#projected_type, ::ankurah::property::PropertyAccessError> {
                            #read
                        }
                    }
                }
            })
            .collect()
    }

    /// Emit each component-specific wrapper once, even when fields share a type.
    #[cfg(any(feature = "wasm", feature = "uniffi"))]
    pub fn custom_active_type_wrappers(&self) -> Vec<TokenStream> {
        let core = self.core_path().expect("Core mutable");
        let mut seen = std::collections::HashSet::new();
        let model = self.name.to_string();
        self.active_fields
            .iter()
            .filter_map(|field| self.backend_registry.resolve_active_type(field))
            .filter(|desc| !desc.is_provided_type() && seen.insert(desc.wrapper_type_name()))
            .map(|desc| desc.wrapper(core, Some(&model)))
            .collect()
    }

    #[cfg(feature = "wasm")]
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
                let wrapper_type = backend_desc.wrapper_type(self.core_path().expect("Core mutable"), &model_name);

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

fn missing_mint(
    path: &std::path::Path,
    name: &Ident,
    fields: &[syn::Field],
    backends: &crate::component::backend_registry::BackendRegistry,
) -> String {
    use ankurah_core_types::{EntityId, Property};

    let mut command = format!("evpack mint --label '<label>' --name {name}");
    for field in fields {
        let field_name = field.ident.as_ref().expect("named field").to_string().to_lowercase();
        let active = backends.resolve_active_type(field);
        let backend = active.as_ref().map_or("<backend>", |desc| desc.backend_config.backend_name.as_str());
        let (ty, optional) = match generic_argument(&field.ty, "Option") {
            Some(inner) => (inner, ":optional"),
            None => (&field.ty, ""),
        };
        // A derive sees the written type, so leave aliases and custom properties for the author.
        let value_type = match quote!(#ty).to_string().replace(' ', "").as_str() {
            "String" => String::VALUE_TYPE,
            "bool" => bool::VALUE_TYPE,
            "i16" => i16::VALUE_TYPE,
            "i32" => i32::VALUE_TYPE,
            "i64" => i64::VALUE_TYPE,
            "f64" => f64::VALUE_TYPE,
            "Vec<u8>" => Vec::<u8>::VALUE_TYPE,
            "EntityId" => EntityId::VALUE_TYPE,
            _ if generic_argument(ty, "Ref").is_some() => EntityId::VALUE_TYPE,
            _ => "<value-type>",
        };
        command.push_str(&format!(" --property '{field_name}:{backend}:{value_type}{optional}'"));
    }
    let output = path.to_string_lossy().replace('\'', "'\\''");
    format!(
        "no file at {}\nMinting creates new component and property IDs.\nTo create a new mint, replace the placeholders and run:\n  {command} --out '{output}'",
        path.display()
    )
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
                "core_path" | "stream_path" => {
                    let slot = if key == "core_path" { &mut options.core_path } else { &mut options.stream_path };
                    let path = meta.value()?.parse::<LitStr>()?.parse()?;
                    set_component_option(slot, path, &meta, &key)
                }
                "label" | "id" => Err(meta.error("the component definition supplies its label and ID; remove this option")),
                "system" => set_component_option(&mut options.system, component_option_str(&meta, "system")?, &meta, "system"),
                "mint" => set_component_option(&mut options.mint, component_option_str(&meta, "mint")?, &meta, "mint"),
                "no_ffi" | "no_core" | "no_marker" | "no_stream" | "must_understand" => {
                    if !meta.input.is_empty() && meta.input.peek(syn::Token![=]) {
                        return Err(meta.error(format!("#[component({key})] is a bare flag and does not take a value")));
                    }
                    let flag = match key.as_str() {
                        "no_core" => &mut options.no_core,
                        "no_marker" => &mut options.no_marker,
                        "no_stream" => &mut options.no_stream,
                        "must_understand" => &mut options.must_understand,
                        _ => &mut options.no_ffi,
                    };
                    if *flag {
                        return Err(meta.error(format!("duplicate #[component({key})] option")));
                    }
                    *flag = true;
                    Ok(())
                }
                _ => Err(meta.error("unknown #[component(...)] option; expected `core_path`, `stream_path`, `system`, `mint`, `no_core`, `no_marker`, `no_stream`, `no_ffi`, or `must_understand`")),
            }
        })?;
    }
    if let (true, Some(path)) = (options.no_core, &options.core_path) {
        return Err(syn::Error::new_spanned(path, "`core_path` conflicts with `no_core`"));
    }
    if let (true, Some(path)) = (options.no_stream, &options.stream_path) {
        return Err(syn::Error::new_spanned(path, "`stream_path` conflicts with `no_stream`"));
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

fn set_component_option<T>(slot: &mut Option<T>, value: T, meta: &ParseNestedMeta<'_>, key: &str) -> syn::Result<()> {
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

/// The component `T` that a `Ref<T>` or `Option<Ref<T>>` field refers to, and whether the field is optional.
/// Detection reads the written type, so a type alias of either reads as a plain value.
pub(crate) fn referenced_component(ty: &Type) -> Option<(&Type, bool)> {
    match generic_argument(ty, "Option") {
        Some(inner) => generic_argument(inner, "Ref").map(|target| (target, true)),
        None => generic_argument(ty, "Ref").map(|target| (target, false)),
    }
}

/// The type argument of `ty` when `ty` is the generic type `name`, such as `T` in `Option<T>`
pub(crate) fn generic_argument<'a>(ty: &'a Type, name: &str) -> Option<&'a Type> {
    let Type::Path(path) = ty else { return None };
    let segment = path.path.segments.last()?;
    match &segment.arguments {
        syn::PathArguments::AngleBracketed(args) if segment.ident == name => match args.args.first() {
            Some(syn::GenericArgument::Type(argument)) => Some(argument),
            _ => None,
        },
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_invalid_component_options() {
        for (attribute, expected) in [
            (quote! { #[component(no_core, core_path = "crate")] }, "conflicts"),
            (quote! { #[component(no_stream, stream_path = "crate")] }, "conflicts"),
            (quote! { #[component(no_core, no_core)] }, "duplicate"),
            (quote! { #[component(no_marker, no_marker)] }, "duplicate"),
            (quote! { #[component(no_marker = true)] }, "bare flag"),
            (quote! { #[component(no_stream = true)] }, "bare flag"),
            (quote! { #[component(portable)] }, "unknown"),
            (quote! { #[component(stream)] }, "unknown"),
            (quote! { #[component(core_path = "a", core_path = "b")] }, "duplicate"),
            (quote! { #[component(mint = "one", mint = "two")] }, "duplicate"),
            (quote! { #[component(mint = 42)] }, "string literal"),
            (quote! { #[component(system = "Model", mint = "custom.evpack")] }, "cannot also declare a mint"),
            (quote! { #[component(label = "custom")] }, "supplies its label and ID"),
            (quote! { #[component(id = "custom")] }, "supplies its label and ID"),
        ] {
            let input = syn::parse2(quote! { #attribute struct Example { title: String } }).unwrap();
            let error = ComponentDescription::parse(&input, None, None).err().unwrap();
            assert!(error.to_string().contains(expected), "{error}");
        }
    }

    #[test]
    fn missing_mint_reports_the_default_or_overridden_path() {
        for (attribute, file) in
            [(quote! {}, "application_seed.evpack"), (quote! { #[component(mint = "seeds/app.evpack")] }, "seeds/app.evpack")]
        {
            let input = syn::parse2(quote! {
                #attribute struct ApplicationSeed {
                    name: String,
                    #[active_type(LWW)] title: String,
                    year: Option<i64>,
                    category: Custom,
                    #[component(ephemeral)] cached: bool,
                }
            })
            .unwrap();
            let error = ComponentDescription::parse(&input, None, Some(std::path::Path::new("src/lib.rs"))).err().unwrap().to_string();
            assert!(error.contains("Minting creates new component and property IDs"), "{error}");
            assert!(error.contains("evpack mint --label '<label>' --name ApplicationSeed"), "{error}");
            assert!(
                error.contains("--property 'name:yrs:string' --property 'title:lww:string' --property 'year:lww:i64:optional'"),
                "{error}"
            );
            assert!(error.contains("--property 'category:lww:<value-type>' --out '"), "{error}");
            assert!(error.ends_with(&format!("{file}'")), "{error}");
            assert!(!error.contains("cached"), "{error}");
        }
    }

    #[test]
    fn refuses_property_ids_and_rename_hints() {
        for option in [quote!(id = "custom"), quote!(renamed_from = "title")] {
            let input = syn::parse_quote! { struct Artist { #[property(#option)] name: String } };
            let error = ComponentDescription::parse(&input, None, None).err().unwrap();
            assert!(error.to_string().contains("the mint defines property identities"), "{error}");
        }
    }

    #[test]
    fn test_resolve_active_type() {
        let mystruct = quote! {
            #[derive(Component)]
            #[component(core_path = "::ankurah::core")]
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
        let desc =
            ComponentDescription::parse(&derive_input, Some(crate::Features { core: true, stream: false, ffi: false }), None).unwrap();

        let active_descs = desc.active_field_descs().unwrap();
        let active_types = desc.active_field_types().unwrap();

        // Test that all fields get resolved to active types
        assert_eq!(active_descs.len(), 8); // 8 fields
        assert_eq!(active_types.len(), active_descs.len());

        // Test each field using the descriptors we already have
        let active_type_names = active_types.iter().map(|ty| quote!(#ty).to_string().replace(" ", "")).collect::<Vec<_>>();
        let wrapper_type_paths = active_descs
            .iter()
            .map(|field| field.wrapper_type(desc.core_path().unwrap(), "Entry").to_string().replace(' ', ""))
            .collect::<Vec<_>>();

        assert_eq!(
            active_type_names,
            vec![
                "::ankurah::core::property::value::LWWMut<i32>",
                "::ankurah::core::property::value::LWWMut<i32>",
                "::ankurah::core::property::value::LWWMut<i32>",
                "::ankurah::core::property::value::LWWMut<String>",
                "::ankurah::core::property::value::LWWMut<String>",
                "::ankurah::core::property::value::YrsStringMut<String>",
                "::ankurah::core::property::value::YrsStringMut<String>",
                "::ankurah::core::property::value::LWWMut<Complex>" // Complex is assumed to be in scope
            ]
        );
        assert_eq!(
            wrapper_type_paths,
            vec![
                "::ankurah::core::property::value::lww::LWWi32",
                "::ankurah::core::property::value::lww::LWWi32",
                "::ankurah::core::property::value::lww::LWWi32",
                "::ankurah::core::property::value::lww::LWWString",
                "::ankurah::core::property::value::lww::LWWString",
                "::ankurah::core::property::value::yrs::YrsStringString",
                "::ankurah::core::property::value::yrs::YrsStringString",
                "Entry_LWWComplex",
            ]
        );
    }
}
