/// A query path's display components, before quoting or escaping.
pub trait Path {
    /// The component a parsed path names before `::`; resolved paths carry the property's identity instead.
    fn display_component(&self) -> Option<&str> { None }

    /// The property a parsed path gives by id rather than by name, rendered before any steps.
    fn display_property_id(&self) -> Option<crate::PropertyId> { None }

    /// Names to render separately; these are labels, not durable property identities.
    fn display_steps(&self) -> impl Iterator<Item = &str>;
}
