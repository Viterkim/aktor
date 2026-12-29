pub mod body;
pub mod impls;
pub mod prepare;
pub use body::{has_macro, hint_type, run, tuple, with_hint};
pub use prepare::{
    arguments, export_generics, name_impl_traits, normalize_lifetimes, require_static_types,
    retain_method_lifetimes, without_static,
};
use proc_macro2::TokenStream;
use std::collections::HashSet;
use syn::{
    Type, TypeParam, parse_quote,
    visit_mut::{self, VisitMut},
};

pub struct Inputs<'a> {
    pub reserved: &'a mut HashSet<String>,
    pub name: String,
    pub parameters: Vec<TypeParam>,
}
