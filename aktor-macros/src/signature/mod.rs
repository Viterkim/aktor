use proc_macro2::TokenStream;
use std::collections::HashSet;
use syn::{
    Type, TypeParam, parse_quote,
    visit_mut::{self, VisitMut},
};

pub mod body;
pub mod impls;
pub mod prepare;
pub use body::{has_macro, hinted, run, tuple, with_hint};
pub use prepare::{
    arguments, generics, normalize, normalize_lifetimes, only_lifetimes, own_parameters_static,
    without_static,
};

pub struct Inputs<'a> {
    pub reserved: &'a mut HashSet<String>,
    pub name: String,
    pub parameters: Vec<TypeParam>,
}
