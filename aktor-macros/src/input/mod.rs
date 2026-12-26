use proc_macro2::{Group, TokenStream};
use syn::{Ident, Path, Signature, Type};

pub mod attributes;
pub mod impls;
pub mod parse;

pub struct Options {
    pub crate_path: Option<Path>,
    pub role: Option<Path>,
    pub name: Option<syn::LitStr>,
    pub remote: bool,
    pub worker: bool,
}

pub enum Item {
    Function(Function),
    State(OwnedState),
    Impl(syn::ItemImpl),
}

pub struct OwnedState {
    pub attributes: Vec<syn::Attribute>,
    pub visibility: syn::Visibility,
    pub name: Ident,
    pub written: TokenStream,
}

pub struct Function {
    pub attributes: Vec<syn::Attribute>,
    pub visibility: syn::Visibility,
    pub signature: Signature,
    pub body: Group,
}
