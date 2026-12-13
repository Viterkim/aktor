use proc_macro2::Group;
use syn::{Ident, Pat, Path, Signature, Type};

pub mod attributes;
pub mod impls;
pub mod parse;

pub struct Options {
    pub crate_path: Option<Path>,
    pub role: Option<Path>,
    pub name: Option<syn::LitStr>,
    pub remote: bool,
    pub worker: bool,
    pub latest: bool,
}

pub struct Argument {
    pub pattern: Pat,
}

pub struct State {
    pub pattern: Pat,
    pub ty: Type,
    pub mutable: bool,
}

pub struct Function {
    pub attributes: Vec<syn::Attribute>,
    pub visibility: syn::Visibility,
    pub signature: Signature,
    pub body: Group,
    pub state: State,
    pub inputs: Vec<Argument>,
}
