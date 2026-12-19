#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]

mod data;
mod generate;
mod input;
mod names;
mod path;
mod signature;
mod worker;

use proc_macro::TokenStream;
use syn::parse_macro_input;

/// Use `#[aktor]` on an `async fn` with `&State` or `&mut State` so you can `.await` the call on a handle or on the state itself.
///
/// You can use `role = Type`, `latest`, `worker`, `remote`, `name = "..."` and `crate = path`.
#[proc_macro_attribute]
pub fn aktor(options: TokenStream, item: TokenStream) -> TokenStream {
    let options = parse_macro_input!(options as input::Options);
    let function = parse_macro_input!(item as input::Function);

    match generate::expand(options, function) {
        Ok(tokens) => tokens.into(),
        Err(error) => error.to_compile_error().into(),
    }
}

/// Use `#[derive(AktorData)]` on types you send with `aktor-data`, browser workers or `aktor-remote`.
///
/// You can use `#[aktor(skip)]` and `#[aktor(max_len = N)]` on fields, `#[aktor(bound = "...")]` and `#[aktor(crate = path)]` on the type.
#[proc_macro_derive(AktorData, attributes(aktor))]
pub fn data(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as syn::DeriveInput);

    match data::expand(input) {
        Ok(tokens) => tokens.into(),
        Err(error) => error.to_compile_error().into(),
    }
}
