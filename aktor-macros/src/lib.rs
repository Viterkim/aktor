#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]

mod generate;
mod input;
mod names;
mod path;
mod signature;

use proc_macro::TokenStream;
use quote::quote;

/// Makes a `fn` or `async fn` callable through an actor handle.
/// Declare the first argument as `&State` or `&mut State`. At the call site, pass a handle
/// to queue the call or a state reference to run the function directly. Use `.await` in both cases.
///
/// You can use `role = Type`, `worker`, `remote`, `name = "..."` and `crate = path`.
///
/// Put `#[aktor(worker)]` or `#[aktor(remote)]` above the derives on the state.
/// The macro generates an empty enum in place of the state type on the page or client.
/// That way you can omit the dependencies for the state fields.
/// Use the same attribute on an `impl` to omit its methods.
#[proc_macro_attribute]
pub fn aktor(options: TokenStream, item: TokenStream) -> TokenStream {
    match expand(options, item.clone()) {
        Ok(tokens) => tokens.into(),
        Err(error) => {
            let error = error.to_compile_error();
            let original = generate::original_item(item.into());
            quote!(#error #original).into()
        }
    }
}

fn expand(options: TokenStream, item: TokenStream) -> syn::Result<proc_macro2::TokenStream> {
    let options = syn::parse(options)?;

    match syn::parse(item)? {
        input::Item::Function(function) => generate::expand(options, function),
        input::Item::State(state) => generate::expand_state(options, state),
        input::Item::Impl(item) => generate::expand_impl(options, &item),
    }
}
