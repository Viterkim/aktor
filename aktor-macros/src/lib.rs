#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]

mod generate;
mod input;
mod names;
mod path;
mod signature;

use proc_macro::TokenStream;
use quote::quote;

/// Put `#[aktor]` on a `fn` or `async fn` with `&State` or `&mut State` as its first argument.
/// Pass a handle to queue the call or the state to run it directly. Use `.await` on either to get the result.
///
/// You can use `role = Type`, `worker`, `remote`, `name = "..."` and `crate = path`.
///
/// Put `#[aktor(worker)]` or `#[aktor(remote)]` above the derives on the state.
/// The macro replaces it with an empty enum on the page or client so you can leave out the field dependencies.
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
