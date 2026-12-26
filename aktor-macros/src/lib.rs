#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]

mod generate;
mod input;
mod names;
mod path;
mod signature;

use proc_macro::TokenStream;
use quote::quote;

/// Use `#[aktor]` on a function with `&State` or `&mut State` so you can `.await` the call on a handle or on the state itself.
/// A plain `fn` can't wait in the middle, take an `async fn` when it has to.
///
/// You can use `role = Type`, `worker`, `remote`, `name = "..."` and `crate = path`.
///
/// `#[aktor(worker)]` and `#[aktor(remote)]` also go on the struct your actor owns. The page, or a client that only calls,
/// gets an empty type with that name, so it doesn't need your fields or their crates. Put it above your derives,
/// they'd look for the fields there. On an `impl` for that struct it leaves out your own methods too.
#[proc_macro_attribute]
pub fn aktor(options: TokenStream, item: TokenStream) -> TokenStream {
    match expand(options, item.clone()) {
        Ok(tokens) => tokens.into(),
        Err(error) => {
            let error = error.to_compile_error();
            let kept = generate::kept(item.into());
            quote!(#error #kept).into()
        }
    }
}

fn expand(options: TokenStream, item: TokenStream) -> syn::Result<proc_macro2::TokenStream> {
    let options = syn::parse(options)?;

    match syn::parse(item)? {
        input::Item::Function(function) => generate::expand(options, function),
        input::Item::State(state) => generate::expand_state(options, &state),
        input::Item::Impl(written) => generate::expand_impl(options, &written),
    }
}
