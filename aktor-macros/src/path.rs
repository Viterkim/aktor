use proc_macro_crate::{FoundCrate, crate_name};
use proc_macro2::{Span, TokenStream};
use quote::quote;
use std::{env, sync::LazyLock};
use syn::{Ident, Path};

static DIRECT: LazyLock<bool> = LazyLock::new(|| {
    env::args_os().any(|arg| {
        arg.as_encoded_bytes().starts_with(b"aktor=")
            && std::path::Path::new(&arg)
                .file_name()
                .is_some_and(|file| file.as_encoded_bytes().starts_with(b"libaktor-"))
    })
});

pub fn aktor(overridden: Option<&Path>) -> syn::Result<TokenStream> {
    if let Some(path) = overridden {
        return Ok(quote!(#path));
    }

    // `crate_name` starts cargo (28 ms per crate). Check rustc's `--extern aktor=` first.
    if *DIRECT {
        return Ok(quote!(::aktor));
    }

    match crate_name("aktor") {
        Ok(FoundCrate::Itself) => Ok(quote!(::aktor)),
        Ok(FoundCrate::Name(name)) => {
            let name = syn::parse_str::<Ident>(&format!("r#{name}"))?;
            Ok(quote!(::#name))
        }
        Err(error) => Err(syn::Error::new(
            Span::call_site(),
            format!("could not find `aktor`: {error}; try #[aktor(crate = path)]"),
        )),
    }
}
