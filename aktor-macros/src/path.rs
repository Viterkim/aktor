use proc_macro_crate::{FoundCrate, crate_name};
use proc_macro2::{Span, TokenStream};
use quote::quote;
use syn::{Ident, Path};

pub fn data(overridden: Option<Path>) -> syn::Result<TokenStream> {
    if overridden.is_none()
        && let Ok(found) = crate_name("aktor-data")
    {
        return resolve(found, quote!(::aktor_data));
    }

    find(overridden, "`aktor-data` or `aktor`")
}

pub fn aktor(overridden: Option<Path>) -> syn::Result<TokenStream> {
    find(overridden, "`aktor`")
}

fn find(overridden: Option<Path>, wanted: &str) -> syn::Result<TokenStream> {
    if let Some(path) = overridden {
        return Ok(quote!(#path));
    }

    match crate_name("aktor") {
        Ok(found) => resolve(found, quote!(::aktor)),
        Err(error) => Err(syn::Error::new(
            Span::call_site(),
            format!("could not find {wanted}: {error}; try #[aktor(crate = path)]"),
        )),
    }
}

fn resolve(found: FoundCrate, itself: TokenStream) -> syn::Result<TokenStream> {
    match found {
        FoundCrate::Itself => Ok(itself),
        FoundCrate::Name(name) => {
            let name = syn::parse_str::<Ident>(&format!("r#{name}"))?;
            Ok(quote!(::#name))
        }
    }
}
