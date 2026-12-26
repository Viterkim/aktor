use proc_macro2::{Span, TokenStream, TokenTree};
use quote::ToTokens;
use std::collections::HashSet;
use syn::{Ident, Lifetime, Signature, ext::IdentExt};

pub struct Names {
    pub state: Ident,
    pub target: Ident,
    pub mode: Ident,
    pub role: Ident,
    pub export: Ident,
    pub any_role: Ident,
    pub future: Lifetime,
    pub reserved: HashSet<String>,
}
impl Names {
    pub fn new(signature: &Signature, extra: TokenStream) -> Self {
        let mut reserved = HashSet::new();

        collect(signature.to_token_stream(), &mut reserved);
        collect(extra, &mut reserved);

        let export = format!("__aktor_{}", signature.ident.unraw());
        let any_role = format!("__AktorFn_{}", signature.ident.unraw());

        Self {
            state: binding(&mut reserved, "__aktor_state"),
            target: binding(&mut reserved, "__AktorTarget"),
            mode: binding(&mut reserved, "__AktorMode"),
            role: binding(&mut reserved, "__AktorRole"),
            export: binding(&mut reserved, &export),
            any_role: binding(&mut reserved, &any_role),
            future: Lifetime {
                apostrophe: Span::mixed_site(),
                ident: binding(&mut reserved, "__aktor_future"),
            },
            reserved,
        }
    }
}

/// `str::latest(..)` needs a type called `str`, and then every `&str` below the function means that one.
pub fn free_of_types(name: &Ident) -> syn::Result<()> {
    const PRIMITIVES: [&str; 17] = [
        "bool", "char", "str", "u8", "u16", "u32", "u64", "u128", "usize", "i8", "i16", "i32",
        "i64", "i128", "isize", "f32", "f64",
    ];

    if PRIMITIVES.iter().any(|primitive| name.unraw() == primitive) {
        return Err(syn::Error::new_spanned(
            name,
            format!(
                "`{name}` is a type, and this function would replace it in the whole module. Give it another name"
            ),
        ));
    }

    Ok(())
}

pub fn collect(tokens: TokenStream, reserved: &mut HashSet<String>) {
    for token in tokens {
        match token {
            TokenTree::Ident(ident) => {
                reserved.insert(ident.unraw().to_string());
            }
            TokenTree::Group(group) => collect(group.stream(), reserved),
            TokenTree::Punct(_) | TokenTree::Literal(_) => {}
        }
    }
}

pub fn binding(reserved: &mut HashSet<String>, base: &str) -> Ident {
    let mut name = base.to_owned();

    while reserved.contains(&name) {
        name.insert(0, '_');
    }

    let ident = Ident::new(&name, Span::mixed_site());

    reserved.insert(name);
    ident
}
