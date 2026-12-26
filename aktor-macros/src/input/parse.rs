use super::*;
use crate::signature::prepare::static_lifetimes;
use proc_macro2::Span;
use syn::{
    FnArg,
    spanned::Spanned,
    visit::{self, Visit},
};

pub fn state(ty: &Type) -> syn::Result<&syn::TypeReference> {
    let Type::Reference(reference) = ty else {
        return Err(syn::Error::new(
            ty.span(),
            "actor state must be &T or &mut T",
        ));
    };

    if let Some(lifetime) = &reference.lifetime
        && lifetime.ident == "static"
    {
        return Err(syn::Error::new(
            lifetime.span(),
            "actor state is borrowed for one call, remove the 'static lifetime from the state reference",
        ));
    }

    let mut borrowed = References::default();
    borrowed.visit_type(&reference.elem);

    if let Some(lifetime) = borrowed.found {
        return Err(syn::Error::new(
            lifetime.span(),
            "actor state must be 'static, the actor owns it for as long as it runs",
        ));
    }

    Ok(reference)
}

pub fn validate(signature: &Signature, wire: bool) -> syn::Result<()> {
    if let Some(constness) = &signature.constness {
        return Err(syn::Error::new(
            constness.span,
            "#[aktor] functions can't be const",
        ));
    }
    if let syn::Safety::Unsafe(unsafety) = &signature.safety {
        return Err(syn::Error::new(
            unsafety.span,
            "#[aktor] functions must be safe",
        ));
    }

    let message = "worker and remote calls need a concrete signature, replace this generic parameter with a concrete type";
    if wire
        && let Some(param) = signature
            .generics
            .params
            .iter()
            .find(|p| !matches!(p, syn::GenericParam::Lifetime(_)))
    {
        return Err(syn::Error::new_spanned(param, message));
    }

    let mut references = References {
        bound: static_lifetimes(&signature.generics),
        ..References::default()
    };
    let mut opaque = Opaque(None);
    for (index, argument) in signature.inputs.iter().enumerate() {
        let FnArg::Typed(argument) = argument else {
            return Err(syn::Error::new(
                argument.span(),
                "actor functions cannot take self",
            ));
        };
        if let Some(attribute) = argument.attrs.first() {
            let path = attribute.path();
            let instead = if path.is_ident("cfg") || path.is_ident("cfg_attr") {
                "an argument can't depend on a `cfg` here, write the function once for each and put the `cfg` on those"
            } else {
                "an argument can't have attributes here, put it on the function"
            };
            return Err(syn::Error::new_spanned(attribute, instead));
        }

        if wire {
            opaque.visit_type(&argument.ty);
            if let Some(ty) = opaque.0 {
                return Err(syn::Error::new_spanned(ty, message));
            }
        }
        if index != 0 {
            references.visit_type(&argument.ty);
            if references.found.is_some() {
                let hint = references.owned.unwrap_or_default();
                return Err(syn::Error::new_spanned(
                    &argument.ty,
                    format!(
                        "actor arguments must be owned or 'static, the actor can run the call after the caller is gone{hint}"
                    ),
                ));
            }
        }
    }

    opaque.visit_return_type(&signature.output);
    if let Some(ty) = opaque.0 {
        return Err(syn::Error::new_spanned(
            ty,
            "actor outputs need a concrete type for latest, mocks and worker calls, replace `impl Trait` with the type you return",
        ));
    }

    references.visit_return_type(&signature.output);
    if references.found.is_some() {
        return Err(syn::Error::new_spanned(
            &signature.output,
            "actor outputs cannot borrow the state, return owned data or an explicit 'static reference",
        ));
    }

    Ok(())
}

/// You can leave out the lifetime of `Cow<str>`, and then rustc's errors are about the code we generate.
fn hidden_lifetime(path: &syn::TypePath) -> Option<Span> {
    let last = path.path.segments.last()?;
    let syn::PathArguments::AngleBracketed(arguments) = &last.arguments else {
        return None;
    };
    let written = arguments
        .args
        .iter()
        .any(|argument| matches!(argument, syn::GenericArgument::Lifetime(_)));

    // Somebody's own `Cow<Breed>` has no lifetime.
    let borrows = arguments.args.iter().any(|argument| match argument {
        syn::GenericArgument::Type(Type::Slice(_)) => true,
        syn::GenericArgument::Type(Type::Path(path)) => {
            let unsized_ones = ["str", "Path", "OsStr", "CStr"];
            let last = path.path.segments.last();
            last.is_some_and(|last| unsized_ones.iter().any(|name| last.ident == name))
        }
        _ => false,
    });

    (last.ident == "Cow" && borrows && !written).then(|| last.ident.span())
}

struct Opaque<'a>(Option<&'a syn::TypeImplTrait>);
impl<'a> Visit<'a> for Opaque<'a> {
    fn visit_type_impl_trait(&mut self, ty: &'a syn::TypeImplTrait) {
        self.0 = Some(ty);
    }
}

#[derive(Default)]
struct References {
    bound: Vec<Ident>,
    elided: bool,
    found: Option<syn::Lifetime>,
    owned: Option<&'static str>,
}
impl<'ast> Visit<'ast> for References {
    fn visit_lifetime(&mut self, lifetime: &'ast syn::Lifetime) {
        if lifetime.ident != "static"
            && !(self.elided && lifetime.ident == "_")
            && !self.bound.contains(&lifetime.ident)
            && self.found.is_none()
        {
            self.found = Some(lifetime.clone());
        }
    }

    fn visit_type_reference(&mut self, reference: &'ast syn::TypeReference) {
        let first = self.found.is_none();
        match &reference.lifetime {
            Some(lifetime) => self.visit_lifetime(lifetime),
            None if first && !self.elided => {
                self.found = Some(syn::Lifetime::new("'_", reference.and_token.span));
            }
            None => {}
        }
        if first && self.found.is_some() {
            self.owned = match &*reference.elem {
                Type::Path(path) if path.path.is_ident("str") => {
                    Some(", take a `String` instead of `&str`")
                }
                Type::Slice(_) => Some(", take a `Vec<T>` instead of a slice"),
                _ => None,
            };
        }

        visit::visit_type_reference(self, reference);
    }

    fn visit_type_path(&mut self, path: &'ast syn::TypePath) {
        if !self.elided
            && self.found.is_none()
            && let Some(span) = hidden_lifetime(path)
        {
            self.found = Some(syn::Lifetime::new("'_", span));
            self.owned = Some(", take what's in the `Cow` instead, like a `String`");
        }

        visit::visit_type_path(self, path);
    }

    fn visit_bound_lifetimes(&mut self, bound: &'ast syn::BoundLifetimes) {
        for param in &bound.lifetimes {
            if let syn::GenericParam::Lifetime(param) = param {
                self.bound.push(param.lifetime.ident.clone());
            }
        }
    }

    fn visit_type_fn_ptr(&mut self, ptr: &'ast syn::TypeFnPtr) {
        let depth = self.bound.len();
        let elided = self.elided;
        self.elided = true;
        visit::visit_type_fn_ptr(self, ptr);
        self.elided = elided;
        self.bound.truncate(depth);
    }

    fn visit_trait_bound(&mut self, bound: &'ast syn::TraitBound) {
        let depth = self.bound.len();
        visit::visit_trait_bound(self, bound);
        self.bound.truncate(depth);
    }

    fn visit_parenthesized_generic_arguments(
        &mut self,
        args: &'ast syn::ParenthesizedGenericArguments,
    ) {
        let elided = self.elided;
        self.elided = true;
        visit::visit_parenthesized_generic_arguments(self, args);
        self.elided = elided;
    }
}
