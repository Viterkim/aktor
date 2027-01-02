use super::*;
use crate::signature::prepare::static_lifetimes;
use proc_macro2::Span;
use std::mem;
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
            "actor state is borrowed for one call. Remove 'static from the state reference",
        ));
    }

    let mut types = Types::default();
    types.visit_type(&reference.elem);

    if let Some(lifetime) = types.borrow {
        return Err(syn::Error::new(
            lifetime.span(),
            "the state type must be 'static because the actor owns the state for its entire lifetime",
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

    let concrete = "worker and remote calls need a concrete signature. Use a concrete type here";
    if wire
        && let Some(param) = signature
            .generics
            .params
            .iter()
            .find(|p| !matches!(p, syn::GenericParam::Lifetime(_)))
    {
        return Err(syn::Error::new_spanned(param, concrete));
    }

    let bound = static_lifetimes(&signature.generics);
    let inspect = || Types {
        bound: bound.clone(),
        ..Types::default()
    };

    for (index, argument) in signature.inputs.iter().enumerate() {
        let FnArg::Typed(argument) = argument else {
            return Err(syn::Error::new(
                argument.span(),
                "actor functions require a state reference as the first argument. Replace `self` with `state: &State` or `state: &mut State`",
            ));
        };
        if let Some(attribute) = argument.attrs.first() {
            let path = attribute.path();
            let message = if path.is_ident("cfg") || path.is_ident("cfg_attr") {
                "actor arguments cannot depend on `cfg`. Define the function once per configuration with `cfg` on each definition"
            } else {
                "actor arguments cannot have attributes. Move the attribute to the function"
            };
            return Err(syn::Error::new_spanned(attribute, message));
        }

        if index == 0 && !wire {
            continue;
        }

        let mut types = inspect();
        types.visit_type(&argument.ty);
        if wire && let Some(ty) = types.opaque {
            return Err(syn::Error::new_spanned(ty, concrete));
        }
        if index != 0 && types.borrow.is_some() {
            let hint = types.hint.unwrap_or_default();
            return Err(syn::Error::new_spanned(
                &argument.ty,
                format!(
                    "actor arguments must be owned or 'static because a queued call can outlive the caller{hint}"
                ),
            ));
        }
    }

    let mut types = inspect();
    types.visit_return_type(&signature.output);
    if let Some(ty) = types.opaque {
        return Err(syn::Error::new_spanned(
            ty,
            "actor outputs need a concrete type for `.latest()`, mocks and worker calls. Replace `impl Trait` with the type you return",
        ));
    }

    if types.borrow.is_some() {
        return Err(syn::Error::new_spanned(
            &signature.output,
            "actor outputs cannot borrow the state. Return owned data or an explicit 'static reference",
        ));
    }

    Ok(())
}

fn elided_cow_lifetime(path: &syn::TypePath) -> Option<Span> {
    let last = path.path.segments.last()?;
    if last.ident != "Cow" {
        return None;
    }

    let syn::PathArguments::AngleBracketed(arguments) = &last.arguments else {
        return None;
    };
    if arguments
        .args
        .iter()
        .any(|arg| matches!(arg, syn::GenericArgument::Lifetime(_)))
    {
        return None;
    }

    let borrows = arguments.args.iter().any(|argument| match argument {
        syn::GenericArgument::Type(Type::Slice(_)) => true,
        syn::GenericArgument::Type(Type::Path(path)) => {
            path.path.segments.last().is_some_and(|segment| {
                ["str", "Path", "OsStr", "CStr"]
                    .iter()
                    .any(|name| segment.ident == name)
            })
        }
        _ => false,
    });

    borrows.then(|| last.ident.span())
}

#[derive(Default)]
struct Types<'a> {
    opaque: Option<&'a syn::TypeImplTrait>,
    bound: Vec<Ident>,
    allow_elision: bool,
    borrow: Option<syn::Lifetime>,
    hint: Option<&'static str>,
}
impl<'ast> Visit<'ast> for Types<'ast> {
    fn visit_type_impl_trait(&mut self, ty: &'ast syn::TypeImplTrait) {
        visit::visit_type_impl_trait(self, ty);
        self.opaque = Some(ty);
    }

    fn visit_lifetime(&mut self, lifetime: &'ast syn::Lifetime) {
        if self.borrow.is_some()
            || lifetime.ident == "static"
            || self.bound.contains(&lifetime.ident)
        {
            return;
        }
        if self.allow_elision && lifetime.ident == "_" {
            return;
        }

        self.borrow = Some(lifetime.clone());
    }

    fn visit_type_reference(&mut self, reference: &'ast syn::TypeReference) {
        let first = self.borrow.is_none();
        match &reference.lifetime {
            Some(lifetime) => self.visit_lifetime(lifetime),
            None if first && !self.allow_elision => {
                self.borrow = Some(syn::Lifetime::new("'_", reference.and_token.span));
            }
            None => {}
        }
        if first && self.borrow.is_some() {
            self.hint = match &*reference.elem {
                Type::Path(path) if path.path.is_ident("str") => {
                    Some(". Use `String` instead of `&str`")
                }
                Type::Slice(_) => Some(". Use `Vec<T>` instead of a slice"),
                _ => None,
            };
        }

        for attr in &reference.attrs {
            self.visit_attribute(attr);
        }
        self.visit_type(&reference.elem);
    }

    fn visit_type_path(&mut self, path: &'ast syn::TypePath) {
        if !self.allow_elision
            && self.borrow.is_none()
            && let Some(span) = elided_cow_lifetime(path)
        {
            self.borrow = Some(syn::Lifetime::new("'_", span));
            self.hint = Some(". Replace `Cow` with an owned type such as `String`");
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
        let allow_elision = mem::replace(&mut self.allow_elision, true);
        visit::visit_type_fn_ptr(self, ptr);
        self.allow_elision = allow_elision;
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
        let allow_elision = mem::replace(&mut self.allow_elision, true);
        visit::visit_parenthesized_generic_arguments(self, args);
        self.allow_elision = allow_elision;
    }
}
