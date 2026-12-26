use super::*;
use crate::names::Names;
use proc_macro2::{Span, TokenTree};
use quote::{ToTokens, quote};
use syn::{
    FnArg, GenericParam, Generics, Ident, Lifetime, Signature, Token, TypeParamBound,
    WherePredicate, ext::IdentExt, parse_quote_spanned, punctuated::Punctuated, spanned::Spanned,
    visit::Visit,
};

pub fn normalize(signature: &mut Signature, names: &mut Names) {
    let mut inputs = Inputs {
        reserved: &mut names.reserved,
        name: String::new(),
        parameters: Vec::new(),
    };

    for argument in &mut signature.inputs {
        if let FnArg::Typed(argument) = argument {
            inputs.name = type_name(&argument.pat);
            inputs.visit_type_mut(&mut argument.ty);
        }
    }

    signature
        .generics
        .params
        .extend(inputs.parameters.into_iter().map(GenericParam::Type));
}

// rustc prints this name when it can't infer the type, so it says which argument it's about.
fn type_name(pattern: &syn::Pat) -> String {
    let argument = match pattern {
        syn::Pat::Ident(pattern) => pattern.ident.unraw().to_string(),
        _ => "argument".into(),
    };

    let mut name = String::from("TypeOf");
    for word in argument.split('_') {
        let mut letters = word.chars();
        name.extend(letters.next().into_iter().flat_map(char::to_uppercase));
        name.push_str(letters.as_str());
    }

    name
}

pub fn own_parameters_static(generics: &mut Generics) {
    for param in &mut generics.params {
        let GenericParam::Type(param) = param else {
            continue;
        };

        let span = param.span();
        let bounds = generics
            .where_clause
            .iter_mut()
            .flat_map(|clause| &mut clause.predicates)
            .find_map(|predicate| match predicate {
                WherePredicate::Type(predicate)
                    if predicate.lifetimes.is_none()
                        && matches!(&predicate.bounded_ty, Type::Path(ty)
                            if ty.path.get_ident().is_some_and(|id| id.unraw() == param.ident.unraw())) =>
                {
                    Some(&mut predicate.bounds)
                }
                _ => None,
            })
            .unwrap_or(&mut param.bounds);

        require_static(bounds, span);
    }
}

/// The struct asks for `'static` and rustc takes that over inside the impl. Written out here nobody could spawn
/// a call with a `&str` in it.
pub fn without_static(generics: &Generics) -> Generics {
    let mut generics = generics.clone();
    let traits = |bounds: &mut Punctuated<TypeParamBound, Token![+]>| {
        *bounds = core::mem::take(bounds)
            .into_iter()
            .filter(|bound| !matches!(bound, TypeParamBound::Lifetime(_)))
            .collect();
    };

    for param in generics.type_params_mut() {
        traits(&mut param.bounds);
    }
    for predicate in generics
        .where_clause
        .iter_mut()
        .flat_map(|clause| &mut clause.predicates)
    {
        if let WherePredicate::Type(predicate) = predicate {
            traits(&mut predicate.bounds);
        }
    }

    generics
}

pub fn require_static(bounds: &mut Punctuated<TypeParamBound, Token![+]>, span: Span) {
    let written = bounds
        .iter()
        .any(|bound| matches!(bound, TypeParamBound::Lifetime(l) if l.ident == "static"));

    if !written {
        bounds.push(parse_quote_spanned!(span=> 'static));
    }
}

pub fn arguments(generics: &Generics) -> Vec<TokenStream> {
    generics
        .params
        .iter()
        .map(|parameter| match parameter {
            GenericParam::Lifetime(parameter) => {
                let lifetime = &parameter.lifetime;
                quote!(#lifetime)
            }
            GenericParam::Type(parameter) => {
                let name = &parameter.ident;
                quote!(#name)
            }
            GenericParam::Const(parameter) => {
                let name = &parameter.ident;
                quote!({ #name })
            }
        })
        .collect()
}

pub fn static_lifetimes(generics: &Generics) -> Vec<Ident> {
    let inline = generics.lifetimes().map(|p| (&p.lifetime, &p.bounds));
    let predicates = generics
        .where_clause
        .iter()
        .flat_map(|clause| &clause.predicates);
    let separate = predicates.filter_map(|predicate| match predicate {
        WherePredicate::Lifetime(p) => Some((&p.lifetime, &p.bounds)),
        _ => None,
    });

    let constraints: Vec<_> = inline.chain(separate).collect();

    let mut names = Vec::new();
    loop {
        let before = names.len();
        for (lifetime, bounds) in &constraints {
            if !names.contains(&lifetime.ident)
                && bounds
                    .iter()
                    .any(|l| l.ident == "static" || names.contains(&l.ident))
            {
                names.push(lifetime.ident.clone());
            }
        }
        if before == names.len() {
            return names;
        }
    }
}

struct ReplaceLifetimes<'a>(&'a [Ident], &'static str);
impl VisitMut for ReplaceLifetimes<'_> {
    fn visit_lifetime_mut(&mut self, lifetime: &mut Lifetime) {
        if self.0.contains(&lifetime.ident) {
            *lifetime = Lifetime::new(self.1, lifetime.span());
        }
    }
}

pub fn normalize_lifetimes(signature: &mut Signature) {
    let names = static_lifetimes(&signature.generics);
    let mut replace = ReplaceLifetimes(&names, "'static");
    for input in &mut signature.inputs {
        replace.visit_fn_arg_mut(input);
    }
    replace.visit_return_type_mut(&mut signature.output);
}

struct UsesLifetime<'a> {
    name: &'a Ident,
    found: bool,
}
impl Visit<'_> for UsesLifetime<'_> {
    fn visit_lifetime(&mut self, lifetime: &Lifetime) {
        self.found |= lifetime.ident == *self.name;
    }
}

fn bind_state(generics: &mut Generics, lifetime: &Lifetime) {
    let mut uses = UsesLifetime {
        name: &lifetime.ident,
        found: false,
    };
    let bind_bounds =
        |uses: &mut UsesLifetime<'_>,
         bounds: &mut syn::punctuated::Punctuated<TypeParamBound, syn::Token![+]>| {
            for bound in bounds {
                if let TypeParamBound::Trait(bound) = bound {
                    uses.visit_trait_bound(bound);
                    if core::mem::take(&mut uses.found) {
                        bound
                            .lifetimes
                            .get_or_insert_default()
                            .lifetimes
                            .push(parse_quote!(#lifetime));
                    }
                }
            }
        };
    for param in generics.type_params_mut() {
        bind_bounds(&mut uses, &mut param.bounds);
    }

    if let Some(clause) = &mut generics.where_clause {
        for predicate in &mut clause.predicates {
            if let WherePredicate::Type(predicate) = predicate {
                uses.visit_type(&predicate.bounded_ty);
                if !core::mem::take(&mut uses.found) && predicate.lifetimes.is_none() {
                    bind_bounds(&mut uses, &mut predicate.bounds);
                    continue;
                }
                uses.visit_predicate_type(predicate);
                if core::mem::take(&mut uses.found) {
                    predicate
                        .lifetimes
                        .get_or_insert_default()
                        .lifetimes
                        .push(parse_quote!(#lifetime));
                }
            }
        }
    }
}

/// A lifetime that only a moved bound needed goes too, or clippy tells the user to take it out of a function
/// that needs it.
pub fn only_lifetimes(signature: &mut Signature, body: &TokenStream) {
    let generics = &mut signature.generics;
    let (lifetimes, types): (Vec<_>, Vec<_>) = core::mem::take(&mut generics.params)
        .into_iter()
        .partition(|param| matches!(param, GenericParam::Lifetime(_)));
    let (kept, moved): (Vec<_>, Vec<_>) = generics
        .where_clause
        .take()
        .into_iter()
        .flat_map(|clause| clause.predicates)
        .partition(|predicate| matches!(predicate, WherePredicate::Lifetime(_)));
    let moved = quote!(#(#types,)* #(#moved,)*);

    generics.params = lifetimes.into_iter().collect();
    generics.make_where_clause().predicates.extend(kept);

    let (all, inputs) = (signature.to_token_stream(), &signature.inputs);
    let unneeded: Vec<Ident> = signature
        .generics
        .lifetimes()
        .map(|param| param.lifetime.ident.clone())
        .filter(|name| {
            // One use is where it's declared, the other one is an argument.
            let once = uses(all.clone(), name) == 2 && uses(inputs.to_token_stream(), name) == 1;
            once && uses(moved.clone(), name) > 0 && uses(body.clone(), name) == 0
        })
        .collect();

    signature.generics.params = core::mem::take(&mut signature.generics.params)
        .into_iter()
        .filter(|param| !matches!(param, GenericParam::Lifetime(l) if unneeded.contains(&l.lifetime.ident)))
        .collect();
    for input in &mut signature.inputs {
        ReplaceLifetimes(&unneeded, "'_").visit_fn_arg_mut(input);
    }
}

fn uses(tokens: TokenStream, lifetime: &Ident) -> usize {
    let mut count = 0;
    let mut quoted = false;

    for token in tokens {
        count += match &token {
            TokenTree::Ident(ident) => usize::from(quoted && ident == lifetime),
            TokenTree::Group(group) => uses(group.stream(), lifetime),
            TokenTree::Punct(_) | TokenTree::Literal(_) => 0,
        };
        quoted = matches!(&token, TokenTree::Punct(punct) if punct.as_char() == '\'');
    }
    count
}

fn without(
    bounds: Punctuated<TypeParamBound, Token![+]>,
    lifetimes: &[Ident],
) -> Punctuated<TypeParamBound, Token![+]> {
    bounds
        .into_iter()
        .filter(
            |bound| !matches!(bound, TypeParamBound::Lifetime(l) if lifetimes.contains(&l.ident)),
        )
        .collect()
}

pub fn generics(generics: &Generics, state: Option<&Lifetime>) -> Generics {
    let mut generics = generics.clone();
    let mut names = generics
        .lifetimes()
        .map(|l| l.lifetime.ident.clone())
        .collect::<Vec<_>>();
    if names.is_empty() {
        return generics;
    }

    generics.params = generics
        .params
        .into_iter()
        .filter(|p| !matches!(p, GenericParam::Lifetime(_)))
        .collect();
    for param in generics.type_params_mut() {
        param.bounds = without(core::mem::take(&mut param.bounds), &names);
    }
    if let Some(clause) = &mut generics.where_clause {
        clause.predicates = core::mem::take(&mut clause.predicates)
            .into_iter()
            .filter(|p| !matches!(p, WherePredicate::Lifetime(_)))
            .collect();

        for predicate in &mut clause.predicates {
            if let WherePredicate::Type(predicate) = predicate {
                predicate.bounds = without(core::mem::take(&mut predicate.bounds), &names);
            }
        }
    }
    if let Some(lifetime) = state
        && names.contains(&lifetime.ident)
    {
        names.retain(|name| *name != lifetime.ident);
        bind_state(&mut generics, lifetime);
    }
    ReplaceLifetimes(&names, "'static").visit_generics_mut(&mut generics);
    generics
}
