use super::*;
use crate::names::Names;
use proc_macro2::{Span, TokenTree};
use quote::{ToTokens, quote};
use std::mem;
use syn::{
    FnArg, GenericParam, Generics, Ident, Lifetime, Signature, Token, TypeParamBound,
    WherePredicate, ext::IdentExt, parse_quote_spanned, punctuated::Punctuated, spanned::Spanned,
    visit::Visit,
};

pub fn name_impl_traits(signature: &mut Signature, names: &mut Names) {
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

pub fn require_static_types(generics: &mut Generics) {
    for param in &mut generics.params {
        let GenericParam::Type(param) = param else {
            continue;
        };

        let span = param.span();
        let bounds = generics
            .where_clause
            .iter_mut()
            .flat_map(|clause| &mut clause.predicates)
            .find_map(|predicate| {
                let WherePredicate::Type(predicate) = predicate else {
                    return None;
                };
                let Type::Path(ty) = &predicate.bounded_ty else {
                    return None;
                };

                let name = ty.path.get_ident()?;
                (predicate.lifetimes.is_none() && name.unraw() == param.ident.unraw())
                    .then_some(&mut predicate.bounds)
            })
            .unwrap_or(&mut param.bounds);

        require_static(bounds, span);
    }
}

// The struct already requires `'static`. Repeating it on the impl breaks spawning calls with `&str`.
pub fn without_static(generics: &Generics) -> Generics {
    let mut generics = generics.clone();
    remove_lifetime_bounds(&mut generics, |_| true);
    generics
}

fn remove_lifetime_bounds(generics: &mut Generics, remove: impl Fn(&Ident) -> bool) {
    let params = generics.params.iter_mut().filter_map(|param| match param {
        GenericParam::Type(param) => Some(&mut param.bounds),
        GenericParam::Lifetime(_) | GenericParam::Const(_) => None,
    });
    let predicates = generics
        .where_clause
        .iter_mut()
        .flat_map(|clause| &mut clause.predicates)
        .filter_map(|predicate| match predicate {
            WherePredicate::Type(predicate) => Some(&mut predicate.bounds),
            _ => None,
        });

    for bounds in params.chain(predicates) {
        *bounds = mem::take(bounds)
            .into_iter()
            .filter(|bound| !matches!(bound, TypeParamBound::Lifetime(l) if remove(&l.ident)))
            .collect();
    }
}

pub fn require_static(bounds: &mut Punctuated<TypeParamBound, Token![+]>, span: Span) {
    let has_static = bounds
        .iter()
        .any(|bound| matches!(bound, TypeParamBound::Lifetime(l) if l.ident == "static"));

    if !has_static {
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
        let count = names.len();
        for (lifetime, bounds) in &constraints {
            if !names.contains(&lifetime.ident)
                && bounds
                    .iter()
                    .any(|l| l.ident == "static" || names.contains(&l.ident))
            {
                names.push(lifetime.ident.clone());
            }
        }
        if count == names.len() {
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
    if names.is_empty() {
        return;
    }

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
    let bind_bounds = |uses: &mut UsesLifetime<'_>,
                       bounds: &mut Punctuated<TypeParamBound, Token![+]>| {
        for bound in bounds {
            if let TypeParamBound::Trait(bound) = bound {
                uses.visit_trait_bound(bound);
                if mem::take(&mut uses.found) {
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

    let Some(clause) = &mut generics.where_clause else {
        return;
    };

    for predicate in &mut clause.predicates {
        let WherePredicate::Type(predicate) = predicate else {
            continue;
        };

        uses.visit_type(&predicate.bounded_ty);
        if !mem::take(&mut uses.found) && predicate.lifetimes.is_none() {
            bind_bounds(&mut uses, &mut predicate.bounds);
            continue;
        }

        uses.visit_predicate_type(predicate);
        if mem::take(&mut uses.found) {
            predicate
                .lifetimes
                .get_or_insert_default()
                .lifetimes
                .push(parse_quote!(#lifetime));
        }
    }
}

pub fn retain_method_lifetimes(signature: &mut Signature, body: &TokenStream) {
    let generics = &mut signature.generics;
    if generics.lifetimes().next().is_none() {
        *generics = Generics::default();
        return;
    }

    let (lifetimes, types): (Vec<_>, Vec<_>) = mem::take(&mut generics.params)
        .into_iter()
        .partition(|param| matches!(param, GenericParam::Lifetime(_)));
    let (lifetime_bounds, type_bounds): (Vec<_>, Vec<_>) = generics
        .where_clause
        .take()
        .into_iter()
        .flat_map(|clause| clause.predicates)
        .partition(|predicate| matches!(predicate, WherePredicate::Lifetime(_)));
    let impl_bounds = quote!(#(#types,)* #(#type_bounds,)*);

    generics.params = lifetimes.into_iter().collect();
    generics
        .make_where_clause()
        .predicates
        .extend(lifetime_bounds);

    let all = signature.to_token_stream();
    let inputs = &signature.inputs;
    let elided: Vec<Ident> = signature
        .generics
        .lifetimes()
        .map(|param| param.lifetime.ident.clone())
        .filter(|name| {
            uses(all.clone(), name) == 2
                && uses(inputs.to_token_stream(), name) == 1
                && uses(impl_bounds.clone(), name) > 0
                && uses(body.clone(), name) == 0
        })
        .collect();

    signature.generics.params = mem::take(&mut signature.generics.params)
        .into_iter()
        .filter(|param| !matches!(param, GenericParam::Lifetime(l) if elided.contains(&l.lifetime.ident)))
        .collect();

    for input in &mut signature.inputs {
        ReplaceLifetimes(&elided, "'_").visit_fn_arg_mut(input);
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

pub fn export_generics(generics: &Generics, state: Option<&Lifetime>) -> Generics {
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
    if let Some(clause) = &mut generics.where_clause {
        clause.predicates = mem::take(&mut clause.predicates)
            .into_iter()
            .filter(|p| !matches!(p, WherePredicate::Lifetime(_)))
            .collect();
    }
    remove_lifetime_bounds(&mut generics, |name| names.contains(name));

    if let Some(lifetime) = state
        && names.contains(&lifetime.ident)
    {
        names.retain(|name| *name != lifetime.ident);
        bind_state(&mut generics, lifetime);
    }
    ReplaceLifetimes(&names, "'static").visit_generics_mut(&mut generics);
    generics
}
