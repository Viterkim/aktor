use crate::{input, names, path, signature, signature::tuple};
use proc_macro2::TokenStream;
use quote::{ToTokens, format_ident, quote};
use syn::{
    FnArg, GenericParam, Pat, ReturnType, Type, ext::IdentExt, parse_quote, spanned::Spanned,
};

/// Has to be the same number as in aktor's `arities!` and `nested!`.
const NAMED_ARGUMENTS: usize = 23;

pub fn expand(options: input::Options, mut function: input::Function) -> syn::Result<TokenStream> {
    let input::Options {
        crate_path,
        role,
        name: wire_name,
        remote,
        worker,
    } = options;
    let wire = worker || remote;
    let aktor = path::aktor(crate_path)?;
    let mut names = names::Names::new(&function.signature, quote!(#aktor #role));

    names::free_of_types(&function.signature.ident)?;
    input::parse::validate(&function.signature, wire)?;
    signature::normalize(&mut function.signature, &mut names);
    signature::own_parameters_static(&mut function.signature.generics);

    let implementation = input::attributes::implementation(&function.attributes)?;
    let plain = function.signature.asyncness.is_none();

    // A trait method can't have a lifetime of its own on top of the trait's. Another macro, like
    // `tracing::instrument`, takes the name and the arguments from what it's written on. A plain fn stays
    // plain, so rustc refuses an `.await` in it.
    let own_function = plain
        || function.signature.generics.lifetimes().next().is_some()
        || signature::has_macro(&implementation);
    let written = own_function.then(|| {
        let body = match signature::hinted(&function.signature.output) {
            Some(hint) => {
                let block = signature::with_hint(&function, &mut names, &aktor, hint);
                quote!({ #block })
            }
            None => function.body.to_token_stream(),
        };
        let mut written = function.signature.clone();
        signature::only_lifetimes(&mut written, &body);
        (written, body)
    });

    signature::normalize_lifetimes(&mut function.signature);

    let mut arguments = function
        .signature
        .inputs
        .iter()
        .filter_map(|arg| match arg {
            FnArg::Typed(argument) => Some(argument),
            FnArg::Receiver(_) => None,
        });
    let state = arguments.next().ok_or_else(|| {
        syn::Error::new(
            function.signature.span(),
            "needs the state as its first argument, like `state: &mut State`",
        )
    })?;
    let reference = input::parse::state(&state.ty)?;
    let state_type = &*reference.elem;
    let mut_token = &reference.mutability;
    let mutable = mut_token.is_some();
    let (patterns, types): (Vec<_>, Vec<_>) = arguments.map(|arg| (&*arg.pat, &*arg.ty)).unzip();

    let name = &function.signature.ident;
    let visibility = &function.visibility;
    let output = match &function.signature.output {
        ReturnType::Default => quote!(()),
        ReturnType::Type(_, ty) => quote!(#ty),
    };
    let input = tuple(&types);

    let generics = signature::generics(&function.signature.generics, reference.lifetime.as_ref());
    let generic = !generics.params.is_empty();
    let args = signature::arguments(&generics);
    let applied = generic.then(|| quote!(<#(#args),*>));
    let (declared, _, clause) = generics.split_for_impl();
    let this = quote!(#name #applied);

    let export = names.export.clone();
    // rustc refuses `type Function = draw` in the impl below when the state is more private than
    // everything in its header, and a private state under a `pub fn` is normal.
    // So the struct takes all the types along.
    let export_type = {
        let role = role.iter();
        quote!(#export<#(#args,)* fn(#state_type, #(#types,)* #(#role)*) -> #output>)
    };
    let lints = input::attributes::lints(&function.attributes)?;
    let cfg = input::attributes::select(&function.attributes, &["cfg"])?;
    let deprecated = input::attributes::select(&function.attributes, &["deprecated"])?;
    let hidden = input::attributes::hidden(&function.attributes)?;
    let uses_deprecated = (!deprecated.is_empty()).then(|| quote!(#[allow(deprecated)]));

    let access = if mutable { "Write" } else { "Read" };
    let function_kind = if generic {
        format!("Generic{access}")
    } else {
        access.into()
    };
    let codec = if remote {
        quote!(#aktor::dispatch::RemoteCodec<#aktor::dispatch::DataCodec>)
    } else {
        quote!(#aktor::dispatch::DataCodec)
    };
    let on_role = |kind: &str, role: &TokenStream| {
        let kind = format_ident!("{}Fn", kind);
        let called = if types.len() <= NAMED_ARGUMENTS {
            quote!(fn(#(#types),*) -> #output)
        } else {
            quote!(#aktor::dispatch::Many<#input, #output>)
        };
        let codec = wire.then(|| quote!(, #codec));

        quote!(#aktor::dispatch::#kind<#export_type, #state_type, #called, #role #codec>)
    };
    let own_role = role
        .as_ref()
        .map_or_else(|| quote!(()), |role| quote!(#role));
    let alias = |kind: &str| {
        let function = on_role(kind, &own_role);
        let docs = format!("What else `{}` can do.", name.unraw());

        quote! {
            #(#lints)*
            #(#deprecated)*
            #(#hidden)*
            #[doc = #docs]
            #[allow(non_camel_case_types, type_alias_bounds)]
            #visibility type #name #declared #clause = #function;
        }
    };

    let actual = names.role.clone();
    let on_same_role = |target: &syn::Ident, kind: &TokenStream| {
        let declared = match &role {
            Some(role) => quote!(#aktor::dispatch::With<#role>),
            None => quote!(#aktor::dispatch::Without),
        };
        let mut clause = clause.cloned().unwrap_or_else(|| parse_quote!(where));
        clause
            .predicates
            .push(parse_quote!(#target: #aktor::dispatch::SameRole<#kind, #declared, #actual>));
        clause
    };

    let operation = match &wire_name {
        Some(name) => quote!(#name),
        None => {
            let name = name.unraw().to_string();
            quote!(::core::concat!(::core::module_path!(), "::", #name))
        }
    };
    let constants = {
        let remote = remote.then(|| {
            quote!(
                const REMOTE: ::core::primitive::bool = true;
            )
        });
        let arguments = wire.then(|| {
            let names = patterns.iter().copied().map(sent_name);
            quote!(
                const ARGUMENTS: &'static [&'static ::core::primitive::str] = &[#(#names),*];
            )
        });
        quote! {
            const NAME: &'static ::core::primitive::str = #operation;
            #remote
            #arguments
        }
    };

    let markers = generics.type_params().map(|param| &param.ident);
    let mut carrying = generics.clone();
    carrying.params.push(parse_quote!(__AktorTypes));
    let (carried, _, _) = carrying.split_for_impl();
    // With braces it's only a type. Otherwise `let __aktor_input` would mean the struct of a function called `input`.
    let item = quote! {
        #(#lints)*
        #[doc(hidden)]
        #[allow(missing_debug_implementations)]
        #visibility struct #export #carried #clause {
            marker: ::core::marker::PhantomData<(fn(#(*const #markers),*), __AktorTypes)>,
        }
    };

    let own = signature::without_static(&generics);
    let (own_declared, _, own_clause) = own.split_for_impl();

    let bindings: Vec<_> = patterns
        .iter()
        .enumerate()
        .map(|(n, pattern)| match pattern {
            Pat::Ident(pattern) if pattern.subpat.is_none() => pattern.ident.clone(),
            _ => names::binding(&mut names.reserved, &format!("__aktor_arg_{}", n + 1)),
        })
        .collect();
    let values = tuple(&bindings);

    let (run, own_function) = match written {
        Some((written, body)) => {
            let called = &written.ident;
            let state_name = &names.state;

            let own_function = quote! {
                #(#lints)*
                #uses_deprecated
                impl #own_declared #export_type #own_clause {
                    #(#implementation)*
                    #[allow(clippy::unused_async)]
                    #written #body
                }
            };
            let call = quote!(Self::#called(#state_name, #(#bindings),*));
            // A plain fn would run as soon as somebody makes the call, also when they never await it.
            let call = if plain {
                quote!(async move { #call })
            } else {
                call
            };
            let run = quote! {
                fn run(
                    #state_name: &#mut_token #state_type, #values: #input
                ) -> impl ::core::future::Future<Output = #aktor::dispatch::Output<#this>> {
                    #call
                }
            };
            (run, Some(own_function))
        }
        None => {
            let run = signature::run(
                &function, state, &patterns, &mut names, &aktor, &input, &this,
            );
            (quote!(#(#implementation)* #run), None)
        }
    };

    let export_trait = if mutable {
        quote!(Export)
    } else {
        quote!(ReadExport)
    };
    // With a type parameter the await has to be in our code. In aktor's code rustc only knows it as `T`, so for a
    // spawned call it checks `T: Into<Cow<'static, str>>` again and a `&'static str` doesn't get through that.
    let open = generic.then(|| {
        let lease = names::binding(&mut names.reserved, "__aktor_lease");
        let input_name = names::binding(&mut names.reserved, "__aktor_input");
        let bound = if mutable {
            quote!(DerefMut)
        } else {
            quote!(Deref)
        };

        quote! {
            async fn open<__AktorLease: ::core::ops::#bound<Target = #state_type>>(
                #mut_token #lease: __AktorLease, #input_name: #input
            ) -> (__AktorLease, #aktor::dispatch::Output<#this>) {
                let output = <Self as #aktor::dispatch::#export_trait>::run(&#mut_token #lease, #input_name).await;
                (#lease, output)
            }
        }
    });
    let body = quote! {
        #(#lints)*
        #uses_deprecated
        impl #own_declared #aktor::dispatch::#export_trait for #export_type #own_clause {
            type Function = #this;
            #constants
            #run
            #open
        }

        #own_function
    };

    if generic {
        // For a call with too few generics rustc prints the names of the missing ones, so this name is a hint.
        let written: Vec<_> = generics
            .params
            .iter()
            .filter_map(|param| match param {
                GenericParam::Type(param) => Some(param.ident.unraw().to_string()),
                GenericParam::Const(param) => Some(param.ident.unraw().to_string()),
                GenericParam::Lifetime(_) => None,
            })
            .collect();
        let instead = format!("use_{}_{}_call_instead", name.unraw(), written.join("_"));
        names.mode = names::binding(&mut names.reserved, &instead);
    }

    let attributes = input::attributes::wrapper(&function.attributes)?;
    let target = &names.target;
    let mode = &names.mode;
    let app = match &*state.pat {
        Pat::Ident(pattern) if pattern.subpat.is_none() => &pattern.ident,
        _ => &names.state,
    };
    let parameters = generics.params.iter();

    let wrapper = {
        let future = &names.future;
        let dispatch = format_ident!("{}Dispatch", access);
        let (call, function) = if mutable {
            (quote!(Writing), quote!(write))
        } else {
            (quote!(Reading), quote!(read))
        };

        // With a type parameter as the state rustc can't tell a reference to it from a guard.
        let kind = if let Type::Path(path) = state_type
            && generics
                .type_params()
                .any(|param| path.path.is_ident(&param.ident))
        {
            quote!(#aktor::dispatch::Native<#mode>)
        } else {
            quote!(#mode)
        };

        // When you write `for<'a> fn(&'a str)` twice, rustc takes the two `'a` for different ones when it checks
        // how long something lives. Everything below has to get the type from one place.
        let any_role = &names.any_role;
        let matched = quote!(#any_role<#(#args,)* #actual>);
        let any_role = {
            let function = on_role(&function_kind, &quote!(#actual));
            let mut declared = generics.clone();
            declared.params.push(parse_quote!(#actual));
            let (declared, _, clause) = declared.split_for_impl();

            quote! {
                #(#lints)*
                #[doc(hidden)]
                #[allow(non_camel_case_types, type_alias_bounds)]
                #visibility type #any_role #declared #clause = #function;
            }
        };
        let clause = on_same_role(target, &kind);
        let runs = if mutable {
            quote!(#aktor::dispatch::Runs::<#export_type>(::core::marker::PhantomData))
        } else {
            quote!(#aktor::dispatch::Reads::<#export_type>(::core::marker::PhantomData))
        };
        let call_body = if generic {
            quote! {
                #aktor::AktorCall::new(
                    #aktor::call::Built::new(
                        #aktor::call::Parts {
                            target: #app,
                            input: #values,
                            operation: #aktor::dispatch::operation::<#this>(),
                        },
                        |app, input, operation| #aktor::dispatch::#dispatch::request(
                            app,
                            input,
                            operation,
                            #runs,
                            <#export_type as #aktor::dispatch::#export_trait>::open,
                        ),
                    ),
                    #aktor::latest::Open::new(#runs),
                )
            }
        } else {
            quote!(#aktor::dispatch::#function(#app, #values))
        };

        quote! {
            #any_role

            #(#attributes)*
            #uses_deprecated
            #[track_caller]
            #visibility fn #name<
                #future, #(#parameters,)*
                #target: #aktor::dispatch::#dispatch<#kind, #matched>, #mode, #actual: 'static
            >(#app: #target, #(#bindings: #types),*) -> #aktor::dispatch::#call<
                #future, #target, #kind, #matched,
                impl ::core::future::Future<Output = (#target::Lease, #output)> + #future
            > #clause {
                #call_body
            }
        }
    };

    let native_alias = alias(&function_kind);
    if !wire {
        let registration =
            (!generic).then(|| quote!(#(#cfg)* #aktor::__aktor_register!(#name, false);));

        return Ok(quote!(#wrapper #native_alias #item #body #registration));
    }

    let page = {
        let alias = alias("Page");
        let matched = on_role("Page", &quote!(#actual));
        let clause = on_same_role(target, &quote!(#mode));

        quote! {
            #(#attributes)*
            #uses_deprecated
            #[track_caller]
            #visibility fn #name<
                #target: #aktor::dispatch::Transport<#state_type, #input, #output, #actual, #codec, #mode>, #mode, #actual
            >(#app: #target, #(#bindings: #types),*) -> #aktor::dispatch::Paging<#target, #mode, #matched> #clause {
                #aktor::dispatch::page(#app, #values)
            }

            #alias

            #(#lints)*
            #uses_deprecated
            impl #aktor::dispatch::Exported for #export_type {
                type Function = #name;
                #constants
            }
        }
    };
    let body = quote!(#wrapper #native_alias #body);
    let sides = Sides {
        aktor: aktor.clone(),
        worker,
        remote,
    };
    let split = sides.split(body, &page);
    let inputs = (!types.is_empty())
        .then(|| quote!(#aktor::__aktor_register!(require #(#lints)* #(#types),*);));

    Ok(quote! {
        #item

        #split

        #(#cfg)*
        #aktor::__aktor_register!(#name, #remote);
        #inputs
        #aktor::__aktor_register!(answer #(#lints)* #output);
    })
}

/// A function goes. As written it would get an error at every call on a handle, and rustc says nothing about
/// the calls of a function that a macro lost.
pub fn kept(item: TokenStream) -> Option<TokenStream> {
    match syn::parse2(item) {
        Ok(item @ (syn::Item::Struct(_) | syn::Item::Enum(_) | syn::Item::Impl(_))) => {
            Some(quote!(#item))
        }
        _ => None,
    }
}

struct Sides {
    aktor: TokenStream,
    worker: bool,
    remote: bool,
}
impl Sides {
    fn split(&self, mut body: TokenStream, page: &TokenStream) -> TokenStream {
        let aktor = &self.aktor;

        if self.worker {
            body = quote!(#aktor::__aktor_body! { body { #body } page { #page } });
        }
        if self.remote {
            body = quote!(#aktor::__aktor_remote_body! { body { #body } page { #page } });
        }
        body
    }
}

fn sides(options: input::Options, item: impl ToTokens) -> syn::Result<Sides> {
    let input::Options {
        crate_path,
        role,
        name: wire_name,
        remote,
        worker,
    } = options;

    if let Some(role) = role {
        return Err(syn::Error::new_spanned(
            role,
            "a role goes on the functions, and in an `AktorRole` around the actor",
        ));
    }
    if let Some(wire_name) = wire_name {
        return Err(syn::Error::new_spanned(
            wire_name,
            "only a function has a `name` here",
        ));
    }
    if !worker && !remote {
        return Err(syn::Error::new_spanned(
            item,
            "only the struct of a browser worker or a remote server needs this, as #[aktor(worker)] or #[aktor(remote)]. Everywhere else it works as it is",
        ));
    }

    Ok(Sides {
        aktor: path::aktor(crate_path)?,
        worker,
        remote,
    })
}

pub fn expand_state(
    options: input::Options,
    state: &input::OwnedState,
) -> syn::Result<TokenStream> {
    let input::OwnedState {
        attributes,
        visibility,
        name,
        written,
    } = state;
    let sides = sides(options, name)?;
    let attributes = input::attributes::select(
        attributes,
        &["doc", "cfg", "allow", "deprecated", "must_use"],
    )?;
    let page = quote!(#(#attributes)* #[derive(::core::fmt::Debug)] #visibility enum #name {});

    Ok(sides.split(written.clone(), &page))
}

pub fn expand_impl(options: input::Options, written: &syn::ItemImpl) -> syn::Result<TokenStream> {
    let sides = sides(options, &written.self_ty)?;

    Ok(sides.split(quote!(#written), &TokenStream::new()))
}

/// `_to` is still sent as `to`, it's only unused in this version.
fn sent_name(pattern: &Pat) -> String {
    let Pat::Ident(pattern) = pattern else {
        return "_".into();
    };

    let written = pattern.ident.unraw().to_string();
    match written.trim_start_matches('_') {
        "" => "_".into(),
        name => name.into(),
    }
}
