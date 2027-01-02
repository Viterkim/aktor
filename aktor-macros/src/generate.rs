use crate::{
    input::{self, attributes},
    names, path,
    signature::{self, tuple},
};
use proc_macro2::TokenStream;
use quote::{ToTokens, format_ident, quote};
use syn::{FnArg, GenericParam, Pat, ReturnType, Type, ext::IdentExt, spanned::Spanned};

// Must match `arities!` and `nested!` in aktor's dispatch/function/arity.rs.
const NAMED_ARGUMENTS: usize = 23;

pub fn expand(options: input::Options, mut function: input::Function) -> syn::Result<TokenStream> {
    let role = &options.role;
    let remote = options.remote;
    let wire = options.worker || remote;
    let aktor = path::aktor(options.crate_path.as_ref())?;
    let mut names = names::Names::new(&function.signature, quote!(#aktor #role));

    names::reject_primitive_name(&function.signature.ident)?;
    input::parse::validate(&function.signature, wire)?;
    signature::name_impl_traits(&mut function.signature, &mut names);
    signature::require_static_types(&mut function.signature.generics);

    let implementation = attributes::implementation(&function.attributes)?;
    let plain = function.signature.asyncness.is_none();

    // `run` can't add lifetimes or keep the signature for `tracing::instrument`.
    // Keep a plain fn so rustc rejects `.await` in it.
    let needs_method = plain
        || function.signature.generics.lifetimes().next().is_some()
        || signature::has_macro(&implementation);
    let method = needs_method.then(|| {
        let body = match signature::hint_type(&function.signature.output) {
            Some(hint) => {
                let block = signature::with_hint(&function, &mut names, &aktor, hint);
                quote!({ #block })
            }
            None => function.body.to_token_stream(),
        };

        let mut signature = function.signature.clone();
        signature::retain_method_lifetimes(&mut signature, &body);
        (signature, body)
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
            "add the actor state as the first argument, for example `state: &mut State`",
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

    let generics =
        signature::export_generics(&function.signature.generics, reference.lifetime.as_ref());
    let generic = !generics.params.is_empty();
    let args = signature::arguments(&generics);
    let applied = generic.then(|| quote!(<#(#args),*>));
    let (declared, _, clause) = generics.split_for_impl();
    let function_type = quote!(#name #applied);

    let export = names.export.clone();
    // Without the types in the impl header, rustc rejects `type Function = draw` for leaking private state.
    let export_type = {
        let role = role.iter();
        quote!(#export<#(#args,)* fn(#state_type, #(#types,)* #(#role)*) -> #output>)
    };
    let lints = attributes::lints(&function.attributes)?;
    let cfg = attributes::select(&function.attributes, &["cfg"])?;
    let deprecated = attributes::select(&function.attributes, &["deprecated"])?;
    let hidden = attributes::hidden(&function.attributes)?;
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
    let alias = |kind: &str| {
        let kind = format_ident!("{}Fn", kind);
        let called = if types.len() <= NAMED_ARGUMENTS {
            quote!(fn(#(#types),*) -> #output)
        } else {
            quote!(#aktor::dispatch::Many<#input, #output>)
        };
        let role = role
            .as_ref()
            .map_or_else(|| quote!(()), |role| quote!(#role));
        let codec = wire.then(|| quote!(, #codec));
        let docs = format!("Use `{name}::latest(&app)` to start without an initial value.");

        quote! {
            #(#lints)*
            #(#deprecated)*
            #(#hidden)*
            #[doc = #docs]
            #[allow(non_camel_case_types, type_alias_bounds)]
            #visibility type #name #declared #clause =
                #aktor::dispatch::#kind<#export_type, #state_type, #called, #role #codec>;
        }
    };

    // Writing `for<'a> fn(&'a str)` twice gives rustc two different lifetimes.
    let actual = names.role.clone();
    let matched = quote!(#aktor::dispatch::On<#function_type, #actual>);
    let declared_role = match role {
        Some(role) => quote!(#aktor::dispatch::With<#role>),
        None => quote!(#aktor::dispatch::Without),
    };
    let on_same_role =
        |kind: &TokenStream| quote!(#aktor::dispatch::SameRole<#kind, #declared_role, #actual>);

    let operation = match &options.name {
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
            let names = patterns.iter().copied().map(argument_name);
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
    let carried = generics.params.iter();
    let carried_types = names::binding(&mut names.reserved, "__AktorTypes");

    // A unit struct for `fn input` would turn `let __aktor_input` into a pattern matching that struct.
    let item = quote! {
        #(#lints)*
        #[doc(hidden)]
        #[allow(missing_debug_implementations)]
        #visibility struct #export<#(#carried,)* #carried_types> #clause {
            marker: ::core::marker::PhantomData<(fn(#(*const #markers),*), #carried_types)>,
        }
    };

    let impl_generics = signature::without_static(&generics);
    let (impl_params, _, impl_clause) = impl_generics.split_for_impl();

    let bindings: Vec<_> = patterns
        .iter()
        .enumerate()
        .map(|(n, pattern)| match pattern {
            Pat::Ident(pattern) if pattern.subpat.is_none() => pattern.ident.clone(),
            _ => names::binding(&mut names.reserved, &format!("__aktor_arg_{}", n + 1)),
        })
        .collect();
    let values = tuple(&bindings);

    let (run, method_impl) = match method {
        Some((signature, body)) => {
            let state_name = &names.state;

            let method_impl = quote! {
                #(#lints)*
                #uses_deprecated
                impl #impl_params #export_type #impl_clause {
                    #(#implementation)*
                    #[allow(clippy::unused_async)]
                    #signature #body
                }
            };

            let call = quote!(Self::#name(#state_name, #(#bindings),*));
            let call = if plain {
                quote!(async move { #call })
            } else {
                call
            };
            let run = quote! {
                fn run(
                    #state_name: &#mut_token #state_type, #values: #input
                ) -> impl ::core::future::Future<Output = #aktor::dispatch::Output<#function_type>> {
                    #call
                }
            };
            (run, Some(method_impl))
        }
        None => {
            let run = signature::run(
                &function,
                state,
                &patterns,
                &mut names,
                &aktor,
                &input,
                &function_type,
            );
            (quote!(#(#implementation)* #run), None)
        }
    };

    let export_trait = if mutable {
        quote!(Export)
    } else {
        quote!(ReadExport)
    };
    // Moving this await into aktor makes rustc recheck bounds like `T: Into<Cow<'static, str>>`
    // when spawning the call, which fails even for `&'static str`.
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
            ) -> (__AktorLease, #aktor::dispatch::Output<#function_type>) {
                let output = <Self as #aktor::dispatch::#export_trait>::run(&#mut_token #lease, #input_name).await;
                (#lease, output)
            }
        }
    });
    let body = quote! {
        #(#lints)*
        #uses_deprecated
        impl #impl_params #aktor::dispatch::#export_trait for #export_type #impl_clause {
            type Function = #function_type;
            #constants
            #run
            #open
        }

        #method_impl
    };

    if generic {
        let params: Vec<_> = generics
            .params
            .iter()
            .filter_map(|param| match param {
                GenericParam::Type(param) => Some(param.ident.unraw().to_string()),
                GenericParam::Const(param) => Some(param.ident.unraw().to_string()),
                GenericParam::Lifetime(_) => None,
            })
            .collect();
        let suggestion = format!("use_{}_{}_call_instead", name.unraw(), params.join("_"));
        names.mode = names::binding(&mut names.reserved, &suggestion);
    }

    let attributes = attributes::wrapper(&function.attributes)?;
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

        // For `state: &T` rustc can't tell a state reference from a guard.
        let kind = if let Type::Path(path) = state_type
            && generics
                .type_params()
                .any(|param| path.path.is_ident(&param.ident))
        {
            quote!(#aktor::dispatch::Native<#mode>)
        } else {
            quote!(#mode)
        };

        let same_role = on_same_role(&kind);
        let call_body = if generic {
            let runs = if mutable {
                quote!(#aktor::dispatch::Runs::<#export_type>(::core::marker::PhantomData))
            } else {
                quote!(#aktor::dispatch::Reads::<#export_type>(::core::marker::PhantomData))
            };

            quote! {
                #aktor::AktorCall::new(
                    #aktor::call::Built::new(
                        #aktor::call::Parts {
                            target: #app,
                            input: #values,
                            operation: #aktor::dispatch::operation::<#function_type>(),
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
            #(#attributes)*
            #uses_deprecated
            #[track_caller]
            #visibility fn #name<
                #future, #(#parameters,)*
                #target: #aktor::dispatch::#dispatch<#kind, #matched> + #same_role, #mode, #actual: 'static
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
        let same_role = on_same_role(&quote!(#mode));

        quote! {
            #(#attributes)*
            #uses_deprecated
            #[track_caller]
            #visibility fn #name<
                #target: #aktor::dispatch::Transport<#state_type, #input, #output, #actual, #codec, #mode> + #same_role,
                #mode, #actual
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
    let split = split(&options, &aktor, body, page);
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

// On a macro error, keeping the original fn gives another type error at every call on a handle.
pub fn original_item(item: TokenStream) -> Option<TokenStream> {
    match syn::parse2(item) {
        Ok(item @ (syn::Item::Struct(_) | syn::Item::Enum(_) | syn::Item::Impl(_))) => {
            Some(quote!(#item))
        }
        _ => None,
    }
}

fn split(
    options: &input::Options,
    aktor: &TokenStream,
    mut body: TokenStream,
    page: TokenStream,
) -> TokenStream {
    if options.worker {
        body = quote!(#aktor::__aktor_body! { body { #body } page { #page } });
    }
    if options.remote {
        body = quote!(#aktor::__aktor_remote_body! { body { #body } page { #page } });
    }
    body
}

fn state_path(options: &input::Options, item: impl ToTokens) -> syn::Result<TokenStream> {
    if let Some(role) = &options.role {
        return Err(syn::Error::new_spanned(
            role,
            "use `#[aktor(role = Type)]` on the functions and wrap the actor in `AktorRole`",
        ));
    }
    if let Some(wire_name) = &options.name {
        return Err(syn::Error::new_spanned(
            wire_name,
            "only functions support the `name` option",
        ));
    }
    if !options.worker && !options.remote {
        return Err(syn::Error::new_spanned(
            item,
            "remove #[aktor] from local state and impls. Use #[aktor(worker)] for a browser worker or #[aktor(remote)] for a remote server",
        ));
    }

    path::aktor(options.crate_path.as_ref())
}

pub fn expand_state(options: input::Options, state: input::OwnedState) -> syn::Result<TokenStream> {
    let input::OwnedState {
        attributes,
        visibility,
        name,
        tokens,
    } = state;

    let aktor = state_path(&options, &name)?;
    let attributes = attributes::select(
        &attributes,
        &["doc", "cfg", "allow", "deprecated", "must_use"],
    )?;
    let page = quote!(#(#attributes)* #[derive(::core::fmt::Debug)] #visibility enum #name {});

    Ok(split(&options, &aktor, tokens, page))
}

pub fn expand_impl(options: input::Options, item: &syn::ItemImpl) -> syn::Result<TokenStream> {
    let aktor = state_path(&options, &item.self_ty)?;

    Ok(split(&options, &aktor, quote!(#item), TokenStream::new()))
}

// Renaming an unused argument from `to` to `_to` shouldn't break the handshake.
fn argument_name(pattern: &Pat) -> String {
    let Pat::Ident(pattern) = pattern else {
        return "_".into();
    };

    let name = pattern.ident.unraw().to_string();
    match name.trim_start_matches('_') {
        "" => "_".into(),
        name => name.into(),
    }
}
