use super::*;
use crate::input::Function;
use crate::names::{Names, binding};
use proc_macro2::{Group, Span};
use quote::{quote, quote_spanned};
use syn::{Attribute, Pat, PatType, ReturnType};

fn unpack(patterns: &[&Pat], names: &mut Names) -> (TokenStream, TokenStream) {
    if patterns.iter().all(|pattern| plain(pattern)) {
        return (tuple(patterns), TokenStream::new());
    }

    // `_` in the tuple would leave that argument behind and drop it after the others. So every argument gets its own
    // `let`, like rustc does it for an async fn.
    let taken: Vec<_> = (1..=patterns.len())
        .map(|n| binding(&mut names.reserved, &format!("__aktor_taken_{n}")))
        .collect();
    let statements = patterns.iter().zip(&taken).map(|(pattern, taken)| {
        let again = (!plain(pattern)).then(|| quote!(let #taken = #taken;));
        quote!(#again let #pattern = #taken;)
    });

    (tuple(&taken), quote!(#(#statements)*))
}

fn plain(pattern: &Pat) -> bool {
    matches!(pattern, Pat::Ident(pattern) if pattern.by_ref.is_none() && pattern.subpat.is_none())
}

/// Nested after the eleventh, std's traits for tuples stop at twelve.
pub fn tuple<T: quote::ToTokens>(args: &[T]) -> TokenStream {
    if args.len() <= 12 {
        return quote!((#(#args,)*));
    }

    let (head, tail) = args.split_at(11);
    let tail = tuple(tail);
    quote!((#(#head,)* #tail))
}

pub fn hinted(output: &ReturnType) -> Option<&Type> {
    let ReturnType::Type(_, output) = output else {
        return None;
    };

    let mut declared = &**output;
    loop {
        match declared {
            Type::Group(group) => declared = &group.elem,
            Type::Paren(paren) => declared = &paren.elem,
            _ => break,
        }
    }

    match declared {
        Type::Path(path) if !never_result(path) => Some(output),
        _ => None,
    }
}

pub fn has_macro(attributes: &[Attribute]) -> bool {
    const BUILT_IN: [&str; 7] = [
        "allow", "warn", "deny", "forbid", "expect", "inline", "cold",
    ];

    attributes
        .iter()
        .any(|attribute| !BUILT_IN.iter().any(|name| attribute.path().is_ident(name)))
}

// Braces with the user's span at the end of our block get `unused_braces`, so these look like the macro's own.
fn body(function: &Function) -> Group {
    let mut body = function.body.clone();

    body.set_span(Span::mixed_site().located_at(body.span()));
    body
}

pub fn with_hint(
    function: &Function,
    names: &mut Names,
    aktor: &TokenStream,
    output: &Type,
) -> TokenStream {
    let marker = binding(&mut names.reserved, "__aktor_result_type");
    let result = binding(&mut names.reserved, "__aktor_result");
    let body = body(function);

    // The first return never runs. It's there so Rust can infer the return type inside the block.
    let body = quote!({
        if let ::core::option::Option::Some(#result) = (&&#marker).aktor_hint() {
            return #result;
        }

        #body
    });
    let ran = if function.signature.asyncness.is_some() {
        quote!(async move #body.await)
    } else {
        // rustc puts the error for an `.await` in the body on this closure, so it gets the span of the user's `fn`.
        let closure = quote_spanned!(function.signature.fn_token.span=> move ||);
        quote!(#aktor::operation::ran(#closure #body))
    };

    quote! {
        use #aktor::operation::CallResult as _;
        let #marker = ::core::marker::PhantomData::<fn(_) -> #output>;
        let #result = #ran;
        (&#marker).aktor_turn()(#result)
    }
}

pub fn run(
    function: &Function,
    state: &PatType,
    patterns: &[&Pat],
    names: &mut Names,
    aktor: &TokenStream,
    input: &TokenStream,
    this: &TokenStream,
) -> TokenStream {
    let output = &function.signature.output;
    let (pattern, statements) = unpack(patterns, names);

    let Some(hint) = hinted(output) else {
        // rustc takes `for<'a>` in a result like `Box<dyn Fn(&str)>` for a stronger promise than the trait's.
        let nested = match output {
            ReturnType::Default => false,
            ReturnType::Type(_, output) => !matches!(&**output, Type::Path(path)
                if path.path.segments.iter().all(|segment| segment.arguments.is_none())),
        };
        let refining = nested.then(|| quote!(#[allow(refining_impl_trait)]));

        let body = if statements.is_empty() {
            let body = &function.body;
            quote!(#body)
        } else {
            let body = body(function);
            quote!({ #statements #body })
        };

        return quote! {
            #refining
            #[allow(unknown_lints, clippy::unused_async_trait_impl)]
            async fn run(#state, #pattern: #input) #output #body
        };
    };

    let (state_pattern, state_type) = (&state.pat, &state.ty);
    let state = &names.state;
    let taken = binding(&mut names.reserved, "__aktor_input");
    let marker = binding(&mut names.reserved, "__aktor_result_type");
    let result = binding(&mut names.reserved, "__aktor_result");
    let future = binding(&mut names.reserved, "__aktor_body");
    let body = body(function);

    quote! {
        fn run(#state: #state_type, #taken: #input) -> impl ::core::future::Future<Output = #aktor::dispatch::Output<#this>> {
            use #aktor::operation::CallResult as _;
            let #marker = ::core::marker::PhantomData::<fn(_) -> #hint>;
            let #future = async move {
                let #state_pattern = #state;
                let #pattern = #taken;
                #statements
                if let ::core::option::Option::Some(#result) = (&&#marker).aktor_hint() {
                    return #result;
                }

                #body
            };
            #aktor::operation::finished(#future, (&#marker).aktor_turn())
        }
    }
}

fn never_result(ty: &syn::TypePath) -> bool {
    const PLAIN: [&str; 19] = [
        "bool", "char", "f32", "f64", "u8", "u16", "u32", "u64", "u128", "usize", "i8", "i16",
        "i32", "i64", "i128", "isize", "String", "Vec", "Option",
    ];

    let mut segments = ty.path.segments.iter().rev();
    let Some(name) = segments.next() else {
        return false;
    };

    // er converts its own errors with `?`, an `ErResult` never carries `(E, String)`.
    name.ident == "ErResult"
        || segments.next().is_none() && PLAIN.iter().any(|plain| name.ident == plain)
}
