use syn::{Attribute, Meta, Path, Token, parse_quote, punctuated::Punctuated};

const SIGNATURE_LINTS: [&str; 3] = [
    "clippy::too_many_arguments",
    "clippy::type_complexity",
    "non_snake_case",
];

pub fn wrapper(attributes: &[Attribute]) -> syn::Result<Vec<Attribute>> {
    map(attributes, |meta| {
        if meta.path().is_ident("expect") {
            return expected(meta, on_signature);
        }

        let kept = [
            "doc",
            "cfg",
            "allow",
            "warn",
            "deny",
            "forbid",
            "deprecated",
            "must_use",
            "inline",
            "cold",
        ];
        Ok(only(&kept, meta))
    })
}

// deny and warn would trip on generated code.
pub fn lints(attributes: &[Attribute]) -> syn::Result<Vec<Attribute>> {
    map(attributes, |meta| match meta.path().is_ident("expect") {
        true => expected(meta, |_| false),
        false => Ok(only(&["allow", "cfg"], meta)),
    })
}

pub fn select(attributes: &[Attribute], names: &[&str]) -> syn::Result<Vec<Attribute>> {
    map(attributes, |meta| Ok(only(names, meta)))
}

pub fn hidden(attributes: &[Attribute]) -> syn::Result<Vec<Attribute>> {
    map(attributes, |meta| {
        let hidden = matches!(meta, Meta::List(list)
            if list.path.is_ident("doc") && list.tokens.to_string() == "hidden");
        Ok(hidden.then(|| meta.clone()).into_iter().collect())
    })
}

// The rest goes on the wrapper, rustc complains about most of it on the method of an impl.
pub fn implementation(attributes: &[Attribute]) -> syn::Result<Vec<Attribute>> {
    map(attributes, |meta| {
        if meta.path().is_ident("expect") {
            return expected(meta, |lint| !on_signature(lint));
        }

        let wrapper = ["deprecated", "track_caller", "must_use", "doc", "cfg"];
        Ok(if wrapper.iter().any(|name| meta.path().is_ident(name)) {
            Vec::new()
        } else {
            vec![meta.clone()]
        })
    })
}

fn only(names: &[&str], meta: &Meta) -> Vec<Meta> {
    let kept = names.iter().any(|name| meta.path().is_ident(name));
    kept.then(|| meta.clone()).into_iter().collect()
}

fn on_signature(lint: &Path) -> bool {
    let written: Vec<_> = lint.segments.iter().map(|s| s.ident.to_string()).collect();
    SIGNATURE_LINTS.contains(&written.join("::").as_str())
}

/// An `expect` that doesn't come true is a warning, so a lint is only expected where it can come up.
fn expected(meta: &Meta, here: fn(&Path) -> bool) -> syn::Result<Vec<Meta>> {
    let list = meta.require_list()?;
    let written = list.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)?;
    let (reason, lints): (Vec<_>, Vec<_>) = written
        .into_iter()
        .partition(|meta| matches!(meta, Meta::NameValue(_)));
    let (expect, allow): (Vec<_>, Vec<_>) = lints.into_iter().partition(|lint| here(lint.path()));

    let mut output = Vec::new();
    if !expect.is_empty() {
        output.push(parse_quote!(expect(#(#expect,)* #(#reason),*)));
    }
    if !allow.is_empty() {
        output.push(parse_quote!(allow(#(#allow,)* #(#reason),*)));
    }
    Ok(output)
}

fn map(
    attributes: &[Attribute],
    kept: impl Fn(&Meta) -> syn::Result<Vec<Meta>>,
) -> syn::Result<Vec<Attribute>> {
    let mut output = Vec::new();

    for attribute in attributes {
        for meta in map_meta(&attribute.meta, &kept)? {
            let mut attribute = attribute.clone();
            attribute.meta = meta;
            output.push(attribute);
        }
    }

    Ok(output)
}

fn map_meta(
    meta: &Meta,
    kept: &impl Fn(&Meta) -> syn::Result<Vec<Meta>>,
) -> syn::Result<Vec<Meta>> {
    let list = match meta {
        Meta::List(list) if list.path.is_ident("cfg_attr") => list,
        Meta::Path(_) | Meta::NameValue(_) | Meta::List(_) => return kept(meta),
    };

    let arguments = list.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)?;
    let mut arguments = arguments.into_iter();
    let Some(condition) = arguments.next() else {
        return Err(syn::Error::new_spanned(list, "cfg_attr needs a condition"));
    };

    let mut attributes = Vec::new();
    for meta in arguments {
        attributes.extend(map_meta(&meta, kept)?);
    }

    Ok(if attributes.is_empty() {
        Vec::new()
    } else {
        vec![parse_quote!(cfg_attr(#condition, #(#attributes),*))]
    })
}
