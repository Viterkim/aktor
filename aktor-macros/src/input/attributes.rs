use syn::{Attribute, Meta, Path, Token, parse_quote, punctuated::Punctuated};

pub fn wrapper(attributes: &[Attribute]) -> syn::Result<Vec<Attribute>> {
    map(attributes, |meta| {
        if meta.path().is_ident("expect") {
            return expected(meta, on_signature);
        }

        let names = [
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
        Ok(only(&names, meta))
    })
}

// Copying `deny` and `warn` here would apply the user's lints to generated code.
pub fn lints(attributes: &[Attribute]) -> syn::Result<Vec<Attribute>> {
    map(attributes, |meta| {
        if meta.path().is_ident("expect") {
            return expected(meta, |_| false);
        }

        Ok(only(&["allow", "cfg"], meta))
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
    if names.iter().any(|name| meta.path().is_ident(name)) {
        vec![meta.clone()]
    } else {
        Vec::new()
    }
}

fn on_signature(lint: &Path) -> bool {
    let mut segments = lint.segments.iter();
    match (segments.next(), segments.next(), segments.next()) {
        (Some(name), None, _) => name.ident == "non_snake_case",
        (Some(tool), Some(name), None) if tool.ident == "clippy" => {
            name.ident == "too_many_arguments" || name.ident == "type_complexity"
        }
        _ => false,
    }
}

// Duplicating `expect` triggers an unfulfilled lint warning on one of the functions.
fn expected(meta: &Meta, should_expect: fn(&Path) -> bool) -> syn::Result<Vec<Meta>> {
    let list = meta.require_list()?;
    let arguments = list.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)?;
    let (reason, lints): (Vec<_>, Vec<_>) = arguments
        .into_iter()
        .partition(|meta| matches!(meta, Meta::NameValue(_)));
    let (expect, allow): (Vec<_>, Vec<_>) = lints
        .into_iter()
        .partition(|lint| should_expect(lint.path()));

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
    filter: impl Fn(&Meta) -> syn::Result<Vec<Meta>>,
) -> syn::Result<Vec<Attribute>> {
    let mut output = Vec::new();

    for attribute in attributes {
        for meta in map_meta(&attribute.meta, &filter)? {
            let mut attribute = attribute.clone();
            attribute.meta = meta;
            output.push(attribute);
        }
    }

    Ok(output)
}

fn map_meta(
    meta: &Meta,
    filter: &impl Fn(&Meta) -> syn::Result<Vec<Meta>>,
) -> syn::Result<Vec<Meta>> {
    let list = match meta {
        Meta::List(list) if list.path.is_ident("cfg_attr") => list,
        Meta::Path(_) | Meta::NameValue(_) | Meta::List(_) => return filter(meta),
    };

    let arguments = list.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)?;
    let mut arguments = arguments.into_iter();
    let Some(condition) = arguments.next() else {
        return Err(syn::Error::new_spanned(list, "cfg_attr needs a condition"));
    };

    let mut attributes = Vec::new();
    for meta in arguments {
        attributes.extend(map_meta(&meta, filter)?);
    }

    Ok(if attributes.is_empty() {
        Vec::new()
    } else {
        vec![parse_quote!(cfg_attr(#condition, #(#attributes),*))]
    })
}
