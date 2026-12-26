use super::*;
use syn::{
    AttrStyle, Attribute, Token,
    ext::IdentExt,
    parse::{Parse, ParseStream},
};

impl Parse for Options {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let mut crate_path = None;
        let mut role = None;
        let mut name = None;
        let mut worker = false;
        let mut remote = false;

        while !input.is_empty() {
            let option = input.call(Ident::parse_any)?;

            match option.to_string().as_str() {
                "worker" if !worker => worker = true,
                "remote" if !remote => remote = true,
                "crate" if crate_path.is_none() => {
                    input.parse::<Token![=]>()?;
                    crate_path = Some(input.parse()?);
                }
                "role" if role.is_none() => {
                    input.parse::<Token![=]>()?;
                    role = Some(input.parse()?);
                }
                "name" if name.is_none() => {
                    input.parse::<Token![=]>()?;
                    let written: syn::LitStr = input.parse()?;

                    if written.value().is_empty() {
                        return Err(syn::Error::new(
                            written.span(),
                            "the operation name can't be empty",
                        ));
                    }
                    name = Some(written);
                }
                "worker" | "remote" | "crate" | "role" | "name" => {
                    return Err(syn::Error::new(
                        option.span(),
                        format!("duplicate `{option}` option"),
                    ));
                }
                "latest" => {
                    return Err(syn::Error::new(
                        option.span(),
                        "every #[aktor] function has `.latest()`, remove `latest` from the options",
                    ));
                }
                _ => {
                    return Err(syn::Error::new(
                        option.span(),
                        format!("unknown #[aktor] option `{option}`"),
                    ));
                }
            }

            if !input.is_empty() {
                input.parse::<Token![,]>()?;
            }
        }

        Ok(Self {
            crate_path,
            role,
            name,
            remote,
            worker,
        })
    }
}

impl Parse for Item {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let ahead = input.fork();
        ahead.call(Attribute::parse_outer)?;
        ahead.parse::<syn::Visibility>()?;

        if ahead.peek(Token![struct]) || ahead.peek(Token![enum]) {
            return input.parse().map(Self::State);
        }
        if ahead.peek(Token![impl]) || ahead.peek(Token![unsafe]) && ahead.peek2(Token![impl]) {
            return input.parse().map(Self::Impl);
        }

        input.parse().map(Self::Function)
    }
}

impl Parse for OwnedState {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let written = input.fork().parse()?;
        let attributes = input.call(Attribute::parse_outer)?;
        let visibility = input.parse()?;
        input.call(Ident::parse_any)?;
        let name: Ident = input.parse()?;

        let generics: syn::Generics = input.parse()?;
        if !generics.params.is_empty() {
            return Err(syn::Error::new_spanned(
                generics,
                format!(
                    "whoever calls it has to name this type too, so it can't have parameters. Write the ones you use into a struct of its own, like `struct Database({name}<Sqlite>);`"
                ),
            ));
        }
        input.parse::<TokenStream>()?;

        Ok(Self {
            attributes,
            visibility,
            name,
            written,
        })
    }
}

impl Parse for Function {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let mut attributes = input.call(Attribute::parse_outer)?;
        let visibility = input.parse()?;
        let signature = input.parse()?;
        let content;
        let braces = syn::braced!(content in input);
        let inner = content.call(Attribute::parse_inner)?;
        for mut attr in inner {
            attr.style = AttrStyle::Outer;
            attributes.push(attr);
        }

        let mut body = Group::new(proc_macro2::Delimiter::Brace, content.parse()?);
        body.set_span(braces.span.join());

        Ok(Self {
            attributes,
            visibility,
            signature,
            body,
        })
    }
}
