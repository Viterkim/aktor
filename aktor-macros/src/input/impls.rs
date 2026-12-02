use super::*;
use syn::{
    AttrStyle, Attribute,
    ext::IdentExt,
    parse::{Parse, ParseStream},
};

impl Parse for Options {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let mut crate_path = None;
        let mut role = None;
        let mut name: Option<syn::LitStr> = None;
        let mut worker = false;
        let mut remote = false;
        let mut latest = false;

        while !input.is_empty() {
            let option = input.call(Ident::parse_any)?;
            let flag = match option.to_string().as_str() {
                "remote" => Some(&mut remote),
                "latest" => Some(&mut latest),
                "worker" => Some(&mut worker),
                _ => None,
            };
            if let Some(flag) = flag {
                if *flag {
                    return Err(syn::Error::new(
                        option.span(),
                        format!("duplicate `{option}` option"),
                    ));
                }

                *flag = true;

                if input.is_empty() {
                    break;
                }

                input.parse::<syn::Token![,]>()?;
                continue;
            }

            if option == "name" {
                if name.is_some() {
                    return Err(syn::Error::new(option.span(), "duplicate `name` option"));
                }

                input.parse::<syn::Token![=]>()?;

                let written: syn::LitStr = input.parse()?;

                if written.value().is_empty() {
                    return Err(syn::Error::new(
                        written.span(),
                        "the operation name can't be empty",
                    ));
                }

                name = Some(written);

                if input.is_empty() {
                    break;
                }

                input.parse::<syn::Token![,]>()?;
                continue;
            }

            let value = match option.to_string().as_str() {
                "crate" => &mut crate_path,
                "role" => &mut role,
                _ => {
                    return Err(syn::Error::new(
                        option.span(),
                        format!("unknown #[aktor] option `{option}`"),
                    ));
                }
            };

            if value.is_some() {
                return Err(syn::Error::new(
                    option.span(),
                    format!("duplicate `{option}` option"),
                ));
            }

            input.parse::<syn::Token![=]>()?;
            *value = Some(input.parse()?);

            if input.is_empty() {
                break;
            }

            input.parse::<syn::Token![,]>()?;
        }

        Ok(Self {
            crate_path,
            role,
            name,
            remote,
            worker,
            latest,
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

        Self::new(attributes, visibility, signature, body)
    }
}
