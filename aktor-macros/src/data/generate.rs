use super::{
    Member, Shape,
    bounds::add_bounds,
    parse::{check_variant, is_packed, options},
};
use crate::{names, path};
use proc_macro2::{Literal, TokenStream};
use quote::{ToTokens, quote, quote_spanned};
use std::{
    collections::HashSet,
    hash::{DefaultHasher, Hash, Hasher},
};
use syn::{Data, DeriveInput, Ident, parse_quote, spanned::Spanned};

pub fn expand(input: DeriveInput) -> syn::Result<TokenStream> {
    let options = options(&input.attrs)?;
    let aktor = path::data(options.krate)?;
    let data = quote!(#aktor::data);
    let name = &input.ident;
    let mut generics = input.generics.clone();

    let mut reserved = HashSet::new();
    let tokens = input.to_token_stream();
    let macro_syntax = names::collect(tokens.clone(), &mut reserved);

    // We can't see which names a macro will expand to, so we add a hash to avoid collisions.
    let suffix = macro_syntax.then(|| {
        let mut hash = DefaultHasher::new();
        tokens.to_string().hash(&mut hash);
        format!("_{:016x}", hash.finish())
    });
    let suffix = suffix.unwrap_or_default();
    let writer = names::binding(&mut reserved, &format!("__aktor_writer{suffix}"));
    let reader = names::binding(&mut reserved, &format!("__aktor_reader{suffix}"));
    let tag = names::binding(&mut reserved, &format!("__aktor_tag{suffix}"));
    let columns = names::binding(&mut reserved, &format!("__aktor_columns{suffix}"));
    let in_columns = names::binding(
        &mut reserved,
        &format!("__AKTOR_COLUMNS{}", suffix.to_uppercase()),
    );
    let wire = &writer;

    let bounded = options.bound.is_some();

    if let Some(bound) = options.bound {
        generics.make_where_clause().predicates.extend(bound);
    }

    let mut shapes = Vec::new();
    let variants = match input.data {
        Data::Struct(structure) => {
            shapes.push(Shape::parse(structure.fields)?);
            None
        }
        Data::Enum(enumeration) => {
            let variants = enumeration
                .variants
                .into_iter()
                .map(|variant| {
                    check_variant(&variant)?;
                    shapes.push(Shape::parse(variant.fields)?);
                    Ok(variant.ident)
                })
                .collect::<syn::Result<Vec<_>>>()?;

            Some(variants)
        }
        Data::Union(_) => {
            return Err(syn::Error::new_spanned(
                name,
                "AktorData supports structs and enums",
            ));
        }
    };

    if !bounded {
        add_bounds(&mut generics, name, &shapes, &aktor);
    }

    let checked = |result: TokenStream, member: &syn::Member| {
        let name = member.to_token_stream().to_string();
        quote!(#data::field(#result, ::core::any::type_name::<Self>(), #name)?)
    };

    // With the field type's span, missing AktorMaxLen errors point right at the field.
    let write = |field: &Member, value: TokenStream| {
        let result = match &field.max_len {
            Some(max) => {
                let ty = &field.ty;
                quote_spanned!(field.ty.span()=> #data::write_max::<#ty>(#writer, #value, const { #max }))
            }
            None => quote!(#data::Writer::write(#writer, #value)),
        };
        let call = checked(result, &field.name);
        quote!(#call;)
    };
    let read = |field: &Member| {
        let result = match &field.max_len {
            Some(max) => {
                let ty = &field.ty;
                quote_spanned!(field.ty.span()=> #data::read_max::<#ty>(#reader, const { #max }))
            }
            None => quote!(#data::Reader::read(#reader)),
        };
        checked(result, &field.name)
    };

    let fields = |shape: &Shape| {
        let fields = shape
            .members
            .iter()
            .filter(|field| !field.skip)
            .map(|field| {
                let Member {
                    name, ty, max_len, ..
                } = field;
                let name = name.to_token_stream().to_string();
                let limit = max_len
                    .as_ref()
                    .map(|max| quote!(#wire.usize(const { #max });));

                quote! {
                    #wire.name(#name);
                    #wire.ty::<#ty>();
                    #limit
                }
            });

        quote!(#(#fields)*)
    };
    let fieldless = shapes.iter().all(|shape| shape.members.is_empty());
    let wire_shape = match &variants {
        None => {
            let fields = fields(&shapes[0]);
            quote! {
                #wire.name("struct");
                #fields
            }
        }
        Some(variants) if fieldless => {
            let names = variants.iter().map(Ident::to_string);
            quote!(#wire.unit_variants(&[#(#names),*]);)
        }
        Some(variants) => {
            let variants = variants.iter().zip(&shapes).map(|(variant, shape)| {
                let variant = variant.to_string();
                let fields = fields(shape);
                quote! {
                    #wire.name("variant");
                    #wire.name(#variant);
                    #fields
                    #wire.name("");
                }
            });
            quote! {
                #wire.name("enum");
                #(#variants)*
            }
        }
    };

    let sizes = shapes.iter().map(|shape| {
        let fields = shape.members.iter().map(|field| {
            let ty = &field.ty;
            if field.skip {
                quote!(#data::opaque_size::<#ty>())
            } else {
                quote!(<#ty as #aktor::AktorData>::INLINE)
            }
        });
        quote!(&[#(#fields),*])
    });
    let inline = quote!(#data::aggregate_size::<Self>(&[#(#sizes),*]));

    let mut extra = TokenStream::new();
    let (encode, decode) = match variants {
        None => {
            let shape = &shapes[0];
            let packed = is_packed(&input.attrs)?;
            let active: Vec<_> = shape.members.iter().filter(|field| !field.skip).collect();

            if packed && !generics.params.is_empty() {
                for field in &active {
                    let ty = &field.ty;
                    generics
                        .make_where_clause()
                        .predicates
                        .push(parse_quote!(#ty: ::core::marker::Copy));
                }
            }

            if packed && let Some(field) = active.iter().find(|field| field.max_len.is_some()) {
                return Err(syn::Error::new_spanned(
                    &field.ty,
                    "packed structs send Copy fields, there's no length for max_len to check",
                ));
            }

            if !packed && !active.is_empty() {
                let layouts = active.iter().map(|field| {
                    let ty = &field.ty;
                    quote!(<#ty as #aktor::AktorData>::ROW)
                });
                let surveys = active.iter().map(|field| {
                    let Member { name, ty, .. } = field;
                    quote!(<#ty as #aktor::AktorData>::survey_row(&self.#name, #columns);)
                });

                let writes = active.iter().map(|field| {
                    let Member { name: member, ty, .. } = field;
                    let limit = field.max_len.as_ref().map(|max| {
                        let check = quote_spanned!(field.ty.span()=> #data::check_max::<#ty>(&self.#member, const { #max }));
                        let call = checked(check, member);
                        quote!(#call;)
                    });
                    let call = checked(
                        quote!(#writer.write_field::<#ty, #in_columns>(&self.#member, #columns)),
                        member,
                    );
                    quote!(#limit #call;)
                });
                let restored = shape.restore(quote!(Self), |_, field| {
                    let ty = &field.ty;
                    let result = match &field.max_len {
                        Some(max) => {
                            quote_spanned!(field.ty.span()=> #data::read_max_field::<#ty, #in_columns>(#reader, #columns, const { #max }))
                        }
                        None => quote!(#reader.read_field::<#ty, #in_columns>(#columns)),
                    };
                    checked(result, &field.name)
                });

                extra = quote! {
                    const ROW: #data::Layout = #data::Layout::fields(&[#(#layouts),*]);

                    #[inline]
                    fn survey_row(&self, #columns: &mut #data::Survey<'_>) {
                        #(#surveys)*
                    }

                    #[inline]
                    fn encode_row<const #in_columns: ::core::primitive::bool>(
                        &self,
                        #writer: &mut #data::Writer,
                        #columns: &mut #data::Pack<'_>,
                    ) -> ::core::result::Result<(), #data::DataError> {
                        #(#writes)*
                        ::core::result::Result::Ok(())
                    }

                    #[inline]
                    fn decode_row<const #in_columns: ::core::primitive::bool>(
                        #reader: &mut #data::Reader<'_>,
                        #columns: &mut #data::Unpack<'_>,
                    ) -> ::core::result::Result<Self, #data::DataError> {
                        ::core::result::Result::Ok(#restored)
                    }
                };

                (
                    quote!(#aktor::AktorData::encode_row::<false>(self, #writer, &mut ::core::default::Default::default())),
                    quote!(<Self as #aktor::AktorData>::decode_row::<false>(#reader, &mut ::core::default::Default::default())),
                )
            } else {
                let writes = active.iter().map(|field| {
                    let member = &field.name;

                    let result = quote_spanned!(field.ty.span()=> #data::write_packed(#writer, self.#member));
                    let call = checked(result, member);
                    quote!(#call;)
                });
                let restored = shape.restore(quote!(Self), |_, field| read(field));

                (
                    quote! {
                        #(#writes)*
                        ::core::result::Result::Ok(())
                    },
                    quote!(::core::result::Result::Ok(#restored)),
                )
            }
        }
        Some(variants) if variants.is_empty() => (
            quote!(match *self {}),
            quote!(::core::result::Result::Err(#data::DataError::empty_enum::<Self>())),
        ),
        Some(variants) => {
            let field_count = shapes
                .iter()
                .map(|shape| shape.members.len())
                .max()
                .unwrap_or(0);
            let bindings: Vec<Ident> = (1..=field_count)
                .map(|index| names::binding(&mut reserved, &format!("__aktor_field_{index}")))
                .collect();
            let mut writes = Vec::new();
            let mut reads = Vec::new();

            for (index, (variant, shape)) in variants.iter().zip(&shapes).enumerate() {
                let index = Literal::usize_unsuffixed(index);
                let pattern = shape
                    .members
                    .iter()
                    .zip(&bindings)
                    .map(|(field, binding)| match field.skip {
                        true => quote!(_),
                        false => quote!(#binding),
                    })
                    .collect();
                let pattern = shape.construct(quote!(Self::#variant), pattern);
                let fields = shape
                    .members
                    .iter()
                    .zip(&bindings)
                    .filter(|(field, _)| !field.skip)
                    .map(|(field, binding)| write(field, quote!(#binding)));

                if fieldless {
                    writes.push(quote!(#pattern => #index,));
                } else {
                    writes.push(quote! {
                        #pattern => {
                            #data::Writer::length(#writer, #index);
                            #(#fields)*
                        }
                    });
                }

                let restored = shape.restore(quote!(Self::#variant), |_, field| read(field));
                reads.push(quote!(#index => ::core::result::Result::Ok(#restored)));
            }

            let write_tag = if fieldless {
                if variants.len() > 1 {
                    let width = (variants.len() - 1).ilog2() + 1;
                    extra = quote! {
                        const ROW: #data::Layout = #data::Layout::BITS;

                        #[inline]
                        fn survey_row(&self, #columns: &mut #data::Survey<'_>) {
                            #columns.bits(#width);
                        }

                        #[inline]
                        fn encode_row<const #in_columns: ::core::primitive::bool>(
                            &self,
                            #writer: &mut #data::Writer,
                            #columns: &mut #data::Pack<'_>,
                        ) -> ::core::result::Result<(), #data::DataError> {
                            #columns.bits(#writer, match self { #(#writes)* }, #width);
                            ::core::result::Result::Ok(())
                        }

                        #[inline]
                        fn decode_row<const #in_columns: ::core::primitive::bool>(
                            _: &mut #data::Reader<'_>,
                            #columns: &mut #data::Unpack<'_>,
                        ) -> ::core::result::Result<Self, #data::DataError> {
                            match #columns.bits(#width)? as ::core::primitive::usize {
                                #(#reads,)*
                                #tag => ::core::result::Result::Err(#data::DataError::variant::<Self>(#tag)),
                            }
                        }
                    };
                }
                quote!(#data::Writer::length(#writer, match self { #(#writes)* });)
            } else {
                quote! {
                    #[allow(unused_imports)]
                    use ::core::mem::{#(drop as #bindings),*};

                    match self { #(#writes)* }
                }
            };

            (
                quote! {
                    #write_tag
                    ::core::result::Result::Ok(())
                },
                quote! {
                    match #data::field(
                        #data::Reader::length(#reader), ::core::any::type_name::<Self>(), "tag"
                    )? {
                        #(#reads,)*
                        #tag => ::core::result::Result::Err(#data::DataError::variant::<Self>(#tag)),
                    }
                },
            )
        }
    };

    let (implementation, arguments, bounds) = generics.split_for_impl();
    // A const in the caller's scope can turn a parameter into a pattern. We shadow it unless the bounds contain macros.
    let opaque_bounds =
        macro_syntax && names::collect(quote!(#implementation #bounds), &mut HashSet::new());
    let parameter_imports = (!opaque_bounds).then(|| {
        quote! {
            #[allow(unused_imports)]
            use ::core::mem::{drop as #writer, drop as #reader, drop as #tag, drop as #columns};
        }
    });

    Ok(quote! {
        const _: () = {
            #parameter_imports

            impl #implementation #aktor::AktorData for #name #arguments #bounds {
                const INLINE: ::core::primitive::usize = #inline;

                #extra

                #[inline]
                fn wire_shape(#wire: &mut #data::WireShape) {
                    #wire_shape
                }

                #[inline]
                fn encode_data(
                    &self,
                    #writer: &mut #data::Writer,
                ) -> ::core::result::Result<(), #data::DataError> {
                    #encode
                }

                #[inline]
                fn decode_data(
                    #reader: &mut #data::Reader<'_>,
                ) -> ::core::result::Result<Self, #data::DataError> {
                    #decode
                }
            }
        };
    })
}
