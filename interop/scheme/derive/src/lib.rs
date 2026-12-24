//! `#[derive(SchemeValue)]` — generates `ToDatum`, `FromDatum`, and `HasSchema`
//! implementations for Rust structs and enums bridging to `parrot-scheme`.

use proc_macro::TokenStream;
use quote::quote;
use syn::{Data, DeriveInput, Fields, parse_macro_input};

#[proc_macro_derive(SchemeValue)]
pub fn derive_scheme_value(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    match expand(input) {
        Ok(tokens) => tokens.into(),
        Err(err) => err.to_compile_error().into(),
    }
}

fn expand(input: DeriveInput) -> syn::Result<proc_macro2::TokenStream> {
    let name = &input.ident;
    let (impl_generics, ty_generics, where_clause) = input.generics.split_for_impl();

    match &input.data {
        Data::Struct(data) => match &data.fields {
            Fields::Named(fields) => {
                let idents: Vec<_> = fields
                    .named
                    .iter()
                    .map(|f| f.ident.as_ref().expect("named field"))
                    .collect();
                let names: Vec<String> = idents.iter().map(|i| i.to_string()).collect();
                let tys: Vec<_> = fields.named.iter().map(|f| &f.ty).collect();

                Ok(quote! {
                    impl #impl_generics ::parrot_scheme::ToDatum for #name #ty_generics #where_clause {
                        fn to_datum(&self) -> ::parrot_scheme::Result<::parrot_scheme::Datum> {
                            let mut entries = ::std::vec::Vec::new();
                            #(
                                entries.push(::parrot_scheme::Datum::List(
                                    ::std::vec![
                                        ::parrot_scheme::Datum::String(::std::string::String::from(#names)),
                                        ::parrot_scheme::ToDatum::to_datum(&self.#idents)?,
                                    ],
                                    ::core::option::Option::None,
                                ));
                            )*
                            ::core::result::Result::Ok(::parrot_scheme::Datum::List(
                                entries,
                                ::core::option::Option::None,
                            ))
                        }
                    }

                    impl #impl_generics ::parrot_scheme::FromDatum for #name #ty_generics #where_clause {
                        fn from_datum(datum: &::parrot_scheme::Datum) -> ::parrot_scheme::Result<Self> {
                            let ::parrot_scheme::Datum::List(items, ::core::option::Option::None) = datum else {
                                return ::core::result::Result::Err(::parrot_scheme::Error::InvalidValue);
                            };
                            let mut map = ::std::collections::BTreeMap::<&str, &::parrot_scheme::Datum>::new();
                            for item in items {
                                match item {
                                    ::parrot_scheme::Datum::List(pair, ::core::option::Option::None)
                                        if pair.len() == 2 =>
                                    {
                                        match &pair[0] {
                                            ::parrot_scheme::Datum::String(k)
                                            | ::parrot_scheme::Datum::Symbol(k) => {
                                                map.insert(k.as_str(), &pair[1]);
                                            }
                                            _ => {
                                                return ::core::result::Result::Err(
                                                    ::parrot_scheme::Error::InvalidValue,
                                                );
                                            }
                                        }
                                    }
                                    ::parrot_scheme::Datum::List(head, ::core::option::Option::Some(tail))
                                        if head.len() == 1 =>
                                    {
                                        match &head[0] {
                                            ::parrot_scheme::Datum::String(k)
                                            | ::parrot_scheme::Datum::Symbol(k) => {
                                                map.insert(k.as_str(), tail.as_ref());
                                            }
                                            _ => {
                                                return ::core::result::Result::Err(
                                                    ::parrot_scheme::Error::InvalidValue,
                                                );
                                            }
                                        }
                                    }
                                    _ => {
                                        return ::core::result::Result::Err(
                                            ::parrot_scheme::Error::InvalidValue,
                                        );
                                    }
                                }
                            }
                            ::core::result::Result::Ok(Self {
                                #(
                                    #idents: {
                                        let raw = map
                                            .get(#names)
                                            .copied()
                                            .ok_or(::parrot_scheme::Error::InvalidValue)?;
                                        <#tys as ::parrot_scheme::FromDatum>::from_datum(raw)?
                                    },
                                )*
                            })
                        }
                    }

                    impl #impl_generics ::parrot_scheme::HasSchema for #name #ty_generics #where_clause {
                        fn schema() -> ::parrot_scheme::Schema {
                            ::parrot_scheme::Schema::Record(::std::vec![
                                #(
                                    (
                                        ::std::string::String::from(#names),
                                        <#tys as ::parrot_scheme::HasSchema>::schema(),
                                    ),
                                )*
                            ])
                        }
                    }
                })
            }
            Fields::Unnamed(fields) if fields.unnamed.len() == 1 => {
                let ty = &fields.unnamed[0].ty;
                Ok(quote! {
                    impl #impl_generics ::parrot_scheme::ToDatum for #name #ty_generics #where_clause {
                        fn to_datum(&self) -> ::parrot_scheme::Result<::parrot_scheme::Datum> {
                            ::parrot_scheme::ToDatum::to_datum(&self.0)
                        }
                    }
                    impl #impl_generics ::parrot_scheme::FromDatum for #name #ty_generics #where_clause {
                        fn from_datum(datum: &::parrot_scheme::Datum) -> ::parrot_scheme::Result<Self> {
                            ::core::result::Result::Ok(Self(
                                <#ty as ::parrot_scheme::FromDatum>::from_datum(datum)?
                            ))
                        }
                    }
                    impl #impl_generics ::parrot_scheme::HasSchema for #name #ty_generics #where_clause {
                        fn schema() -> ::parrot_scheme::Schema {
                            <#ty as ::parrot_scheme::HasSchema>::schema()
                        }
                    }
                })
            }
            Fields::Unnamed(fields) => {
                let indices: Vec<syn::Index> =
                    (0..fields.unnamed.len()).map(syn::Index::from).collect();
                let tys: Vec<_> = fields.unnamed.iter().map(|f| &f.ty).collect();
                let expected_len = fields.unnamed.len();
                Ok(quote! {
                    impl #impl_generics ::parrot_scheme::ToDatum for #name #ty_generics #where_clause {
                        fn to_datum(&self) -> ::parrot_scheme::Result<::parrot_scheme::Datum> {
                            ::core::result::Result::Ok(::parrot_scheme::Datum::List(
                                ::std::vec![
                                    #( ::parrot_scheme::ToDatum::to_datum(&self.#indices)?, )*
                                ],
                                ::core::option::Option::None,
                            ))
                        }
                    }
                    impl #impl_generics ::parrot_scheme::FromDatum for #name #ty_generics #where_clause {
                        fn from_datum(datum: &::parrot_scheme::Datum) -> ::parrot_scheme::Result<Self> {
                            let ::parrot_scheme::Datum::List(items, ::core::option::Option::None) = datum else {
                                return ::core::result::Result::Err(::parrot_scheme::Error::InvalidValue);
                            };
                            if items.len() != #expected_len {
                                return ::core::result::Result::Err(::parrot_scheme::Error::InvalidValue);
                            }
                            ::core::result::Result::Ok(Self(
                                #( <#tys as ::parrot_scheme::FromDatum>::from_datum(&items[#indices])?, )*
                            ))
                        }
                    }
                    impl #impl_generics ::parrot_scheme::HasSchema for #name #ty_generics #where_clause {
                        fn schema() -> ::parrot_scheme::Schema {
                            ::parrot_scheme::Schema::Portable
                        }
                    }
                })
            }
            Fields::Unit => Ok(quote! {
                impl #impl_generics ::parrot_scheme::ToDatum for #name #ty_generics #where_clause {
                    fn to_datum(&self) -> ::parrot_scheme::Result<::parrot_scheme::Datum> {
                        ::core::result::Result::Ok(::parrot_scheme::Datum::Boolean(true))
                    }
                }
                impl #impl_generics ::parrot_scheme::FromDatum for #name #ty_generics #where_clause {
                    fn from_datum(datum: &::parrot_scheme::Datum) -> ::parrot_scheme::Result<Self> {
                        match datum {
                            ::parrot_scheme::Datum::Boolean(true)
                            | ::parrot_scheme::Datum::List(items, ::core::option::Option::None)
                                if true =>
                            {
                                let _ = datum;
                                ::core::result::Result::Ok(Self)
                            }
                            _ => ::core::result::Result::Err(::parrot_scheme::Error::InvalidValue),
                        }
                    }
                }
                impl #impl_generics ::parrot_scheme::HasSchema for #name #ty_generics #where_clause {
                    fn schema() -> ::parrot_scheme::Schema {
                        ::parrot_scheme::Schema::Bool
                    }
                }
            }),
        },
        Data::Enum(data) => {
            let mut to_arms = Vec::new();
            let mut from_arms = Vec::new();
            for variant in &data.variants {
                let vident = &variant.ident;
                let vname = vident.to_string();
                match &variant.fields {
                    Fields::Unit => {
                        to_arms.push(quote! {
                            Self::#vident => ::core::result::Result::Ok(
                                ::parrot_scheme::Datum::String(::std::string::String::from(#vname))
                            ),
                        });
                        from_arms.push(quote! {
                            ::parrot_scheme::Datum::String(s) | ::parrot_scheme::Datum::Symbol(s)
                                if s == #vname =>
                            {
                                ::core::result::Result::Ok(Self::#vident)
                            }
                        });
                    }
                    Fields::Unnamed(fields) if fields.unnamed.len() == 1 => {
                        let ty = &fields.unnamed[0].ty;
                        to_arms.push(quote! {
                            Self::#vident(v) => ::core::result::Result::Ok(
                                ::parrot_scheme::Datum::List(
                                    ::std::vec![
                                        ::parrot_scheme::Datum::String(::std::string::String::from(#vname)),
                                        ::parrot_scheme::ToDatum::to_datum(v)?,
                                    ],
                                    ::core::option::Option::None,
                                )
                            ),
                        });
                        from_arms.push(quote! {
                            ::parrot_scheme::Datum::List(items, ::core::option::Option::None)
                                if items.len() == 2
                                    && matches!(
                                        &items[0],
                                        ::parrot_scheme::Datum::String(s)
                                            | ::parrot_scheme::Datum::Symbol(s)
                                            if s == #vname
                                    ) =>
                            {
                                ::core::result::Result::Ok(Self::#vident(
                                    <#ty as ::parrot_scheme::FromDatum>::from_datum(&items[1])?
                                ))
                            }
                        });
                    }
                    _ => {
                        return Err(syn::Error::new_spanned(
                            variant,
                            "#[derive(SchemeValue)] enums support unit and single-tuple variants",
                        ));
                    }
                }
            }
            Ok(quote! {
                impl #impl_generics ::parrot_scheme::ToDatum for #name #ty_generics #where_clause {
                    fn to_datum(&self) -> ::parrot_scheme::Result<::parrot_scheme::Datum> {
                        match self {
                            #( #to_arms )*
                        }
                    }
                }
                impl #impl_generics ::parrot_scheme::FromDatum for #name #ty_generics #where_clause {
                    fn from_datum(datum: &::parrot_scheme::Datum) -> ::parrot_scheme::Result<Self> {
                        match datum {
                            #( #from_arms )*
                            _ => ::core::result::Result::Err(::parrot_scheme::Error::InvalidValue),
                        }
                    }
                }
                impl #impl_generics ::parrot_scheme::HasSchema for #name #ty_generics #where_clause {
                    fn schema() -> ::parrot_scheme::Schema {
                        ::parrot_scheme::Schema::Portable
                    }
                }
            })
        }
        Data::Union(_) => Err(syn::Error::new_spanned(
            &input,
            "#[derive(SchemeValue)] does not support unions",
        )),
    }
}
