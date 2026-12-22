use proc_macro2::{Span, TokenStream};
use quote::{format_ident, quote};
use std::collections::BTreeSet;
use syn::{
    parse::{Parse, ParseStream},
    Error, FnArg, Ident, ImplItem, ImplItemFn, ItemImpl, Pat, Path, Result, ReturnType, Token,
    Type, Visibility,
};

struct Options {
    message: Path,
    state: Type,
    vis: Visibility,
    prefix: Option<Ident>,
}

impl Parse for Options {
    fn parse(input: ParseStream<'_>) -> Result<Self> {
        let (mut message, mut state, mut prefix, mut vis) = (None, None, None, None);
        while !input.is_empty() {
            let name: Ident = input.parse()?;
            input.parse::<Token![=]>()?;
            match name.to_string().as_str() {
                "message" if message.is_none() => message = Some(input.parse()?),
                "state" if state.is_none() => state = Some(input.parse()?),
                "prefix" if prefix.is_none() => prefix = Some(input.parse()?),
                "vis" if vis.is_none() && input.peek(Token![pub]) => vis = Some(input.parse()?),
                _ => {
                    return Err(Error::new_spanned(
                        name,
                        "unknown or duplicate actor option",
                    ))
                }
            }
            if !input.is_empty() {
                input.parse::<Token![,]>()?;
            }
        }
        Ok(Self {
            message: message.ok_or_else(|| input.error("missing message = Enum"))?,
            state: state.ok_or_else(|| input.error("missing state = Type"))?,
            vis: vis.unwrap_or(Visibility::Inherited),
            prefix,
        })
    }
}

fn binding(pat: &Pat) -> Result<&Ident> {
    if let Pat::Ident(id) = pat {
        if id.subpat.is_none() && id.by_ref.is_none() && id.mutability.is_none() {
            return Ok(&id.ident);
        }
    }
    Err(Error::new_spanned(pat, "expected a plain binding name"))
}

fn fields(pat: &Pat) -> Result<(&Path, BTreeSet<Ident>)> {
    let mut names = BTreeSet::new();
    let mut add = |p: &Pat| -> Result<()> {
        let id = binding(p)?;
        if !names.insert(id.clone()) {
            return Err(Error::new_spanned(id, "duplicate binding"));
        }
        Ok(())
    };
    let path = match pat {
        Pat::Path(p) => &p.path,
        Pat::TupleStruct(p) => {
            for field in &p.elems {
                add(field)?;
            }
            &p.path
        }
        Pat::Struct(p) if p.rest.is_none() => {
            for field in &p.fields {
                add(&field.pat)?;
            }
            &p.path
        }
        _ => {
            return Err(Error::new_spanned(
                pat,
                "expected a complete enum variant pattern",
            ))
        }
    };
    Ok((path, names))
}

struct Method {
    invoke: TokenStream,
    params: Vec<TokenStream>,
}

fn method(f: &mut ImplItemFn, mut names: BTreeSet<Ident>, pre_start: bool) -> Result<Method> {
    let sig = &mut f.sig;
    if !sig
        .receiver()
        .is_some_and(|r| r.reference.is_some() && r.colon_token.is_none())
        || !sig.generics.params.is_empty()
        || sig.unsafety.is_some()
        || sig.abi.is_some()
        || sig.variadic.is_some()
        || sig.constness.is_some()
    {
        return Err(Error::new_spanned(
            sig,
            "expected a non-generic method with &self or &mut self",
        ));
    }
    let mut params = Vec::new();
    let mut args = Vec::new();
    let (mut state, mut context) = (false, false);
    let ctx = Ident::new("__parrot_context", Span::mixed_site());
    let value = Ident::new("__parrot_state", Span::mixed_site());
    for param in &mut sig.inputs {
        let FnArg::Typed(arg) = param else { continue };
        let id = binding(&arg.pat)?;
        if names.remove(id) {
            let ty = &arg.ty;
            params.push(quote!(#id: #ty));
            args.push(quote!(#id));
            continue;
        }
        let marker = arg
            .attrs
            .iter()
            .position(|a| a.path().is_ident("context") || a.path().is_ident("state"))
            .map(|i| arg.attrs.remove(i));
        let is_context = marker
            .as_ref()
            .map_or(id == "ctx", |a| a.path().is_ident("context"));
        let is_state = marker
            .as_ref()
            .map_or(id == "state", |a| a.path().is_ident("state"));
        if is_context && !context {
            args.push(quote!(#ctx));
            context = true;
        } else if is_state && !state && !pre_start {
            args.push(quote!(#value));
            state = true;
        } else {
            return Err(Error::new_spanned(
                id,
                "unbound argument or duplicate context/state injection",
            ));
        }
    }
    if let Some(missing) = names.first() {
        return Err(Error::new_spanned(
            missing,
            "message binding has no method parameter",
        ));
    }
    let name = &sig.ident;
    let wait = sig.asyncness.map(|_| quote!(.await));
    Ok(Method {
        invoke: quote!(self.actor.#name(#(#args),*)#wait),
        params,
    })
}

pub(crate) fn expand(args: TokenStream, input: TokenStream) -> Result<TokenStream> {
    let Options {
        message,
        state,
        prefix,
        vis,
    } = syn::parse2(args)?;
    let mut block: ItemImpl = syn::parse2(input)?;
    let Type::Path(actor_path) = &*block.self_ty else {
        return Err(Error::new_spanned(&block.self_ty, "expected an actor type"));
    };
    let actor = actor_path.path.require_ident()?;
    if block.trait_.is_some()
        || !block.generics.params.is_empty()
        || block.generics.where_clause.is_some()
    {
        return Err(Error::new_spanned(
            &block,
            "expected a non-generic inherent impl",
        ));
    }
    let prefix = prefix.as_ref().unwrap_or(actor);
    let managed = format_ident!("{}Managed", prefix);
    let request = format_ident!("{}Request", prefix);
    let response = format_ident!("{}Response", prefix);
    let client = format_ident!("{}Ref", prefix);
    let requests = format_ident!("{}Requests", prefix);
    let mut diagnosed = Vec::new();
    let api = crate::api_path();
    let ctx = Ident::new("__parrot_context", Span::mixed_site());
    let value = Ident::new("__parrot_state", Span::mixed_site());
    let mut variants = BTreeSet::new();
    let mut replies = Vec::new();
    let mut arms = Vec::new();
    let mut methods = Vec::new();
    let mut start = None;
    let mut stop = None;
    for item in &mut block.items {
        let ImplItem::Fn(f) = item else { continue };
        let marker = |a: &syn::Attribute| a.path().is_ident("ask") || a.path().is_ident("tell");
        let Some(index) = f.attrs.iter().position(marker) else {
            if f.sig.ident == "pre_start" {
                start = Some(method(f, BTreeSet::new(), true)?.invoke);
            } else if f.sig.ident == "before_stop" {
                stop = Some(method(f, BTreeSet::new(), false)?.invoke);
            }
            continue;
        };
        let attr = f.attrs.remove(index);
        if let Some(other) = f.attrs.iter().find(|a| marker(a)) {
            return Err(Error::new_spanned(other, "only one tell or ask per method"));
        }
        let ask = attr.path().is_ident("ask");
        let pattern = attr.parse_args_with(Pat::parse_single)?;
        let (path, names) = fields(&pattern)?;
        let Some(variant) = path.segments.last().map(|segment| &segment.ident) else {
            return Err(Error::new_spanned(&pattern, "expected an enum variant"));
        };
        if !variants.insert(variant.clone()) {
            return Err(Error::new_spanned(&pattern, "duplicate message handler"));
        }
        let Method { invoke, params } = method(f, names, false)?;
        let name = &f.sig.ident;
        let ty = match &f.sig.output {
            ReturnType::Default => quote!(()),
            ReturnType::Type(_, ty)
                if ask || matches!(&**ty,Type::Tuple(t) if t.elems.is_empty()) =>
            {
                quote!(#ty)
            }
            _ => {
                return Err(Error::new_spanned(
                    &f.sig.output,
                    "tell must return (), use ask for replies",
                ))
            }
        };
        replies.push(quote!(#variant(#ty)));
        arms.push(quote!(#pattern => #response::#variant(#invoke)));
        let send = if ask {
            diagnosed.push(quote! {
                pub fn #name(&self, #(#params),*) ->
                    #api::types::BoxedFuture<'_, ::core::result::Result<#ty, #api::address::RequestFailure>>
                {
                    let pending = self.0.0.ask_diagnosed(#request(#pattern), self.1);
                    ::std::boxed::Box::pin(async move {
                        #[allow(unreachable_patterns)]
                        match pending.await? {
                            #response::#variant(reply) => ::core::result::Result::Ok(reply),
                            _ => ::core::result::Result::Err(#api::address::RequestFailure::from_source(
                                #api::address::RequestStage::Decode,
                                #api::typed::variant_mismatch_internal(),
                            )),
                        }
                    })
                }
            });
            quote! {
                #[allow(unreachable_patterns)]
                match self.0.ask(#request(#pattern)).await? {
                    #response::#variant(reply) => ::core::result::Result::Ok(reply),
                    _ => ::core::result::Result::Err(#api::typed::variant_mismatch_internal()),
                }
            }
        } else {
            quote!(self.0.tell(#request(#pattern)).await)
        };
        methods.push(quote! {
            pub async fn #name(&self, #(#params),*) -> #api::types::ActorResult<#ty> { #send }
        });
    }
    let start = start.ok_or_else(|| {
        Error::new_spanned(actor, "missing pre_start returning ActorResult<State>")
    })?;
    if arms.is_empty() {
        return Err(Error::new_spanned(
            actor,
            "at least one tell or ask method is required",
        ));
    }
    let stop = stop.unwrap_or_else(|| quote!(::core::result::Result::Ok(())));
    Ok(quote! {
        #block
        #vis struct #request(pub #message);
        #vis enum #response { #(#replies,)* }
        impl #api::Message for #request { type Result = #response; }

        #vis struct #managed { actor: #actor, state: ::core::option::Option<#state> }
        impl ::core::convert::From<#actor> for #managed {
            fn from(actor: #actor) -> Self {
                Self { actor, state: ::core::option::Option::None }
            }
        }

        impl #api::ParrotMsgVariant<#managed> for #request {
            fn inject(msg: Self) -> #message { msg.0 }
            fn extract(reply: #response) -> #api::types::ActorResult<#response> {
                ::core::result::Result::Ok(reply)
            }
        }
        impl #api::ParrotTypedDispatch for #managed {
            type Msg = #message;
            type Reply = #response;
            fn init_with_context<'a>(&'a mut self, #ctx: &'a #api::typed_context::TypedContext)
                -> #api::types::BoxedFuture<'a, #api::types::ActorResult<()>> {
                ::std::boxed::Box::pin(async move {
                    let initial: #api::types::ActorResult<#state> = #start;
                    self.state = ::core::option::Option::Some(initial?);
                    ::core::result::Result::Ok(())
                })
            }
            fn before_stop_with_context<'a>(&'a mut self, #ctx: &'a #api::typed_context::TypedContext)
                -> #api::types::BoxedFuture<'a, #api::types::ActorResult<()>> {
                ::std::boxed::Box::pin(async move {
                    let ::core::option::Option::Some(mut current) = self.state.take() else {
                        return ::core::result::Result::Ok(());
                    };
                    let #value = &mut current;
                    #stop
                })
            }
            fn dispatch<'a>(&'a mut self, _: #message)
                -> #api::types::BoxedFuture<'a, #api::types::ActorResult<#response>> {
                ::std::boxed::Box::pin(async {
                    ::core::result::Result::Err(#api::errors::ActorError::MessageHandlingError(
                        "method actors require managed dispatch".into()))
                })
            }
            fn dispatch_with_context<'a>(&'a mut self, msg: #message, #ctx: &'a #api::typed_context::TypedContext)
                -> #api::types::BoxedFuture<'a, #api::types::ActorResult<#response>> {
                ::std::boxed::Box::pin(async move {
                    let #value = self.state.as_mut().ok_or(#api::errors::ActorError::Stopped)?;
                    #[deny(unreachable_patterns)]
                    let result = match msg { #(#arms,)* };
                    ::core::result::Result::Ok(result)
                })
            }
        }

        #[derive(Clone)]
        #vis struct #client(pub #api::typed_channel::TypedActorRef<#managed,#request>);
        impl #client { #(#methods)* }

        impl ::core::ops::Deref for #client {
            type Target = #api::typed_channel::TypedActorRef<#managed, #request>;
            fn deref(&self) -> &Self::Target { &self.0 }
        }
        impl ::core::convert::From<#api::typed_channel::TypedActorRef<#managed, #request>> for #client {
            fn from(raw: #api::typed_channel::TypedActorRef<#managed, #request>) -> Self {
                Self(raw)
            }
        }
        impl ::core::convert::AsRef<#api::typed_channel::TypedActorRef<#managed, #request>> for #client {
            fn as_ref(&self) -> &#api::typed_channel::TypedActorRef<#managed, #request> {
                &self.0
            }
        }

        /// Explicit wait policy for diagnosed requests on the original reference.
        #[derive(Clone)]
        #vis struct #requests(pub #client, pub #api::address::WaitPolicy);
        impl #requests {
            /// Build a diagnosed request view without relying on tuple syntax.
            pub fn new(client: #client, policy: #api::address::WaitPolicy) -> Self {
                Self(client, policy)
            }

            /// Borrow the underlying method client.
            pub fn client(&self) -> &#client { &self.0 }

            /// Return the configured wait policy.
            pub fn policy(&self) -> #api::address::WaitPolicy { self.1 }

            #(#diagnosed)*
        }
    })
}
