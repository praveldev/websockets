//! `#[gateway]`: rewrites the attributes of an `impl` block for `#[controller]`.

use proc_macro2::{Span, TokenStream};
use quote::{ToTokens, quote, quote_spanned};
use syn::{
    Attribute, Expr, FnArg, ImplItem, ImplItemFn, Item, ItemImpl, LitStr, Meta, PatType, Type,
    parse_quote_spanned, spanned::Spanned,
};

use crate::{
    attributes::{Kind, explain_foreign, read_conditional, read_name, read_parameter},
    infer::{add_sources, find_data, shown},
};

/// Largest number of parameters, the size of the tuples `pravel-core` supports.
const MAX_PARAMS: usize = 8;

/// The errors of one macro call, reported together.
#[derive(Default)]
pub struct Errors(pub Vec<syn::Error>);

impl Errors {
    /// Records an error that points at `tokens`.
    pub fn push(&mut self, tokens: impl ToTokens, message: impl std::fmt::Display) {
        self.0.push(syn::Error::new_spanned(tokens, message));
    }
}

/// Expands `#[gateway]`.
pub fn expand(arguments: TokenStream, item: TokenStream) -> TokenStream {
    let mut errors = Errors::default();
    if !arguments.is_empty() {
        let message = "`#[gateway]` takes no arguments. The path is given in `main`: `WsAdapter::new(\"/ws\")`";
        errors.push(arguments, message);
    }
    let output = match syn::parse2::<Item>(item.clone()) {
        Ok(Item::Impl(mut block)) if block.trait_.is_none() => {
            rewrite_block(&mut block, &mut errors);
            quote!(#[::pravel::controller("")] #block)
        }
        Ok(other) => {
            let place = match &other {
                Item::Impl(block) => {
                    let path = block.trait_.as_ref().map(|(_, path, _)| path);
                    path.to_token_stream()
                }
                Item::Struct(class) => class.ident.to_token_stream(),
                other => other.to_token_stream(),
            };
            let message = "`#[gateway]` goes on the `impl X` block that contains the handlers";
            errors.push(place, message);
            item
        }
        Err(error) => {
            errors.0.push(error);
            item
        }
    };
    let errors = errors.0.iter().map(syn::Error::to_compile_error);
    quote!(#output #(#errors)*)
}

/// Rewrites the attributes of the methods, and checks those of the block, which `#[controller]` reads.
fn rewrite_block(block: &mut ItemImpl, errors: &mut Errors) {
    block.attrs.retain(|attribute| {
        let path = attribute.path();
        let message = match read_name(path) {
            Some((Kind::ForeignRoute | Kind::Foreign, name)) => explain_foreign(&name, attribute),
            Some((kind, name)) if kind != Kind::Decoration => {
                let place = if kind.is_source() {
                    "parameter"
                } else {
                    "method"
                };
                format!("`#[{name}]` belongs on a {place}, not on the gateway")
            }
            None if path
                .segments
                .last()
                .is_some_and(|last| last.ident == "controller") =>
            {
                "`#[gateway]` already makes the class a controller. Remove `#[controller]`"
                    .to_owned()
            }
            _ => return true,
        };
        errors.push(attribute, message);
        false
    });
    for item in &mut block.items {
        if let ImplItem::Fn(method) = item {
            let mut own = Errors::default();
            rewrite_method(method, &mut own);
            if !own.0.is_empty() {
                // `#[controller]` must not report the rest of the same mistake.
                strip(method);
                errors.0.append(&mut own.0);
            }
        }
    }
}

/// Rewrites the attributes of a method and its parameters. A method without any is left alone.
fn rewrite_method(method: &mut ImplItemFn, errors: &mut Errors) {
    let mut handler = None;
    // Attributes that need a handler, reported when there is none.
    let mut waiting = Vec::new();
    for attribute in &mut method.attrs {
        let Some((kind, name)) = read_attribute(attribute, errors) else {
            continue;
        };
        match kind {
            Kind::ForeignRoute => {
                errors.0.clear();
                errors.push(&*attribute, explain_foreign(&name, attribute));
                // The rest of the method belongs to that route.
                return;
            }
            Kind::Foreign => errors.push(&*attribute, explain_foreign(&name, attribute)),
            Kind::Decoration => waiting.push(attribute.clone()),
            kind if kind.is_source() => {
                let message = format!("`#[{name}]` belongs on a parameter of the method");
                errors.push(&*attribute, message);
            }
            _ if method.sig.ident == "new" => {
                let message = format!(
                    "`new` is the constructor and cannot be a handler. Remove `#[{name}]`, or rename the method"
                );
                errors.push(&*attribute, message);
            }
            _ if handler.is_some() => errors.push(
                &*attribute,
                "a method has one of the attributes that start a handler. Remove this one, or add another method",
            ),
            kind => {
                handler = Some((kind, name));
                rewrite_handler(attribute, kind, errors);
            }
        }
    }
    let handler = handler.as_ref().map(|(kind, name)| (*kind, name.as_str()));
    let taken = find_data(method);
    let mut missing = Vec::new();
    let mut count = 0;
    for argument in &mut method.sig.inputs {
        match argument {
            FnArg::Receiver(receiver) => {
                for attribute in &receiver.attrs {
                    if let Some((_, name)) = read_attribute(attribute, errors) {
                        let message = format!(
                            "`#[{name}]` cannot be on `self`. Move it to another parameter"
                        );
                        errors.push(attribute, message);
                    }
                }
            }
            FnArg::Typed(parameter) => {
                count += 1;
                if handler.is_some() && count == MAX_PARAMS + 1 {
                    let message = format!(
                        "a handler takes at most {MAX_PARAMS} parameters. Group `{}` and others in one struct for the \
                         message data",
                        shown(parameter)
                    );
                    errors.push(&*parameter, message);
                }
                if !rewrite_parameter(parameter, handler, &mut waiting, errors) {
                    missing.push(parameter);
                }
            }
        }
    }
    if let Some(handler) = handler {
        add_sources(missing, handler, taken.as_deref(), errors);
    }
    if handler.is_none() && errors.0.is_empty() {
        let message = format!(
            "`{}` is not a handler. Add `#[subscribe_message(\"..\")]`, `#[handle_connection]` or \
             `#[handle_disconnect]`",
            method.sig.ident
        );
        for attribute in waiting {
            errors.push(attribute, &message);
        }
    }
}

/// Returns the kind and the name of an attribute of pravel. One inside `#[cfg_attr]` is reported, because whether it
/// applies is decided after the macro ran.
fn read_attribute(attribute: &Attribute, errors: &mut Errors) -> Option<(Kind, String)> {
    if let Some(name) = read_conditional(&attribute.meta) {
        let message = format!(
            "`#[{name}]` is not supported inside `#[cfg_attr]`. Write the method or the `impl` block twice, each \
             under its own `#[cfg]`"
        );
        errors.push(attribute, message);
    }
    read_name(attribute.path())
}

/// Replaces the attribute that starts a handler with `#[route(..)]`.
fn rewrite_handler(attribute: &mut Attribute, kind: Kind, errors: &mut Errors) {
    let span = at(attribute.span());
    let start = match kind {
        Kind::Message => {
            let Ok(event) = attribute.parse_args::<Expr>() else {
                let message = "`#[subscribe_message]` needs an event name: `#[subscribe_message(\"events\")]`";
                errors.push(attribute, message);
                return;
            };
            quote_spanned!(span=> ::pravel_websockets::subscribe_message(#event))
        }
        Kind::Hook => {
            check_no_arguments(attribute, errors);
            if attribute
                .path()
                .segments
                .last()
                .is_some_and(|last| last.ident == "handle_connection")
            {
                quote_spanned!(span=> ::pravel_websockets::on_connection())
            } else {
                quote_spanned!(span=> ::pravel_websockets::on_disconnect())
            }
        }
        _ => return,
    };
    *attribute = parse_quote_spanned!(span=> #[route(#start)]);
}

/// Replaces the source of a parameter with `#[custom(..)]`. Returns `false` when it has none.
///
/// `handler` is the attribute that starts the handler. Without it, the sources are only added to `waiting`.
fn rewrite_parameter(
    parameter: &mut PatType,
    handler: Option<(Kind, &str)>,
    waiting: &mut Vec<Attribute>,
    errors: &mut Errors,
) -> bool {
    let before = errors.0.len();
    let mut has_source = false;
    for attribute in &mut parameter.attrs {
        // The first one also reports what is inside `#[cfg_attr]`.
        let known = read_attribute(attribute, errors);
        let Some((kind, name)) = known.or_else(|| read_parameter(attribute.path())) else {
            continue;
        };
        if kind.is_source() {
            if has_source {
                let message =
                    "a parameter has one source. Remove this attribute, or add another parameter";
                errors.push(&*attribute, message);
                continue;
            }
            has_source = true;
            waiting.push(attribute.clone());
        }
        match (kind, handler) {
            (Kind::Foreign, _) => errors.push(&*attribute, explain_foreign(&name, attribute)),
            (Kind::Body, Some((Kind::Hook, hook))) => {
                let message = format!(
                    "`#[{hook}]` has no message to read. Remove this parameter, or use `#[connected_socket]`"
                );
                errors.push(&*attribute, message);
            }
            (Kind::Body, Some(_)) => rewrite_body(attribute, &parameter.ty, errors),
            (Kind::Socket, Some(_)) => {
                check_no_arguments(attribute, errors);
                *attribute = socket_source(at(attribute.span()));
            }
            (Kind::Source | Kind::Body | Kind::Socket, _) => {}
            _ => {
                let hint = if name == "use_pipes" {
                    ". For a pipe on one parameter, write `#[custom(message_body().pipe(ParseIntPipe))]`"
                } else {
                    ""
                };
                errors.push(
                    &*attribute,
                    format!("`#[{name}]` belongs on the method{hint}"),
                );
            }
        }
    }
    // What was reported may have been meant as the source.
    has_source || errors.0.len() > before
}

/// Writes the source that passes the client.
pub fn socket_source(span: Span) -> Attribute {
    parse_quote_spanned!(span=> #[custom(::pravel_websockets::connected_socket())])
}

/// Replaces `#[message_body]` on a parameter of type `ty`. It decodes the data, as `#[body]` does in a controller.
pub fn rewrite_body(attribute: &mut Attribute, ty: &Type, errors: &mut Errors) {
    let span = at(attribute.span());
    let source = match (&attribute.meta, attribute.parse_args::<LitStr>()) {
        (Meta::Path(_), _) => quote_spanned!(span=> ::pravel_websockets::message_body()),
        (_, Ok(field)) => {
            quote_spanned!(span=> ::pravel_websockets::message_body_field(#field))
        }
        _ => {
            let message = "`#[message_body]` takes at most the name of a field: `#[message_body(\"id\")]`. For a \
                           pipe, write `#[custom(message_body_field(\"id\").pipe(ParseIntPipe))]`";
            errors.push(attribute, message);
            return;
        }
    };
    // A type that cannot be decoded is an error at the type.
    // One that is `Validate` is validated: `#[controller]` imports the traits of the method.
    let decoded = quote_spanned! {at(ty.span())=> {
        let __pravel_source = #source.to::<#ty>();
        (&::pravel::__private::ValidateProbe::of(&__pravel_source)).__pravel_validated(__pravel_source)
    }};
    *attribute = parse_quote_spanned!(span=> #[custom(#decoded)]);
}

/// Reports arguments of an attribute that takes none.
fn check_no_arguments(attribute: &Attribute, errors: &mut Errors) {
    if let (false, Some(name)) = (
        matches!(attribute.meta, Meta::Path(_)),
        attribute.path().segments.last(),
    ) {
        let message = format!("`#[{}]` takes no arguments. Remove them", name.ident);
        errors.push(attribute, message);
    }
}

/// Removes every attribute of pravel from a method and its parameters.
fn strip(method: &mut ImplItemFn) {
    let is_foreign = |attribute: &Attribute| {
        read_name(attribute.path()).is_none() && read_conditional(&attribute.meta).is_none()
    };
    method.attrs.retain(is_foreign);
    for argument in &mut method.sig.inputs {
        match argument {
            FnArg::Receiver(receiver) => receiver.attrs.retain(is_foreign),
            FnArg::Typed(parameter) => parameter.attrs.retain(|attribute| {
                is_foreign(attribute) && read_parameter(attribute.path()).is_none()
            }),
        }
    }
}

/// Returns the span for generated tokens that stand for the user's tokens at `span`: errors are shown there, but the
/// names stay the macro's.
pub fn at(span: Span) -> Span {
    Span::mixed_site().located_at(span)
}
