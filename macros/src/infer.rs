//! Finds out where the parameters of a handler without a source attribute come from.
//!
//! The result is the source that the user could have written, so everything after this step is the same for both.

use quote::ToTokens;
use syn::{FnArg, ImplItemFn, Meta, PatType, Type, parse_quote_spanned, spanned::Spanned};

use crate::{
    attributes::{Kind, read_name},
    gateway::{Errors, at, rewrite_body, socket_source},
};

/// Returns the parameter that `#[message_body]` already makes the whole message data.
pub fn find_data(method: &ImplItemFn) -> Option<String> {
    method.sig.inputs.iter().find_map(|argument| {
        let FnArg::Typed(parameter) = argument else {
            return None;
        };
        let mut attributes = parameter.attrs.iter();
        let is_data = attributes.any(|attribute| {
            matches!(attribute.meta, Meta::Path(_))
                && read_name(attribute.path()).is_some_and(|(kind, _)| kind == Kind::Body)
        });
        is_data.then(|| shown(parameter))
    })
}

/// Gives every parameter of `missing` its source, and reports those for which that is not clear.
///
/// `handler` is the attribute that starts the handler, `taken` the parameter that is already the message data.
pub fn add_sources(
    missing: Vec<&mut PatType>,
    (kind, name): (Kind, &str),
    taken: Option<&str>,
    errors: &mut Errors,
) {
    // After a mistake in an attribute, it is not known which parameters are really left.
    let is_readable = errors.0.is_empty();
    let mut left = Vec::new();
    for parameter in missing {
        let shown = shown(parameter);
        let message = match type_name(&parameter.ty).as_deref() {
            Some("WsClient") => {
                let source = socket_source(at(parameter.pat.span()));
                parameter.attrs.push(source);
                continue;
            }
            Some("ExecutionContext") => format!("add `#[context]` to `{shown}`"),
            Some("Arc") => format!(
                "`{shown}` is shared, so it is not read from the message. Add `#[request_scoped]`, or make it a \
                 field of the gateway"
            ),
            _ if kind == Kind::Message => {
                left.push(parameter);
                continue;
            }
            _ if kind == Kind::Hook => format!(
                "`#[{name}]` has no message, so pravel does not know where `{shown}` comes from. Remove it, or add \
                 `#[context]` or `#[custom(..)]`"
            ),
            _ => format!(
                "pravel does not know where `{shown}` comes from. Add `#[message_body]`, `#[connected_socket]`, \
                 `#[context]` or `#[custom(..)]`"
            ),
        };
        errors.push(&*parameter, message);
    }
    if !is_readable {
        return;
    }
    match (left.as_mut_slice(), taken) {
        ([], _) => {}
        ([data], None) => {
            let span = at(data.pat.span());
            let mut source = parse_quote_spanned!(span=> #[message_body]);
            rewrite_body(&mut source, &data.ty, errors);
            data.attrs.push(source);
        }
        ([other, ..], Some(taken)) => {
            let message = format!(
                "`{taken}` is already the message data. Read one field with `#[message_body(\"field\")]` on `{}`, or \
                 put both in one struct",
                shown(other)
            );
            errors.push(&**other, message);
        }
        ([_, second, ..], None) => {
            let place = second.to_token_stream();
            let names: Vec<_> = left.iter().map(|one| format!("`{}`", shown(one))).collect();
            let message = format!(
                "pravel cannot tell which of {} is the message data. Read single fields with \
                 `#[message_body(\"field\")]`, or put them in one struct",
                names.join(" and ")
            );
            errors.push(place, message);
        }
    }
}

/// Writes the name or the pattern of a parameter for a message.
pub fn shown(parameter: &PatType) -> String {
    parameter.pat.to_token_stream().to_string()
}

/// Returns the last name in the path of a type, `Arc` for `std::sync::Arc<T>`. A reference counts as what it borrows:
/// `#[controller]` then explains that parameters are owned.
fn type_name(ty: &Type) -> Option<String> {
    match ty {
        Type::Group(group) => type_name(&group.elem),
        Type::Reference(reference) => type_name(&reference.elem),
        Type::Path(path) => path.path.segments.last().map(|last| last.ident.to_string()),
        _ => None,
    }
}
