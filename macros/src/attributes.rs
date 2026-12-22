//! Recognising the attributes in a gateway, and the errors for those of HTTP and microservices.

use syn::{Attribute, LitStr, Meta, Path, Token, punctuated::Punctuated};

/// What an attribute of a gateway is for.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// `#[subscribe_message]`.
    Message,
    /// `#[handle_connection]` and `#[handle_disconnect]`.
    Hook,
    /// `#[route]`, a handler that an expression starts.
    Built,
    /// `#[message_body]`.
    Body,
    /// `#[connected_socket]`.
    Socket,
    /// `#[context]`, `#[custom]` and `#[request_scoped]`, which `#[controller]` reads.
    Source,
    /// `#[use_guards]` and the like, which `#[controller]` reads.
    Decoration,
    /// `#[get]`, `#[message_pattern]` and the other routes that are not of a gateway.
    ForeignRoute,
    /// Other attributes that only make sense for HTTP requests or microservices.
    Foreign,
}

impl Kind {
    /// Tells whether the attribute says where a parameter comes from.
    pub fn is_source(self) -> bool {
        matches!(self, Self::Body | Self::Socket | Self::Source)
    }
}

/// Returns the kind and the name of an attribute, written with or without its crate in front, or `None` for one that
/// is not of pravel.
pub fn read_name(path: &Path) -> Option<(Kind, String)> {
    let name = path.segments.last()?.ident.to_string();
    let first = &path.segments.first()?.ident;
    let is_ours = match path.segments.len() {
        1 => true,
        2 => first == "pravel" || first == "pravel_websockets",
        _ => false,
    };
    let kind = match name.as_str() {
        "subscribe_message" => Kind::Message,
        "handle_connection" | "handle_disconnect" => Kind::Hook,
        "route" => Kind::Built,
        "message_body" => Kind::Body,
        "connected_socket" => Kind::Socket,
        "context" | "custom" | "request_scoped" => Kind::Source,
        "use_guards" | "use_interceptors" | "use_pipes" | "use_filters" | "set_metadata"
        | "apply" => Kind::Decoration,
        "get" | "post" | "put" | "patch" | "delete" | "all" | "options" | "head" | "sse"
        | "message_pattern" | "event_pattern" => Kind::ForeignRoute,
        "http_code" | "version" | "param" | "query" | "body" | "header" | "payload" | "ctx" => {
            Kind::Foreign
        }
        _ => return None,
    };
    is_ours.then_some((kind, name))
}

/// Returns the kind and the name of an attribute of a parameter. One that is neither of pravel nor of Rust is a source of
/// the user, such as `#[current_user]`, which `#[controller]` reads.
pub fn read_parameter(path: &Path) -> Option<(Kind, String)> {
    const RUST: [&str; 8] = [
        "allow", "cfg", "cfg_attr", "deny", "doc", "expect", "forbid", "warn",
    ];
    const TOOLS: [&str; 5] = ["clippy", "diagnostic", "miri", "rust_analyzer", "rustfmt"];
    let known = if path.segments.len() == 1 {
        &RUST[..]
    } else {
        &TOOLS[..]
    };
    let first = path.segments.first()?.ident.to_string();
    read_name(path).or_else(|| (!known.contains(&first.as_str())).then_some((Kind::Source, first)))
}

/// Returns the name of the first attribute of pravel inside a `#[cfg_attr]`, also a nested one.
pub fn read_conditional(meta: &Meta) -> Option<String> {
    if !meta.path().is_ident("cfg_attr") {
        return None;
    }
    let parser = Punctuated::<Meta, Token![,]>::parse_terminated;
    let metas = meta.require_list().ok()?.parse_args_with(parser).ok()?;
    // The first one is the condition.
    metas.iter().skip(1).find_map(|meta| {
        let name = read_name(meta.path()).map(|(_, name)| name);
        name.or_else(|| read_conditional(meta))
    })
}

/// Explains what to write instead of the attribute `name`, which is of an HTTP route or a microservice.
pub fn explain_foreign(name: &str, attribute: &Attribute) -> String {
    let instead = match name {
        "message_pattern" | "event_pattern" => {
            return format!(
                "`#[{name}]` handles messages of a microservice, not of a gateway. Use \
                 `#[subscribe_message(\"..\")]`, or move the method to a `#[controller]`"
            );
        }
        "http_code" | "version" => {
            return format!("`#[{name}]` is for HTTP routes. Remove it from the gateway");
        }
        "param" | "query" | "body" | "payload" => match attribute.parse_args::<LitStr>() {
            Ok(field) => format!("`#[message_body({:?})]`", field.value()),
            Err(_) => "`#[message_body]`".to_owned(),
        },
        "header" => "`#[connected_socket]` and `client.handshake().headers`".to_owned(),
        "ctx" => "`#[connected_socket]` or `#[context]`".to_owned(),
        _ => {
            return format!(
                "`#[{name}]` handles HTTP requests, and a gateway handles messages. Use \
                 `#[subscribe_message(\"..\")]`, or move the method to a `#[controller]`"
            );
        }
    };
    format!("`#[{name}]` does not read messages of a gateway. Use {instead}")
}
