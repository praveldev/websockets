//! The check of the `Origin` header of a handshake.

use axum::http::{
    header::{HOST, ORIGIN},
    request::Parts,
};

use pravel::AppError;

use crate::broker::Limiter;

/// Which origins a handshake may come from.
pub(crate) enum Origins {
    /// Only the origin of the server itself: the host and port of the request. The default. When the application
    /// serves HTTPS itself, the scheme must be https or wss.
    Own,
    /// The origins of a list, compared without regard to case; the origin of the server is not allowed unless it is
    /// in the list.
    List(Vec<String>),
    /// Every origin (`allow_any_origin`).
    Any,
}

/// The longest part of a header that is written to the log.
const LOGGED: usize = 100;

impl Origins {
    /// Checks the entries of a list: each is `null` or `scheme://host[:port]`, without a path, a trailing slash, a
    /// wildcard or a user, because the header of a browser has none of them and such an entry could never match.
    /// Fails with what is wrong, naming the entry.
    pub(crate) fn validate(&self) -> Result<(), AppError> {
        let Self::List(list) = self else {
            return Ok(());
        };
        for entry in list {
            if let Some(reason) = bad_entry(entry) {
                let name = format!("allowed_origins entry {entry:?}");
                return Err(AppError::invalid_handler(name, reason));
            }
        }
        Ok(())
    }

    /// Tells whether the handshake may come from the origin it names; `secure` is whether the application serves
    /// HTTPS itself. A handshake without `Origin` is not a
    /// browser's and passes. A refusal is written to the log at warn, at most once in a while, with what the client
    /// sent made safe to read.
    pub(crate) fn allows(&self, handshake: &Parts, warnings: &Limiter, secure: bool) -> bool {
        let Some(origin) = handshake.headers.get(ORIGIN) else {
            return true;
        };
        let origin = origin.as_bytes();
        let allowed = match self {
            Self::Any => return true,
            Self::List(list) => list
                .iter()
                .any(|allowed| origin.eq_ignore_ascii_case(allowed.as_bytes())),
            Self::Own => is_own(origin, handshake, secure),
        };
        if !allowed && let Some(held_back) = warnings.permit() {
            let host = host_of(handshake);
            let host = host.as_deref().map(str::as_bytes);
            tracing::warn!(
                origin = %logpravel(origin),
                host = %logpravel(host.unwrap_or_default()),
                held_back,
                "a WebSocket handshake was refused (403): its origin is not allowed. By default only the origin \
                 of the server itself is; allow others with `WsAdapter::allowed_origins([..])`, or switch the \
                 check off with `WsAdapter::allow_any_origin()`"
            );
        }
        allowed
    }
}

/// Says why `entry` can never match the `Origin` header of a browser, or returns `None` when it can.
fn bad_entry(entry: &str) -> Option<String> {
    if entry.eq_ignore_ascii_case("null") {
        return None;
    }
    let Some((scheme, authority)) = entry.split_once("://") else {
        return Some(
            "an origin is `scheme://host[:port]`, such as `https://app.example`, or `null`".into(),
        );
    };
    let scheme_ok = scheme
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic())
        && scheme
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "+-.".contains(c));
    if !scheme_ok {
        return Some("the scheme of an origin is letters, digits, `+`, `-` and `.`".into());
    }
    if authority.contains('/') {
        return Some(
            "an origin has no path and no trailing slash: browsers send `https://app.example`, so this entry \
             could never match"
                .into(),
        );
    }
    if authority.contains('*') {
        return Some("an origin has no wildcard: list each origin".into());
    }
    split_authority(authority)
        .is_none()
        .then(|| "the host and port of an origin could not be read".into())
}

/// Makes bytes that a client sent safe to write to a log: cut short, with everything that is not printable ASCII
/// escaped, so that a client cannot add lines or fields.
fn logpravel(bytes: &[u8]) -> String {
    let mut text: String = bytes
        .iter()
        .take(LOGGED)
        .flat_map(|byte| std::ascii::escape_default(*byte))
        .map(char::from)
        .collect();
    if bytes.len() > LOGGED {
        text.push_str("...");
    }
    text
}

/// Returns the `Host` of the request, or its authority when it has none (HTTP/2).
fn host_of(handshake: &Parts) -> Option<String> {
    match handshake.headers.get(HOST) {
        Some(host) => host.to_str().ok().map(str::to_owned),
        None => handshake.uri.authority().map(|a| a.as_str().to_owned()),
    }
}

/// Tells whether `origin` is the origin of the server: its scheme is http, https, ws or wss (only https and wss when
/// the server serves HTTPS itself), and its host and port
/// are those of the `Host` of the request, compared without regard to case. The default port of the scheme counts
/// as no port. `null`, other schemes, and what cannot be parsed are not.
fn is_own(origin: &[u8], handshake: &Parts, secure: bool) -> bool {
    let Ok(origin) = std::str::from_utf8(origin) else {
        return false;
    };
    let Some((scheme, authority)) = origin.split_once("://") else {
        return false;
    };
    let default = match scheme.to_ascii_lowercase().as_str() {
        "http" | "ws" if !secure => 80,
        "https" | "wss" => 443,
        _ => return false,
    };
    let Some(host) = host_of(handshake) else {
        return false;
    };
    match (split_authority(authority), split_authority(&host)) {
        (Some((origin_host, origin_port)), Some((host, port))) => {
            origin_host == host && origin_port.unwrap_or(default) == port.unwrap_or(default)
        }
        _ => false,
    }
}

/// Splits `host[:port]` into the lowercase host (an IPv6 address keeps its brackets) and the port. Returns `None`
/// for an empty host, a port that is not a number, and anything with a path, user, query or space in it.
fn split_authority(text: &str) -> Option<(String, Option<u16>)> {
    if text.is_empty()
        || text
            .chars()
            .any(|c| c.is_control() || c.is_whitespace() || "/\\@?#".contains(c))
    {
        return None;
    }
    let text = text.to_ascii_lowercase();
    let (host, port) = if text.starts_with('[') {
        let end = text.find(']')?;
        let (host, rest) = text.split_at(end + 1);
        match rest {
            "" => (host, None),
            _ => (host, Some(rest.strip_prefix(':')?)),
        }
    } else {
        match text.split_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (text.as_str(), None),
        }
    };
    if host.is_empty() || host == "[]" {
        return None;
    }
    let port = match port {
        None => None,
        Some(port) if !port.is_empty() && port.bytes().all(|byte| byte.is_ascii_digit()) => {
            Some(port.parse::<u16>().ok()?)
        }
        Some(_) => return None,
    };
    Some((host.to_owned(), port))
}

#[cfg(test)]
mod tests {
    use axum::http::{Request, request::Parts};

    use super::{LOGGED, Origins, host_of, is_own, logpravel};
    use crate::broker::Limiter;

    /// Builds the head of a request with the headers given and no `Host` unless one is among them.
    fn head(uri: &str, headers: &[(&str, &str)]) -> Parts {
        let mut request = Request::builder().uri(uri);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        request.body(()).unwrap().into_parts().0
    }

    /// What a client sends is escaped and cut short before it reaches the log: no new line, no quote that opens a
    /// field, no long value.
    #[test]
    fn what_is_logged_is_safe() {
        assert_eq!(
            logpravel(b"http://a\r\nWARN forged\"x\x00"),
            "http://a\\r\\nWARN forged\\\"x\\x00"
        );
        let long = logpravel(&[b'a'; 5000]);
        assert_eq!(long.len(), LOGGED + 3);
        assert!(long.ends_with("..."));
        assert!(logpravel(&[0xff, 0xfe]).is_ascii());
    }

    /// Without a `Host`, the authority of the request stands for it (HTTP/2).
    #[test]
    fn the_authority_stands_for_a_missing_host() {
        let parts = head("http://app.example:8080/ws", &[]);
        assert_eq!(host_of(&parts).as_deref(), Some("app.example:8080"));
        assert!(is_own(b"http://APP.example:8080", &parts, false));
        assert!(!is_own(b"http://app.example", &parts, false));
        assert!(!is_own(
            b"http://app.example:8080",
            &head("/ws", &[]),
            false
        ));
    }

    /// A refusal is written to the log once, and the others in the next ten seconds are held back.
    #[test]
    fn refusals_are_logged_at_a_limited_rate() {
        let warnings = Limiter::default();
        let parts = head(
            "/ws",
            &[("host", "app.example"), ("origin", "http://evil.example")],
        );
        assert!(!Origins::Own.allows(&parts, &warnings, false));
        // The first refusal took the permit; a flood of others does not get another.
        for _ in 0..3 {
            assert!(!Origins::Own.allows(&parts, &warnings, false));
        }
        assert_eq!(warnings.permit(), None);
    }

    /// Collects what the events of the current thread say.
    #[derive(Default)]
    struct Collector(std::sync::Arc<std::sync::Mutex<Vec<String>>>);

    impl tracing::Subscriber for Collector {
        /// Takes every event.
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }

        /// Spans are not used.
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        /// Spans are not used.
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

        /// Spans are not used.
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

        /// Keeps the level and the fields of the event as text.
        fn event(&self, event: &tracing::Event<'_>) {
            struct Fields(String);
            impl tracing::field::Visit for Fields {
                /// Appends the field.
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    self.0.push_str(&format!("{}={value:?} ", field.name()));
                }
            }
            let mut fields = Fields(format!("{} ", event.metadata().level()));
            event.record(&mut fields);
            if let Ok(mut events) = self.0.lock() {
                events.push(fields.0);
            }
        }

        /// Spans are not used.
        fn enter(&self, _: &tracing::span::Id) {}

        /// Spans are not used.
        fn exit(&self, _: &tracing::span::Id) {}
    }

    /// The warning names the origin and the host, and the two ways out; a forged value cannot add a line.
    #[test]
    fn the_warning_tells_what_to_do() {
        let collector = Collector::default();
        let events = collector.0.clone();
        let forged = "http://evil.example\tWARN \"forged\" \\";
        let parts = head("/ws", &[("host", "app.example"), ("origin", forged)]);
        tracing::subscriber::with_default(collector, || {
            assert!(!Origins::Own.allows(&parts, &Limiter::default(), false));
        });
        let events = events.lock().unwrap();
        let [event] = events.as_slice() else {
            panic!("{events:?}");
        };
        assert!(event.starts_with("WARN "), "{event}");
        assert!(event.contains("origin=http://evil.example"), "{event}");
        assert!(event.contains("host=app.example"), "{event}");
        assert!(
            event.contains("allowed_origins") && event.contains("allow_any_origin"),
            "{event}"
        );
        assert!(
            event.contains("\\tWARN") && !event.contains('\t'),
            "{event}"
        );
    }

    /// With HTTPS served by the application, only https and wss origins are its own.
    #[test]
    fn a_secure_server_accepts_only_secure_schemes() {
        let parts = head("/ws", &[("host", "app.example")]);
        for (origin, plain, secure) in [
            (&b"http://app.example"[..], true, false),
            (b"ws://app.example", true, false),
            (b"https://app.example", true, true),
            (b"WSS://app.example", true, true),
        ] {
            assert_eq!(is_own(origin, &parts, false), plain);
            assert_eq!(is_own(origin, &parts, true), secure);
        }
    }

    /// An entry that could never match is reported, and `null` and other schemes are valid.
    #[test]
    fn entries_that_cannot_match_are_reported() {
        let list =
            |entries: &[&str]| Origins::List(entries.iter().map(|e| (*e).to_owned()).collect());
        assert!(
            list(&[
                "https://app.example",
                "http://localhost:5173",
                "null",
                "capacitor://localhost",
                "https://[::1]:8443"
            ])
            .validate()
            .is_ok()
        );
        assert!(Origins::Any.validate().is_ok());
        for bad in [
            "https://app.example/",
            "https://app.example/path",
            "app.example",
            "https://*.example",
            "https://",
            "https://app.example:x",
            "1http://a",
            "https://user@app.example",
        ] {
            let error = list(&["https://ok.example", bad])
                .validate()
                .unwrap_err()
                .to_string();
            assert!(error.contains(bad), "{bad}: {error}");
        }
    }
}
