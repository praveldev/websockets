//! Unit tests of `#[gateway]` on token streams.

use proc_macro2::TokenStream;
use quote::quote;

use crate::gateway::expand;

/// Expands `#[gateway]` on an `impl` block with these items.
fn gateway(items: TokenStream) -> String {
    expand(TokenStream::new(), quote!(impl Chat { #items })).to_string()
}

/// Returns the attribute and the block that the gateway is expected to become.
fn controller(items: TokenStream) -> String {
    quote!(#[::pravel::controller("")] impl Chat { #items }).to_string()
}

/// Every row of the table in section 9.3 of the spec.
#[test]
fn attributes_become_builders() {
    let output = gateway(quote! {
        #[subscribe_message("events")]
        async fn on_event(&self, #[message_body] dto: Dto, #[message_body("id")] id: i64) {}
        #[handle_connection]
        async fn on_connect(&self, #[connected_socket] client: WsClient) {}
        #[pravel_websockets::handle_disconnect]
        async fn on_leave(&self) {}
    });
    let expected = controller(quote! {
        #[route(::pravel_websockets::subscribe_message("events"))]
        async fn on_event(
            &self,
            #[custom({
                let __pravel_source = ::pravel_websockets::message_body().to::<Dto>();
                (&::pravel::__private::ValidateProbe::of(&__pravel_source)).__pravel_validated(__pravel_source)
            })] dto: Dto,
            #[custom({
                let __pravel_source = ::pravel_websockets::message_body_field("id").to::<i64>();
                (&::pravel::__private::ValidateProbe::of(&__pravel_source)).__pravel_validated(__pravel_source)
            })] id: i64
        ) {}
        #[route(::pravel_websockets::on_connection())]
        async fn on_connect(&self, #[custom(::pravel_websockets::connected_socket())] client: WsClient) {}
        #[route(::pravel_websockets::on_disconnect())]
        async fn on_leave(&self) {}
    });
    assert_eq!(output, expected);
}

/// What `#[controller]` understands is left to it, and so is code without attributes of pravel.
#[test]
fn the_rest_is_unchanged() {
    let items = quote! {
        const LIMIT: usize = 1;
        fn new(server: Arc<WsServer>) -> Self { Self { server } }
        fn helper(&self, n: i64) -> i64 { n }
        #[cfg(unix)]
        #[use_guards(Auth)]
        #[route(custom_trigger())]
        fn built(&self, #[context] ctx: ExecutionContext, #[request_scoped] db: Arc<Db>, #[custom(x())] x: X) {}
    };
    assert_eq!(gateway(items.clone()), controller(items));
}

/// A method with a mistake loses its attributes, so that `#[controller]` does not report it again.
#[test]
fn a_mistake_is_reported_once() {
    let output = gateway(quote! {
        #[doc = "Kept."]
        #[use_guards(Auth)]
        #[subscribe_message]
        fn wrong(&self, #[message_body] dto: Dto) {}
    });
    let kept = controller(quote!(
        #[doc = "Kept."]
        fn wrong(&self, dto: Dto) {}
    ));
    assert!(output.starts_with(&kept), "{output}");
    assert_eq!(output.matches("compile_error").count(), 1);
}

/// WS-I1 to WS-I3: parameters without an attribute become what the attributes become.
#[test]
fn inferred_equals_explicit() {
    let inferred = gateway(quote! {
        #[subscribe_message("a")]
        fn both(&self, client: pravel_websockets::WsClient, dto: Dto) {}
        #[subscribe_message("b")]
        fn mixed(&self, #[message_body("id")] id: i64, #[context] ctx: ExecutionContext, all: Value) {}
        #[handle_connection]
        fn connect(&self, client: WsClient) {}
    });
    let explicit = gateway(quote! {
        #[subscribe_message("a")]
        fn both(&self, #[connected_socket] client: pravel_websockets::WsClient, #[message_body] dto: Dto) {}
        #[subscribe_message("b")]
        fn mixed(&self, #[message_body("id")] id: i64, #[context] ctx: ExecutionContext, #[message_body] all: Value) {}
        #[handle_connection]
        fn connect(&self, #[connected_socket] client: WsClient) {}
    });
    assert_eq!(inferred, explicit);
    assert!(!inferred.contains("compile_error"), "{inferred}");
}

/// PV-R1: an attribute that is neither of pravel nor of Rust is a source, which `#[controller]` reads. The other
/// parameter is the message data.
#[test]
fn named_sources() {
    let output = gateway(quote! {
        #[subscribe_message("a")]
        fn f(&self, #[allow(unused)] #[auth::claim("sub")] sub: String, dto: Dto) {}
    });
    let written = gateway(quote! {
        #[subscribe_message("a")]
        fn f(&self, #[allow(unused)] #[auth::claim("sub")] sub: String, #[message_body] dto: Dto) {}
    });
    assert_eq!(output, written);
    assert!(!output.contains("compile_error"), "{output}");
    let twice = gateway(quote! {
        #[subscribe_message("a")]
        fn f(&self, #[claim] #[message_body] dto: Dto) {}
    });
    assert!(twice.contains("a parameter has one source"), "{twice}");
    assert_eq!(twice.matches("compile_error").count(), 1);
    assert!(!twice.contains("claim"), "{twice}");
}
