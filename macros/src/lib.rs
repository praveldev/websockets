//! `#[gateway]`: the attributes of a WebSocket gateway, as a syntax shell over the builders of `pravel-websockets`.
//!
//! Use it through `pravel-websockets`, which re-exports it. The generated code refers to `::pravel_websockets` and
//! `::pravel`, so an application depends on both.

mod attributes;
mod gateway;
mod infer;
#[cfg(test)]
mod tests;

use proc_macro::TokenStream;

/// Turns an `impl` block into a gateway (`@WebSocketGateway()`), which is listed in `controllers` of its module.
///
/// ```
/// # use pravel::prelude::*;
/// # use pravel_websockets::{WsClient, WsResponse};
/// # use pravel_websockets_macros::gateway;
/// # #[derive(serde::Deserialize)]
/// # struct EventDto { name: String }
/// # #[injectable]
/// # pub struct EventsService;
/// # impl EventsService { fn greeting(&self) -> &str { "hello" } }
/// #[gateway]
/// impl EventsGateway {
///     fn constructor(events: EventsService);
///
///     #[handle_connection]
///     async fn on_connect(client: WsClient) -> Result<()> {
///         client.emit("welcome", self.events.greeting()).await
///     }
///
///     #[subscribe_message("events")]
///     async fn events(client: WsClient, dto: EventDto) -> Result<()> {
///         client.emit("seen", dto.name).await
///     }
///
///     #[subscribe_message("sum")]
///     async fn sum(#[message_body("a")] a: i64, #[message_body("b")] b: i64) -> WsResponse<i64> {
///         WsResponse::new("sum", a + b)
///     }
/// }
/// ```
///
/// Parameters need no attribute when it is clear where they come from:
///
/// - One of type `WsClient` is the client that sent the message, `#[connected_socket]`.
/// - One other parameter of a `#[subscribe_message]` handler is the whole message data, `#[message_body]`. Its type
///   implements `Deserialize`.
///
/// Anything else needs an attribute, and attributes can be mixed with parameters that have none. The macro sees names,
/// not types: a client behind a type alias needs `#[connected_socket]`.
///
/// The block becomes a `#[controller]`, after these attributes are replaced:
///
/// | Written | Becomes |
/// |---|---|
/// | `#[subscribe_message("events")]` | `#[route(subscribe_message("events"))]` |
/// | `#[handle_connection]`, `#[handle_disconnect]` | `#[route(on_connection())]`, `#[route(on_disconnect())]` |
/// | `#[message_body] dto: Dto`, or `dto: Dto` | `#[custom(message_body().to::<Dto>())] dto: Dto` |
/// | `#[message_body("n")] n: i64` | `#[custom(message_body_field("n").to::<i64>())] n: i64` |
/// | `#[connected_socket] client: WsClient`, or `client: WsClient` | `#[custom(connected_socket())] client: WsClient` |
/// | `#[current_user] user: User`, a function of yours | `#[custom(current_user())] user: User` |
///
/// Message data whose type implements `Validate` is validated too, as with `message_body().pipe(ValidationPipe::<Dto>::new())`.
///
/// `#[use_guards]`, `#[set_metadata]`, `#[apply]`, `#[context]`, `#[custom]`, `#[request_scoped]` and the like work as
/// in a controller. A pipe on one argument is written `#[custom(message_body().pipe(ParseIntPipe))]`.
///
/// `fn constructor(..);` lists the dependencies and declares the struct, as in a controller: `events: EventsService`
/// becomes a field of type `Arc<EventsService>`. A gateway without dependencies does not need it. A struct written by
/// hand carries `#[injectable]`, unless the block contains `new`. Handlers and hooks get `&self` when it is left out,
/// and so do other functions that use `self`.
#[proc_macro_attribute]
pub fn gateway(arguments: TokenStream, item: TokenStream) -> TokenStream {
    gateway::expand(arguments.into(), item.into()).into()
}
