//! WS-X6: attributes in the wrong place, on methods that handle nothing, and with wrong arguments.

#![allow(unused_variables)]

use pravel::prelude::*;
use pravel_websockets_macros::gateway;
use pravel_websockets::WsClient;

/// Gateway with misplaced attributes.
#[injectable]
struct Chat;

#[gateway]
#[subscribe_message("block")]
#[message_body]
impl Chat {
    /// Has the source on the method.
    #[subscribe_message("a")]
    #[message_body]
    async fn on_method(&self) {}

    /// Has the event on the parameter, and a pipe.
    #[subscribe_message("b")]
    async fn on_parameter(&self, #[subscribe_message("b")] a: String, #[message_body] #[use_pipes(Trim)] b: String) {}

    /// Has a source on `self`.
    #[subscribe_message("c")]
    async fn on_self(#[connected_socket] &self) {}

    /// Handles nothing.
    #[use_guards(Auth)]
    async fn idle(&self, #[message_body] text: String) {}

    /// Reads a message where there is none.
    #[handle_disconnect]
    async fn leave(&self, #[message_body] text: String) {}

    /// Has arguments that do not belong.
    #[handle_connection("chat")]
    async fn connect(&self, #[connected_socket("id")] client: WsClient) {}

    /// Has a name without quotes, and a pipe.
    #[subscribe_message("d")]
    async fn body(&self, #[message_body(id)] a: i64, #[message_body("id", ParseIntPipe)] b: i64) {}

    /// Has a condition that is decided too late.
    #[cfg_attr(all(), subscribe_message("e"))]
    async fn condition(&self) {}
}

/// Gateway whose constructor is a handler.
struct Built;

#[gateway]
impl Built {
    /// Creates the gateway.
    #[subscribe_message("new")]
    fn new() -> Self {
        Self
    }
}

/// Never runs.
fn main() {}
