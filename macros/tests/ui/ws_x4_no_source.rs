//! WS-X4: parameters without an attribute for which it is not clear where they come from.

#![allow(unused_variables)]

use pravel::prelude::*;
use pravel_websockets_macros::gateway;
use pravel_websockets::WsClient;
use std::sync::Arc;

/// Gateway whose parameters have no source.
#[injectable]
struct Chat;

#[gateway]
impl Chat {
    /// Has two that could be the data.
    #[subscribe_message("two")]
    async fn two(&self, client: WsClient, room: String, text: String) {}

    /// Has the data already.
    #[subscribe_message("taken")]
    async fn taken(&self, #[message_body] all: String, text: String) {}

    /// Has the context and a shared value.
    #[subscribe_message("hear")]
    async fn hear(&self, ctx: ExecutionContext, db: Arc<String>) {}

    /// Has no message to read.
    #[handle_connection]
    async fn connect(&self, client: WsClient, token: String) {}

    /// Can be of any kind.
    #[route(pravel_websockets::subscribe_message("built"))]
    async fn built(&self, text: String) {}

    /// Borrows the client and the data.
    #[subscribe_message("borrowed")]
    async fn borrowed(&self, client: &WsClient, text: &str) {}

    /// Has nine parameters.
    #[subscribe_message("many")]
    async fn many(
        &self,
        #[message_body("a")] a: i64,
        #[message_body("b")] b: i64,
        #[message_body("c")] c: i64,
        #[message_body("d")] d: i64,
        #[message_body("e")] e: i64,
        #[message_body("f")] f: i64,
        #[message_body("g")] g: i64,
        #[message_body("h")] h: i64,
        #[message_body("i")] i: i64,
    ) {
    }
}

/// Never runs.
fn main() {}
