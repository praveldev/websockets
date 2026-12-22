//! WS-X8: two attributes of one kind, and mistakes in types.

#![allow(unused_variables)]

use pravel::prelude::*;
use pravel_websockets_macros::gateway;

/// Data that cannot be decoded.
struct Opaque;

/// Gateway with two events on one method, and a borrowed parameter.
#[injectable]
struct Chat;

#[gateway]
impl Chat {
    /// Has two events.
    #[subscribe_message("a")]
    #[subscribe_message("b")]
    async fn two(&self) {}

    /// Has two sources.
    #[subscribe_message("c")]
    async fn sources(&self, #[message_body] #[connected_socket] text: String) {}

    /// Borrows its data.
    #[subscribe_message("d")]
    async fn borrowed(&self, #[message_body] text: &str) {}
}

/// Gateway with types that do not fit.
#[injectable]
struct Types;

#[gateway]
impl Types {
    /// Reads data that has no decoder.
    #[subscribe_message("e")]
    async fn opaque(&self, #[message_body] data: Opaque) {}

    /// Has another type for the client.
    #[subscribe_message("f")]
    async fn client(&self, #[connected_socket] client: String) {}
}

/// Never runs.
fn main() {}
