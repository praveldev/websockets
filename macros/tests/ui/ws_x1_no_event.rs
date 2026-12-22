//! WS-X1: `#[subscribe_message]` without an event name, or with something else.

use pravel::prelude::*;
use pravel_websockets_macros::gateway;

/// Gateway with events that cannot be read.
#[injectable]
struct Chat;

#[gateway]
impl Chat {
    /// Has no arguments.
    #[subscribe_message]
    async fn first(&self) {}

    /// Has empty arguments.
    #[subscribe_message()]
    async fn second(&self) {}

    /// Has two events.
    #[subscribe_message("a", "b")]
    async fn third(&self) {}
}

/// Gateway whose event is not text.
#[injectable]
struct Numbers;

#[gateway]
impl Numbers {
    /// Has a number.
    #[subscribe_message(5)]
    async fn number(&self) {}
}

/// Never runs.
fn main() {}
