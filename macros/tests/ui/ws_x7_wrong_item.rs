//! WS-X7: `#[gateway]` with arguments, next to `#[controller]`, and on other items.

use pravel::prelude::*;
use pravel_websockets_macros::gateway;

/// Gateway with a path.
#[injectable]
struct Chat;

#[gateway("/chat")]
#[controller("chat")]
impl Chat {}

/// Struct instead of its block.
#[gateway]
#[injectable]
struct Wrong;

#[gateway]
impl Clone for Chat {
    /// Creates another one.
    fn clone(&self) -> Self {
        Self
    }
}

/// Never runs.
fn main() {}
