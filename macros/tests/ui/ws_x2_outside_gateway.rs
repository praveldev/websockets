//! WS-X2: the attributes of a gateway under `#[controller]`.

use pravel::prelude::*;
use pravel_websockets::subscribe_message;

/// Controller with the parameters of a gateway.
#[injectable]
struct Chat;

#[controller]
impl Chat {
    /// Starts like a gateway handler.
    #[route(subscribe_message("say"))]
    async fn say(&self, #[message_body] text: String) -> String {
        text
    }

    /// Has the attribute of a gateway handler.
    #[subscribe_message("hear")]
    async fn hear(&self) {}
}

/// Never runs.
fn main() {}
