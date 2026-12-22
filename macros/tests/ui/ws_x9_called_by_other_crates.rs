//! DM-R5: methods that a crate on top of the core calls, in a gateway. `#[controller]`, which `#[gateway]` writes,
//! reports them.

use pravel::prelude::*;
use pravel_websockets_macros::gateway;

/// Gateway with methods that belong in a provider.
#[injectable]
struct Chat;

#[gateway]
impl Chat {
    /// Would run on a schedule.
    #[cron("0 0 3 * * *")]
    async fn clean_up() {}

    /// Would handle an event.
    #[pravel_event_emitter::on_event("order.created")]
    async fn on_created(_event: String) {}

    /// Handles messages and would run on a schedule.
    #[subscribe_message("both")]
    #[on(interval(5))]
    async fn both(_text: String) {}

    /// Has every other attribute.
    #[interval(5)]
    #[timeout(5)]
    #[process]
    #[saga]
    #[command_handler]
    #[query_handler]
    #[events_handler]
    fn others() {}
}

/// Never runs.
fn main() {}
