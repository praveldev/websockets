//! WS-X3: the adapter on an application that serves no HTTP.

use pravel::{NoHttp, prelude::*};
use pravel_websockets::{WebSocketModule, WsAdapter, WsServer};

/// Root module.
#[module(imports = [WebSocketModule], exports = [WsServer])]
struct Root;

/// Attaches the adapter to the wrong application.
fn attach(app: &mut App<Root, NoHttp>, server: std::sync::Arc<WsServer>) {
    let _ = WsAdapter::new("/ws").attach(app, server);
}

/// Never runs.
fn main() {}
