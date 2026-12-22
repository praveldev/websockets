//! The module that provides the server of the gateways.

use std::sync::Arc;

use pravel::{Export, Module, Result};

use crate::WsServer;

/// Provides and exports [`WsServer`]. Import it in the modules of your gateways, and export `WsServer` from the
/// root module to read it in `main` for [`WsAdapter::attach`](crate::WsAdapter::attach).
pub struct WebSocketModule {
    server: Arc<WsServer>,
}

impl Module for WebSocketModule {
    type Imports = ();

    /// Creates the server. Never fails.
    async fn create((): ()) -> Result<Self> {
        Ok(Self {
            server: Arc::new(WsServer::new()),
        })
    }
}

impl Export<WsServer> for WebSocketModule {
    /// Returns the server, the same one for every importer.
    fn export(&self) -> Arc<WsServer> {
        self.server.clone()
    }
}
