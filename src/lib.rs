//! WebSocket gateways for pravel, the counterpart of `@nestjs/websockets` with `@nestjs/platform-ws`.
//!
//! A gateway is a controller whose routes are started by events of a socket instead of HTTP requests:
//!
//! ```ignore
//! ControllerBuilder::new("")
//!     .route(subscribe_message("events").params((message_body().to::<Dto>(),)).handler(Self::on_event))
//!     .route(on_connection().params((connected_socket(),)).handler(Self::on_connect))
//! ```
//!
//! The server is mounted on the HTTP port of the application with [`WsAdapter::attach`]. Frames are JSON text,
//! `{ "event": "..", "data": .. }`, both ways, as with `WsAdapter` of NestJS; socket.io, namespaces,
//! acknowledgements and binary frames are not supported. Rooms are: see below.
//!
//! Guards, interceptors, pipes and filters run for every message, in a context of type `Custom("ws")`. A handler's
//! value is sent as JSON, a [`WsResponse`] names its event, and `()` sends nothing. An error becomes the
//! `exception` event: see [`WsException`].
//!
//! Everything an open socket exposes has a limit with a default, listed on [`WsAdapter`].
//!
//! # Several nodes
//!
//! Clients can join rooms with [`WsClient::join`] and be addressed with [`WsServer::to`], [`WsServer::to_client`]
//! and [`WsServer::to_identity`]. Three optional parts make a gateway work when the application runs on several
//! nodes behind a load balancer. No sticky sessions are needed: a connection is one upgraded TCP connection.
//!
//! - Reach: a [`WsBroker`] carries emissions between nodes, so that `broadcast` and rooms reach the clients of
//!   every node. Without one, delivery is local.
//! - Continuity: [`Recovery`] with a [`WsSessionStore`] gives a client that reconnects, maybe to another node, its
//!   id and rooms back and replays what it missed. The client side is the `pravel:recover` frame.
//! - Failure: a broker or store that is slow or down never blocks local delivery.
//!
//! The Redis parts are features of the crate:
//!
//! ```toml
//! pravel-websockets = { git = "https://github.com/praveldev/websockets", features = ["redis"] }   # "redis-tls" as well for rediss:// URLs
//! ```
//!
//! ```no_run
//! use std::{sync::Arc, time::Duration};
//! use pravel::{AppError, Factory, Module, Result};
//! use pravel_websockets::{MemoryBroker, MemorySessionStore, Recovery, WsAdapter, WsServer};
//!
//! struct Root;
//!
//! impl Module for Root {
//!     type Imports = ();
//!     async fn create((): ()) -> Result<Self> { Ok(Self) }
//! }
//!
//! async fn serve() -> Result<(), AppError> {
//!     let mut app = Factory::create::<Root>().await?;
//!     // With the feature `redis`: `RedisBroker::connect(&url, "chat").await?` and
//!     // `RedisSessionStore::connect(&url, "chat").await?` take the place of these two.
//!     let broker = MemoryBroker::new();
//!     let store = MemorySessionStore::new();
//!     WsAdapter::new("/ws")
//!         .broker(broker)
//!         .recovery(Recovery::new(store).max_disconnection(Duration::from_secs(120)))
//!         .attach(&mut app, Arc::new(WsServer::new()))?;
//!     app.listen(3000).await
//! }
//! ```
//!
//! # Status
//!
//! The [`WsSessionStore`] trait and the protocol of [`Recovery`] may still change before 1.0. The
//! `redis` feature (`RedisBroker`, `RedisSessionStore`) is tested with Redis 8, not with Valkey or a cluster.
//!
//! [`MemoryBroker`] and [`MemorySessionStore`] do the same inside one process, for tests: clones share their state,
//! so two servers in one process behave as two nodes. Brokers and stores are trusted infrastructure, as for
//! socket.io: nothing that crosses them is signed, and the log of a store holds application data.

mod adapter;
mod broker;
mod client;
#[cfg(test)]
mod cluster_tests;
mod connection;
#[cfg(test)]
mod contract;
mod gateway;
mod module;
mod origin;
mod recovery;
#[cfg(feature = "redis")]
mod redis;
mod rooms;
#[cfg(test)]
mod tests;

pub use adapter::WsAdapter;
pub use broker::{MemoryBroker, WsBroker, WsBrokerError, WsError, WsStoreError};
pub use client::{ClientId, WsClient, WsSendError, WsServer};
pub use gateway::{
    Then, WsArg, WsArgs, WsException, WsResponse, connected_socket, message_body,
    message_body_field, on_connection, on_disconnect, subscribe_message,
};
pub use module::WebSocketModule;
/// The `#[gateway]` attribute: a syntax shell over the builders of this crate (`@WebSocketGateway()`).
pub use pravel_websockets_macros::gateway;
pub use recovery::{
    MemorySessionStore, Offset, Recovery, Refreshed, Replay, SessionKey, WsSessionStore,
};
#[cfg(feature = "redis")]
pub use redis::{RedisBroker, RedisSessionStore};
pub use rooms::WsEmitter;

/// Compiles the Rust blocks of the README as doctests.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct ReadmeDoctests;

/// Compiles the Rust blocks of the guide as doctests. Some of them use Redis.
#[cfg(all(doctest, feature = "redis"))]
#[doc = include_str!("../GUIDE.md")]
pub struct GuideDoctests;

/// Compiles the Rust blocks of the agent skill as doctests.
#[cfg(doctest)]
#[doc = include_str!("../skills/pravel-websockets/SKILL.md")]
pub struct SkillDoctests;
