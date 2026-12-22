![Pravel WebSockets: gateways, rooms and several nodes](assets/banner.png)

# Pravel WebSockets

[![CI](https://github.com/praveldev/websockets/actions/workflows/ci.yml/badge.svg)](https://github.com/praveldev/websockets/actions/workflows/ci.yml)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)
[![Rust 1.100+](https://img.shields.io/badge/rust-1.100%2B-orange.svg)](Cargo.toml)

> **Status: in development and not ready for production.** `pravel-websockets` is an extension of [Pravel](https://github.com/praveldev/pravel), a Rust framework with the structure of NestJS. It is not on crates.io, and its API may change before 1.0.

`pravel-websockets` is the counterpart of `@nestjs/websockets` with `@nestjs/platform-ws`: gateways with guards, pipes, interceptors and filters, rooms, several nodes over Redis, and recovery of a session after a reconnect.

It is not on crates.io yet. Add it with the CLI, which takes it from GitHub:

```bash
pravel add pravel-websockets
```

The result is a dependency on this repository:

```toml
pravel-websockets = { git = "https://github.com/praveldev/websockets" }
```

Frames are JSON text, `{ "event": "..", "data": .. }`, both ways, so a browser talks to a gateway with the plain `WebSocket` API. socket.io is not supported.

**Before you deploy, read [Security](GUIDE.md#security).** A gateway serves only pages of its own origin by default, and accepts every number of connections until you say otherwise.

## A gateway

NestJS:

```ts
@WebSocketGateway({ path: '/ws' })
export class EventsGateway implements OnGatewayConnection {
  handleConnection(client: WebSocket) {
    client.send(JSON.stringify({ event: 'welcome', data: 'hello' }));
  }

  @SubscribeMessage('events')
  onEvent(@ConnectedSocket() client: WebSocket, @MessageBody() dto: EventDto) {
    client.send(JSON.stringify({ event: 'seen', data: dto.name }));
  }
}

// main.ts
app.useWebSocketAdapter(new WsAdapter(app));
```

pravel:

```rust,no_run
use pravel::prelude::*;
use pravel_websockets::{WebSocketModule, WsAdapter, WsClient, WsServer, gateway};
use serde::Deserialize;

/// The data of the `events` message.
#[derive(Deserialize)]
pub struct EventDto {
    pub name: String,
}

/// The gateway. It is listed in `controllers`, like a controller.
#[gateway]
impl EventsGateway {
    /// Greets a client that has connected.
    #[handle_connection]
    async fn on_connect(client: WsClient) -> Result<()> {
        client.emit("welcome", "hello").await
    }

    /// Answers the `events` message with a `seen` event.
    #[subscribe_message("events")]
    async fn events(client: WsClient, dto: EventDto) -> Result<()> {
        client.emit("seen", dto.name).await
    }
}

/// The application. It imports the module of the server and exports the server, so that `main` can reach it.
#[module(imports = [WebSocketModule], controllers = [EventsGateway], exports = [WsServer])]
pub struct AppModule;

/// Serves the gateway at `/ws` on port 3000, next to any HTTP route of the application.
#[pravel::main]
async fn main() -> Result<(), AppError> {
    let mut app = Factory::create::<AppModule>().await?;
    let server = app.get::<WsServer>();
    WsAdapter::new("/ws").attach(&mut app, server)?;
    app.listen(3000).await
}
```

A page served by the same server (`http://localhost:3000`) opens it with `new WebSocket("ws://localhost:3000/ws")`; a page on another origin needs [`allowed_origins`](GUIDE.md#origin). It sends `{"event":"events","data":{"name":"Tom"}}`. It receives `{"event":"welcome","data":"hello"}` and then `{"event":"seen","data":"Tom"}`.

`#[gateway]` stands in place of `@WebSocketGateway()`. It turns the `impl` block into a controller whose routes are started by events of a socket instead of HTTP requests:

| NestJS | pravel |
|---|---|
| `@WebSocketGateway()` | `#[gateway]` on the `impl` block, with `fn constructor(..);` for the dependencies; the gateway is listed in `controllers` |
| `@SubscribeMessage('events')` | `#[subscribe_message("events")]` |
| `handleConnection`, `handleDisconnect` | `#[handle_connection]`, `#[handle_disconnect]` |
| `@ConnectedSocket() client` | `client: WsClient`, or `#[connected_socket]` |
| `@MessageBody() dto` | `dto: EventDto`, or `#[message_body]` |
| `@MessageBody('id') id` | `#[message_body("id")] id: i64` |
| `@WebSocketServer() server` | a field `server: Arc<WsServer>` |
| `@WebSocketGateway({ path })` | `WsAdapter::new("/ws")` in `main`, once for all gateways |
| `app.useWebSocketAdapter(..)` | `WsAdapter::attach(&mut app, server)` |

The parameters need no attribute here. A parameter of type `WsClient` is the client that sent the message. In a `#[subscribe_message]` handler, the one other parameter without an attribute is the whole data of the message, decoded into its type, and the reply is an error with 400 when it does not fit. Any other shape needs an attribute, and the macro tells you which one when you leave it out.

The same gateway with every attribute written, and by hand, without `#[gateway]`:

```rust
use pravel::prelude::*;
use pravel_websockets::{
    WebSocketModule, WsClient, WsServer, connected_socket, message_body, on_connection,
    subscribe_message,
};
use serde::Deserialize;

/// The data of the `events` message.
#[derive(Deserialize)]
pub struct EventDto {
    pub name: String,
}

/// The gateway.
pub struct EventsGateway;

impl Injectable for EventsGateway {
    type Dependencies = ();

    /// Creates the gateway. Never fails.
    async fn inject((): ()) -> Result<Self> {
        Ok(Self)
    }
}

impl Controller for EventsGateway {
    type Injectables = ();

    /// Declares the handlers: each route is started by an event, not by a path.
    fn routes((): ()) -> ControllerBuilder<Self> {
        ControllerBuilder::new("")
            .route(
                on_connection()
                    .params((connected_socket(),))
                    .handler(Self::on_connect),
            )
            .route(
                subscribe_message("events")
                    .params((connected_socket(), message_body().to::<EventDto>()))
                    .handler(Self::events),
            )
    }
}

impl EventsGateway {
    /// Greets a client that has connected.
    async fn on_connect(self: Arc<Self>, client: WsClient) -> Result<()> {
        client.emit("welcome", "hello").await
    }

    /// Answers the `events` message with a `seen` event.
    async fn events(self: Arc<Self>, client: WsClient, dto: EventDto) -> Result<()> {
        client.emit("seen", dto.name).await
    }
}

/// The application.
#[module(imports = [WebSocketModule], controllers = [EventsGateway], exports = [WsServer])]
pub struct AppModule;
```

`message_body_field("id")` is `@MessageBody('id')`, and `.pipe(..)` adds a pipe to one argument. The two forms work together in one application, and `main` is the same.


## The guide

[GUIDE.md](GUIDE.md) covers the rest: [Replies](GUIDE.md#replies), [Errors](GUIDE.md#errors), [Connect and disconnect](GUIDE.md#connect-and-disconnect), [Guards, interceptors, pipes and filters](GUIDE.md#guards-interceptors-pipes-and-filters), [Rooms and sending to other clients](GUIDE.md#rooms-and-sending-to-other-clients), [Request scope](GUIDE.md#request-scope), [Testing](GUIDE.md#testing), [Security](GUIDE.md#security), [Several nodes](GUIDE.md#several-nodes), [Recovery after a reconnect](GUIDE.md#recovery-after-a-reconnect), [Differences from NestJS](GUIDE.md#differences-from-nestjs), [Not supported yet](GUIDE.md#not-supported-yet).

## For AI assistants

[skills/pravel-websockets](skills/pravel-websockets/SKILL.md) is an agent skill: one file with what an assistant needs to use this crate. Copy the folder to `.claude/skills/` of your project, or to the place where your tool looks for skills. Its Rust blocks run as tests. [AGENTS.md](AGENTS.md) is for assistants that work on this repository.

## Contributing

Issues and pull requests are welcome: see [CONTRIBUTING.md](CONTRIBUTING.md) and the [code of conduct](CODE_OF_CONDUCT.md). Report a vulnerability in private, as [SECURITY.md](SECURITY.md) describes. What changed is in the [changelog](CHANGELOG.md).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in `pravel-websockets` by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
