---
name: pravel-websockets
description: "WebSocket gateways for Pravel (Rust), the counterpart of @nestjs/websockets with platform-ws. Use for realtime, chat, rooms, broadcast, @WebSocketGateway or @SubscribeMessage. Not socket.io."
---

# pravel-websockets

## Install

```toml
pravel = { git = "https://github.com/praveldev/pravel" }
pravel-websockets = { git = "https://github.com/praveldev/websockets" }
serde = { version = "1", features = ["derive"] }
```

Or `pravel add pravel-websockets`.

| Feature | Adds |
|---|---|
| `redis` | `RedisBroker`, `RedisSessionStore` |
| `redis-tls` | The same with `rediss://` URLs |

## Minimal example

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

/// The application. It exports the server, so that `main` can reach it.
#[module(imports = [WebSocketModule], controllers = [EventsGateway], exports = [WsServer])]
pub struct AppModule;

/// Serves the gateway at `/ws` on port 3000.
#[pravel::main]
async fn main() -> Result<(), AppError> {
    let mut app = Factory::create::<AppModule>().await?;
    let server = app.get::<WsServer>();
    WsAdapter::new("/ws").attach(&mut app, server)?;
    app.listen(3000).await
}
```

Frames are JSON text `{"event":"events","data":{"name":"Tom"}}` both ways; a browser uses the plain `WebSocket` API.

## Common tasks

| Task | Code |
|---|---|
| Dependencies | `fn constructor(server: WsServer);` in the gateway |
| One field of the data | `#[message_body("id")] id: i64` |
| Reply | Return a value (sent as is), `WsResponse::new("event", data)` (named), or `()` (nothing) |
| Error | `return Err(WsException::new("limit is 100").into());` with `-> Result<T>` |
| Disconnect hook | `#[handle_disconnect]` |
| Rooms | `client.join(room)`, `client.leave(&room).await?`, `client.rooms()` |
| Send | `server.to(room).except_client(client.id()).emit("said", data).await?`, `server.broadcast(event, data)`, `server.to_client(id)` |
| All sockets of a user | `client.set_identity(user).await?`, then `server.to_identity(user)` |
| From a service or HTTP controller | import `WebSocketModule`, inject `WsServer` |
| Guards, pipes | `#[use_guards(G)]`, `#[use_pipes(P)]`; in a guard `ctx.switch_to_custom::<WsArgs>()?.get_client()` |
| Handshake data | `client.handshake().uri`, `.headers` |
| Several nodes | `.broker(RedisBroker::connect(url, "chat").await?)` on the adapter |
| Recovery after reconnect | `.recovery(Recovery::new(store))`; the page must send `pravel:recover` first (see GUIDE.md and `client.js`) |

## Rules that are easy to get wrong

Security:

- By default only the server's own origin is served. A front end elsewhere needs `.allowed_origins(["https://app.example.com"])` (exact, no trailing slash). `allow_any_origin()` is unsafe with cookies.
- Behind a proxy, on localhost or an internal network, list `allowed_origins`.
- Authenticate with a guard on the gateway class or on `#[handle_connection]`; a refused connection closes with 1008. A browser cannot set headers on a `WebSocket`: use a cookie, the query string or a first message.
- Application guards, pipes and filters (`APP_*` too) do not apply to messages unless `WsAdapter::inherit_app_config(true)`; or use `WsAdapter::use_global_guards`.
- The number of connections is unlimited: limit it at the proxy.
- `ClientId` and room names are not secrets. The `exception` event repeats the data as `cause`: `include_cause(false)` when it is private.
- With recovery, call `set_identity` as soon as the user is known, and drop the token at logout.

Behaviour:

- Defaults: payload 1 MiB, send queue 16 MiB, heartbeat 30 seconds, one message at a time per client (`max_concurrent_messages(n)`).
- Errors other than `WsException` and `BadRequestException` reach the client as "Internal server error".
- A broken `Validate` rule shows only "HTTP exception 400 Bad Request": call `validate()` in the handler to send your own `WsException`.
- A broker reaches other nodes; `server.clients()` lists this node only.

## Testing

`pravel-testing` has no WebSocket client. Listen on a free port and use `tokio-tungstenite` (a dev-dependency, with `futures-util`):

```rust
use futures_util::{SinkExt, StreamExt};
use pravel::prelude::*;
use pravel_websockets::{WebSocketModule, WsAdapter, WsServer, gateway};
use tokio_tungstenite::{connect_async, tungstenite::Message};

/// The gateway under test.
#[gateway]
impl GreetGateway {
    /// Returns the greeting.
    #[subscribe_message("greet")]
    async fn greet(name: String) -> String {
        format!("Hi {name}")
    }
}

/// The application under test.
#[module(imports = [WebSocketModule], controllers = [GreetGateway], exports = [WsServer])]
pub struct GreetModule;

/// Sends one message over a real socket and stops the application.
#[pravel::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut app = Factory::create::<GreetModule>().await?;
    let server = app.get::<WsServer>();
    WsAdapter::new("/ws").attach(&mut app, server)?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    let stop = app.shutdown_handle();
    let running = tokio::spawn(app.listen(listener));
    let (mut socket, _) = connect_async(format!("ws://127.0.0.1:{port}/ws")).await?;
    socket.send(Message::text(r#"{"event":"greet","data":"Tom"}"#)).await?;
    let reply = socket.next().await.ok_or("closed")??;
    assert_eq!(reply.into_text()?.as_str(), r#""Hi Tom""#);
    drop(socket);
    stop.shutdown();
    running.await??;
    Ok(())
}
```

## Do not

| NestJS habit | Write instead |
|---|---|
| `@WebSocketGateway({ path, cors })` | `#[gateway]`, `WsAdapter::new(path)`, `allowed_origins` |
| Gateway in `providers` | In `controllers` |
| `socket.io-client`, namespaces, acks | Plain `WebSocket`; these are not supported |
| `afterInit` | `OnApplicationBootstrap` |
| `throw new WsException` | `Err(WsException::new(..).into())` |

Not supported: socket.io, binary frames, a separate gateway port, Redis Cluster and Sentinel.
