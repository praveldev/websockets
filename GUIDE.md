# WebSocket gateways

This page shows `@nestjs/websockets` with `@nestjs/platform-ws` in TypeScript, then the same thing with `pravel-websockets`. Every Rust block on this page compiles and runs as a doctest, except where it says otherwise.

It is not on crates.io yet. Add it with the CLI, which takes it from GitHub:

```bash
pravel add pravel-websockets
```

The result is a dependency on this repository:

```toml
pravel-websockets = { git = "https://github.com/praveldev/websockets" }
```

Frames are JSON text, `{ "event": "..", "data": .. }`, both ways. This is the format of `@nestjs/platform-ws`, so a browser talks to a gateway with the plain `WebSocket` API. socket.io is not supported: see [Differences](#differences-from-nestjs).

**Before you deploy, read [Security](#security).** A gateway serves only pages of its own origin by default, and accepts every number of connections until you say otherwise. A page on another port needs `allowed_origins`.

- [A gateway](#a-gateway)
- [Replies](#replies)
- [Errors](#errors)
- [Connect and disconnect](#connect-and-disconnect)
- [Guards, interceptors, pipes and filters](#guards-interceptors-pipes-and-filters)
- [Rooms and sending to other clients](#rooms-and-sending-to-other-clients)
- [Request scope](#request-scope)
- [Testing](#testing)
- [Security](#security)
- [Several nodes](#several-nodes)
- [Recovery after a reconnect](#recovery-after-a-reconnect)
- [Differences from NestJS](#differences-from-nestjs)
- [Not supported yet](#not-supported-yet)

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

A page served by the same server (`http://localhost:3000`) opens it with `new WebSocket("ws://localhost:3000/ws")`; a page on another origin needs [`allowed_origins`](#origin). It sends `{"event":"events","data":{"name":"Tom"}}`. It receives `{"event":"welcome","data":"hello"}` and then `{"event":"seen","data":"Tom"}`.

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

## Replies

NestJS:

```ts
@SubscribeMessage('double')
double(@MessageBody('n') n: number): number {
  return n * 2;
}

@SubscribeMessage('sum')
sum(@MessageBody() data: { a: number; b: number }): WsResponse<number> {
  return { event: 'sum', data: data.a + data.b };
}

@SubscribeMessage('log')
log(@MessageBody() text: string): void {
  console.log(text);
}
```

pravel:

```rust
use pravel::prelude::*;
use pravel_websockets::{WsResponse, gateway};

/// A gateway that answers in the three ways.
#[gateway]
impl MathGateway {
    /// Returns a value. The reply is the frame `42`, with no event name.
    #[subscribe_message("double")]
    async fn double(#[message_body("n")] n: i64) -> i64 {
        n * 2
    }

    /// Returns a `WsResponse`. The reply is the frame `{"event":"sum","data":3}`.
    #[subscribe_message("sum")]
    async fn sum(#[message_body("a")] a: i64, #[message_body("b")] b: i64) -> WsResponse<i64> {
        WsResponse::new("sum", a + b)
    }

    /// Returns nothing. No frame is sent.
    #[subscribe_message("log")]
    async fn log(text: String) {
        tracing::info!("{text}");
    }
}
```

The rule is the one of `@nestjs/platform-ws`. A returned value is sent as JSON, as it is. A `WsResponse` names its event. `()`, `None` and `null` send nothing. A page that wants to tell replies apart uses `WsResponse`. The order of the keys in a frame is not fixed: read a frame as JSON, not as text.

Rust has no `throw`, so a handler that can fail returns `Result<T>`. See [Errors](#errors).

## Errors

NestJS:

```ts
@SubscribeMessage('withdraw')
withdraw(@MessageBody('amount') amount: number): number {
  if (amount > 100) {
    throw new WsException('The limit is 100');
  }
  return amount;
}
```

pravel:

```rust
use pravel::prelude::*;
use pravel_websockets::{WsException, gateway};

/// A gateway with a limit.
#[gateway]
impl BankGateway {
    /// Returns the amount, or fails with a `WsException` when it is over the limit.
    #[subscribe_message("withdraw")]
    async fn withdraw(#[message_body("amount")] amount: i64) -> Result<i64> {
        if amount > 100 {
            return Err(WsException::new("The limit is 100").into());
        }
        Ok(amount)
    }
}
```

The client gets the `exception` event, the same as with `BaseWsExceptionFilter`:

```json
{"event":"exception","data":{"status":"error","message":"The limit is 100","cause":{"pattern":"withdraw","data":{"amount":500}}}}
```

- A `WsException` with a message gives `status` and `message`. A `WsException` with a JSON object or array is sent as it is, without `cause`: `WsException::new(json!({ "code": 7 }))`.
- A `BadRequestException` is sent the same way, with its text. Pipes and the decoder of `message_body` raise it, so the client sees ``missing field `text` ``, the words of serde. See [Differences](#differences-from-nestjs).
- Every other error, a `NotFoundException` too, is logged on the server and sent as `"Internal server error"`. Its text never reaches the client.
- `cause` holds the event and the data that caused the error. Turn it off with `WsAdapter::include_cause(false)` when the data may be large or private.
- An `ExceptionFilter` works as for HTTP: add it with `#[use_filters(..)]` or `WsAdapter::use_global_filters`. It runs in a context of type `Custom("ws")`: see the [next part](#guards-interceptors-pipes-and-filters).
- A handler that panics does not end the connection. The client gets `"Internal server error"`.

### Validation

A message body is validated by its type, as a request body is: when the type of a `dto: TransferDto` or `#[message_body] dto` has `impl Validate`, a broken rule fails the message before the handler runs. See the validation recipe.

```rust
use pravel::prelude::*;
use pravel_websockets::gateway;
use serde::Deserialize;

/// The data of a `transfer` message.
#[derive(Deserialize)]
pub struct TransferDto {
    amount: i64,
}

impl Validate for TransferDto {
    /// The amount must be above zero.
    fn validate(&self) -> Vec<String> {
        let mut messages = Vec::new();
        if self.amount <= 0 {
            messages.push("amount must be above zero".to_owned());
        }
        messages
    }
}

/// A gateway with a validated message.
#[gateway]
impl TransferGateway {
    /// Returns the amount. A message with an amount of zero or less never gets here.
    #[subscribe_message("transfer")]
    async fn transfer(dto: TransferDto) -> i64 {
        dto.amount
    }
}
```

The client sees only the general text of the exception, `"HTTP exception 400 Bad Request"`, and not the list of messages: a gateway shows a `BadRequestException` by its status. To tell the client which rule broke, call `dto.validate()` in the handler and fail with `WsException::new(json!({ "code": 7 }))`, or with a message of your own. A pipe of your own on the field, `#[message_body("amount", MyPipe)]`, replaces the check: only that pipe runs.

## Connect and disconnect

NestJS:

```ts
@WebSocketGateway({ path: '/ws' })
export class PresenceGateway implements OnGatewayConnection, OnGatewayDisconnect {
  handleConnection(client: WebSocket) {
    console.log('connected');
  }
  handleDisconnect(client: WebSocket) {
    console.log('gone');
  }
}
```

pravel:

```rust
use pravel::prelude::*;
use pravel_websockets::{WsClient, gateway};

/// A gateway that logs who comes and goes.
#[gateway]
impl PresenceGateway {
    /// Runs once for each client that connects.
    #[handle_connection]
    async fn on_connect(client: WsClient) {
        tracing::info!("{} connected", client.id());
    }

    /// Runs once for each client that is gone, whatever the reason.
    #[handle_disconnect]
    async fn on_leave(client: WsClient) {
        tracing::info!("{} is gone", client.id());
    }
}
```

`client.id()` is a `ClientId`, unique across servers and restarts. It names the client. It is not a secret, so never use it to authenticate.

The hooks go through the whole pipeline, which `handleConnection` of NestJS does not. See [Differences](#differences-from-nestjs). In particular:

- **A guard on `#[handle_connection]` is a gate.** When it refuses, or the hook returns an error, the client gets the `exception` event and then the close code 1008., and neither the connect hook nor the disconnect hook runs for it.
- In `#[handle_connection]` and `#[handle_disconnect]` only `WsClient` is found without an attribute, and `#[message_body]` is refused, because there is no message.
- There is no `afterInit`. Use `OnApplicationBootstrap`, which NestJS also advises for set-up.
- `handle_disconnect` runs after the socket is gone, so what it returns or fails with cannot reach the client.

## Guards, interceptors, pipes and filters

These work as for HTTP, in the order of the pipeline, with a context of type `Custom("ws")`. `switchToWs()` is `switch_to_custom::<WsArgs>()`.

NestJS:

```ts
@Injectable()
export class TokenGuard implements CanActivate {
  canActivate(context: ExecutionContext): boolean {
    const client = context.switchToWs().getClient();
    return client.user !== undefined;
  }
}

@UseGuards(TokenGuard)
@WebSocketGateway({ path: '/ws' })
export class SecretGateway {
  @SubscribeMessage('secret')
  secret(@MessageBody(new TrimPipe()) text: string): string {
    return text;
  }
}
```

pravel:

```rust
use pravel::prelude::*;
use pravel_websockets::{WsArgs, WsClient, gateway};

/// Looks up the user of a token.
#[injectable]
impl Tokens {
    /// Returns the user of the `token` in the query string of the handshake, if there is one. A real application
    /// checks a signature or asks a database here.
    pub fn user_of(&self, client: &WsClient) -> Option<String> {
        let query = client.handshake().uri.query()?;
        let token = query.split('&').find_map(|pair| pair.strip_prefix("token="))?;
        token.strip_prefix("user-").map(str::to_owned)
    }
}

/// Lets a message through only for a client with a valid token.
#[injectable]
impl CanActivate for TokenGuard {
    fn constructor(tokens: Tokens);

    /// Reads the client from the context, as `switchToWs().getClient()` does.
    async fn can_activate(ctx: &ExecutionContext) -> Result<bool> {
        let args = ctx.switch_to_custom::<WsArgs>()?;
        Ok(self.tokens.user_of(args.get_client()).is_some())
    }
}

/// Removes the spaces around the text.
#[injectable]
impl PipeTransform for TrimPipe {
    /// The handler gets a JSON value again.
    type Output = Value;

    /// Trims a string and leaves any other value as it is.
    async fn transform(value: Value, _: &ArgumentMetadata) -> Result<Value> {
        Ok(match value {
            Value::String(text) => Value::String(text.trim().to_owned()),
            other => other,
        })
    }
}

/// A gateway behind the guard.
#[gateway]
#[use_guards(TokenGuard)]
impl SecretGateway {
    /// Returns the text without the spaces around it. The guard of the class runs first.
    #[subscribe_message("secret")]
    #[use_pipes(TrimPipe)]
    async fn secret(text: String) -> String {
        text
    }
}
```

- A guard that returns `Ok(false)` gives the `exception` event with `"Forbidden resource"`, as in NestJS. On `#[handle_connection]` it also closes the connection.
- A guard on the class applies to the hooks too, as above. Put it on the message handlers only when connecting must stay open.
- `#[use_pipes(..)]` and the global pipes see every argument of the message, so they take a JSON `Value` and return one. A pipe for one argument is written `#[custom(message_body_field("text").pipe(TrimPipe))]`, and it may change the type. The built-in pipes are in [Built-in pipes and validation](https://github.com/praveldev/validation).
- `WsAdapter::use_global_guards`, `use_global_interceptors`, `use_global_pipes` and `use_global_filters` add components for messages only. The components of the application apply to messages only after `WsAdapter::inherit_app_config(true)`, the same switch that microservices have. Default: they do not.
- A `ParamSource` of your own, written by the name of its function (`#[current_user]`) or as `#[custom(..)]`, `#[apply(..)]` decorators and `#[set_metadata(..)]` work in a gateway as in a controller: see Custom decorators. A parameter without an attribute never takes such a source, so a type that comes from the server needs its attribute. `#[context]` gives the `ExecutionContext`.

## Rooms and sending to other clients

NestJS with `platform-ws` has no rooms. With socket.io they are `client.join('room')` and `server.to('room').emit(..)`. `pravel-websockets` has them on plain WebSockets, and they work across [several nodes](#several-nodes).

socket.io:

```ts
@SubscribeMessage('join')
join(@ConnectedSocket() client: Socket, @MessageBody() room: string) {
  client.join(room);
  return { event: 'joined', data: room };
}

@SubscribeMessage('say')
say(@ConnectedSocket() client: Socket, @MessageBody() say: Say) {
  this.server.to(say.room).except(client.id).emit('said', say);
}
```

pravel:

```rust
use pravel::prelude::*;
use pravel_websockets::{WebSocketModule, WsClient, WsResponse, WsServer, gateway};
use serde::{Deserialize, Serialize};

/// The data of the `say` message, and of the `said` event.
#[derive(Serialize, Deserialize)]
pub struct Say {
    pub room: String,
    pub text: String,
}

/// A gateway with rooms. `server` is how a handler reaches clients other than the one that wrote.
#[gateway]
impl RoomsGateway {
    fn constructor(server: WsServer);

    /// Puts the client in a room and says so.
    #[subscribe_message("join")]
    async fn join(client: WsClient, room: String) -> WsResponse<String> {
        client.join(room.as_str());
        WsResponse::new("joined", room)
    }

    /// Sends the text to every member of the room, on every node, except the sender.
    #[subscribe_message("say")]
    async fn say(client: WsClient, say: Say) -> Result<()> {
        let room = say.room.as_str();
        self.server.to(room).except_client(client.id()).emit("said", &say).await
    }
}

/// The module of the gateway.
#[module(imports = [WebSocketModule], controllers = [RoomsGateway], exports = [WsServer])]
pub struct RoomsModule;
```

| socket.io | pravel |
|---|---|
| `client.join(room)` | `client.join(room)` |
| `client.leave(room)` | `client.leave(&room).await?`: with recovery on, it writes the session to the store, so it can fail, also when another connection has taken the session |
| `client.rooms` | `client.rooms()`. A client is not in a room named after its id: use `to_client` |
| `server.emit(..)` | `server.broadcast(event, data)` or `server.emitter().emit(..)` |
| `server.to(room).emit(..)` | `server.to(room).emit(event, data)` |
| `.to(a).to(b)` | `.to(a).to(b)`: the union |
| `.except(room)` | `.except(room)` |
| `socket.broadcast` | `.except_client(client.id())` |
| `server.to(socketId)` | `server.to_client(id)` |
| `.local` | `.local()`: this node only |
| a user with several sockets | `client.set_identity("user-1")`, then `server.to_identity("user-1")` |
| `server.sockets.sockets` | `server.clients()`: the clients of this node only |

Every `emit` is `async` and fails when the data cannot be serialized, so `?` it. A client that is gone is skipped. A client that reads too slowly is disconnected (see [limits](#limits)) and the others still get the frame.

`WsServer` is a provider, so any provider or HTTP controller can ask for `Arc<WsServer>` and send to clients. This is `@WebSocketServer()` in a service:

```rust
use pravel::prelude::*;
use pravel_websockets::{WebSocketModule, WsServer};

/// Sends notices to the clients of a room.
#[injectable]
impl Announcer {
    fn constructor(server: WsServer);

    /// Sends the text to the room, on every node.
    pub async fn notice(room: &str, text: &str) -> Result<()> {
        self.server.to(room).emit("notice", text).await
    }
}

/// Serves `/news`.
#[controller("news")]
impl NewsController {
    fn constructor(announcer: Announcer);

    /// Sends the text to the room, from an HTTP request.
    #[post(":room")]
    async fn publish(#[param("room")] room: String, #[body] text: String) -> Result<&'static str> {
        self.announcer.notice(&room, &text).await?;
        Ok("sent")
    }
}

/// The module: it imports the module of the server.
#[module(
    imports = [WebSocketModule],
    controllers = [NewsController],
    providers = [Announcer],
    exports = [WsServer],
)]
pub struct NewsModule;
```

Import `WebSocketModule` in every module that needs `WsServer`. It creates one server, and every importer gets the same one.

## Request scope

A request-scoped provider in a gateway gets **one instance for each message**. Both arguments of one message share it, and it is dropped when the message is done. See Request scope for the rest.

```rust
use pravel::prelude::*;
use pravel_websockets::{WebSocketModule, WsServer, gateway};

/// A value that exists for one message.
pub struct Ticket {
    number: usize,
}

#[injectable(scope = REQUEST)]
impl Ticket {
    /// Creates the ticket. It runs once for each message that asks for one.
    fn new() -> Self {
        Self { number: 1 }
    }
}

/// A gateway that asks for the ticket.
#[gateway]
impl BoothGateway {
    /// Returns the number of the ticket of this message.
    #[subscribe_message("ticket")]
    async fn ticket(#[request_scoped] ticket: Arc<Ticket>) -> usize {
        ticket.number
    }
}

/// The module: `RequestProvider<Ticket>` is what makes the ticket available.
#[module(
    imports = [WebSocketModule],
    controllers = [BoothGateway],
    providers = [RequestProvider<Ticket>],
    exports = [WsServer],
)]
pub struct BoothModule;
```

## Testing

`pravel-testing` calls HTTP routes without a port. It has no WebSocket client, so a test of a gateway starts the application on a free port and opens a real socket with `tokio-tungstenite`, which is a dev-dependency. Replacing providers works as in Testing. This block runs as a doctest:

```rust
use futures_util::{SinkExt, StreamExt};
use pravel::prelude::*;
use pravel_testing::Test;
use pravel_websockets::{WebSocketModule, WsAdapter, WsServer, gateway};
use tokio_tungstenite::{connect_async, tungstenite::Message};

/// The words a gateway greets with.
pub struct Greeting(pub String);

/// A gateway that greets by name.
#[gateway]
impl GreetGateway {
    fn constructor(greeting: Greeting);

    /// Returns the greeting and the name.
    #[subscribe_message("greet")]
    async fn greet(name: String) -> String {
        format!("{} {name}", self.greeting.0)
    }
}

/// The application under test.
#[module(
    imports = [WebSocketModule],
    controllers = [GreetGateway],
    providers = [{ provide: Greeting, use_value: Greeting("Hello".to_owned()) }],
    exports = [WsServer],
)]
pub struct GreetModule;

/// Replaces the greeting, starts the application on a free port, asks for a greeting and stops the application.
#[pravel::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let module = Test::create_testing_module::<GreetModule>()
        .override_provider::<Greeting>()
        .use_value(Arc::new(Greeting("Hi".to_owned())))
        .compile()
        .await?;
    let mut app = module.create_application();
    let server = app.get::<WsServer>();
    WsAdapter::new("/ws").attach(&mut app, server)?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    let stop = app.shutdown_handle();
    let running = tokio::spawn(app.listen(listener));

    let (mut socket, _) = connect_async(format!("ws://127.0.0.1:{port}/ws")).await?;
    socket.send(Message::text(r#"{"event":"greet","data":"Tom"}"#)).await?;
    let reply = socket.next().await.ok_or("the socket closed")??;
    assert_eq!(reply.into_text()?.as_str(), r#""Hi Tom""#);

    drop(socket);
    stop.shutdown();
    running.await??;
    Ok(())
}
```

Notice that the reply is the JSON text of the string, with its quotes. Two servers in one process make two nodes: give both a clone of one `MemoryBroker`. A `ws` client sends no `Origin`, so a test does not meet the origin check.

## Security

Read this part before the gateway meets the internet.

### Origin

Browsers do not apply CORS to WebSockets, so a page on any site can open a socket to your server, and the browser sends the cookies of the user with it. The adapter checks the `Origin` header before the upgrade:

- **By default** a handshake that has an `Origin` is served only when the origin is the server's own: its host and port are those of the `Host` header, compared without regard to case, and the default port of the scheme counts as no port. A client that sends no `Origin`, such as a script or another server, is served. `Origin: null` and an origin that cannot be parsed are refused. **This differs from `ws` in NestJS**, which accepts every origin.
- **A refusal** is a `403` answer to the handshake. The socket never opens, and the browser reports a failed connection, close code 1006. The server writes one `warn` line, at most once every ten seconds, with the origin and the host as sent, and the two ways out.
- **`localhost` and `127.0.0.1` are two origins**, although they are one machine. A page opened as `http://localhost:3000` that connects to `ws://127.0.0.1:3000/ws` is refused. Build the address from `location.host`.
- **A front end on another origin**, such as `http://localhost:5173` against a server on port 3000, needs `allowed_origins`. It replaces the default: only the list is served, and the server's own origin too only when it is in the list.
- **`allow_any_origin()`** switches the check off. Use it only for a gateway that has no cookies or other credentials that the browser sends by itself, or that checks the handshake with `verify_client`.

```rust
use pravel_websockets::WsAdapter;

/// Serves `/ws` to the pages of one site, and to a front end in development. Any other origin gets 403 before the
/// upgrade.
pub fn adapter() -> WsAdapter {
    WsAdapter::new("/ws").allowed_origins(["https://app.example.com", "http://localhost:5173"])
}
```

- **The list is compared without regard to case, as whole texts.** Write each entry as the browser sends it: `scheme://host[:port]`, with the port only when it is not the default, and **no trailing slash**. An entry that is not that, or `null`, makes the application fail to start, with an error that names the entry: a trailing slash, a path, a wildcard such as `https://*.example.com`, or no scheme could never match what a browser sends.
- **Behind a proxy that rewrites `Host`**, the server's own origin no longer matches what browsers send. Use `allowed_origins` with the public origins. `X-Forwarded-Host` and `Forwarded` are not read, because any client can set them. A proxy that sets `Host` to its upstream, such as `localhost:3000`, also makes pages from that address pass the default check: list the public origin and nothing else.
- **The scheme.** When the application serves HTTPS itself (`set_https_options`), only `https` and `wss` origins count as its own, so a plain `http://` page of the same host is refused. Behind a proxy that ends TLS the server cannot see the scheme, and the scheme of `Origin` is not compared: `http://app.example.com` passes like `https://app.example.com`. List the `https://` origins in `allowed_origins` there.
- **A gateway on `localhost` or on an internal network, without authentication, needs `allowed_origins` too.** With DNS rebinding a page of another site gets a name that points at your machine, and then `Origin` and `Host` agree. Only a list stops it.
- **An application that uses cookies must not rely on the default alone**, and must not use `allow_any_origin()`.
- **The check stops browsers, not programs.** A script sends any `Origin` it likes, or none. Authentication stops programs.
- With recovery, every reconnection is a new handshake and is checked again.
- `verify_client(|handshake| ..)` is the other check. It runs after the origin check, reads the head of the handshake, returns `true` or `false`, and answers 403 on `false`. It cannot wait, so it cannot ask a database: use a guard for that.

### Authenticate in a connect guard

A browser cannot set a header on a `WebSocket`. A token reaches the server in a cookie, in the query string (`?token=..`), in `Sec-WebSocket-Protocol`, or in the first message. The guard of [Guards, interceptors, pipes and filters](#guards-interceptors-pipes-and-filters) reads the query string. Put such a guard on the class, or on `#[handle_connection]`: a client it refuses gets the `exception` event, then the close code 1008, and no handler runs for it.

- A token in the query string reaches the logs of every proxy on the way. Use a short-lived one.
- With a login by message, there is no handshake credential: guard every message, and call `set_identity` when the user is known (see [Recovery](#recovery-after-a-reconnect)).
- A message is untrusted data. Decode it into a type, and check its rules in a pipe.
- `cause` of the `exception` event repeats the data of the message, and the text of a `BadRequestException` can repeat what the client sent. Do not log either without thought, and use `include_cause(false)` when the data may be private.
- The `ClientId` and the room names are not secrets.
- Use `wss://`. A page served over HTTPS cannot open `ws://`. Terminate TLS at the load balancer, as for any HTTP traffic. Or let the application serve HTTPS itself with `set_https_options`: a gateway works there as well.

### Limits

Everything an open socket holds has a limit with a default. Change them on the `WsAdapter`:

| Setting | Default | What happens past it |
|---|---|---|
| `max_payload(bytes)` | 1 MiB, as in `@nestjs/platform-ws` | the connection closes with 1009 |
| `max_concurrent_messages(n)` | 1: the messages of one client run one after another | the client is not read until one is done |
| `max_send_queue(bytes)` | 16 MiB waiting for one client | the client is disconnected |
| `heartbeat(Some(period))` | a ping every 30 seconds | two periods without a frame end the connection |
| `grace_period(Some(period))` | the shutdown timeout of the application, 10 seconds | handlers still running are dropped with their sockets |
| `broker_queue(n)`, `broker_queue_bytes(n)` | 1,024 emissions, 64 MiB | new emissions are dropped, with a warning |
| `max_node_payload(bytes)` | `max_payload` | an `emit` that leaves the node fails with `WsSendError::TooLarge` |
| `Recovery::hello_timeout`, `max_replay`, `max_replay_bytes` | 5 seconds, 1,000 events, 4 MiB | see [Recovery](#recovery-after-a-reconnect) |

```rust
use std::time::Duration;

use pravel_websockets::WsAdapter;

/// Serves `/ws` with smaller limits than the defaults.
pub fn adapter() -> WsAdapter {
    WsAdapter::new("/ws")
        .max_payload(64 * 1024)
        .max_send_queue(4 * 1024 * 1024)
        .heartbeat(Some(Duration::from_secs(20)))
        .include_cause(false)
}
```

**There is no limit on the number of connections.** Each one costs memory for its queue and its tasks. Limit them where you can count them: the load balancer, the reverse proxy, or the operating system (`ulimit -n`). A server that is full of idle clients is a denial of service that the payload limits do not prevent.

### Brokers and stores are trusted

Nothing that passes through a broker or a store is signed or encrypted, and a node delivers what it reads. A payload is checked for its size and its shape, then trusted. The log of a store holds the data of your broadcasts, and a session holds the id and the rooms of a client. Protect the Redis server as you protect your database: a private network, a password, and `redis-tls` for `rediss://` URLs. A recovery token is a secret of the client, and works once.

## Several nodes

One server is one process, and a socket lives on the node that accepted it. When the application runs on several nodes behind a load balancer, three problems appear, and each has its own part. They are optional, and a gateway that uses none of them costs nothing.

| Problem | Part | Default |
|---|---|---|
| A broadcast, or a message to a room or a user, must reach clients on other nodes | a `WsBroker` | none: local delivery only |
| A client that loses its node comes back to another one and wants its id, its rooms and what it missed | `Recovery` with a `WsSessionStore` | off |
| The broker or the store is slow or down | rules that are always on | on |

socket.io solves the first with `@socket.io/redis-adapter` and the second with `connectionStateRecovery`. Plain `@nestjs/platform-ws` has neither. These parts give both to plain WebSockets.

### What a broker does, and what it cannot do

- With a broker, every `emit` is delivered to the matching clients of its own node first. Then the emission goes to the broker, and each other node delivers it to its own matching clients. `broadcast`, `to(room)`, `to_client(id)` and `to_identity(name)` reach every node this way.
- A broker does not move sockets. A `WsClient` is a handle to a socket of **this** node. Rooms and identities are indexes of each node, and `join` changes the node that serves the client. There is no `server.in(room).socketsJoin(..)` for a client of another node.
- `server.clients()` and `local_room(..)` list the clients of this node only. `.local()` on an emission skips the broker.
- Frames from one node reach a client in the order the node sent them. Across nodes there is no order.
- A node reads from the broker from the moment it starts serving. An emission sent before another node subscribed does not reach that node.
- A broker may lose a payload or deliver it twice, and may hand a node its own payloads back. The server drops duplicates and its own.

The two parts for tests and for one process are `MemoryBroker` and `MemorySessionStore`. Clones share their state, so two servers in one process behave as two nodes:

```rust
use pravel_websockets::{MemoryBroker, MemorySessionStore, Recovery, WsAdapter};

/// Builds the adapter of one node. Give every node a clone of the same broker and the same store.
pub fn adapter(broker: &MemoryBroker, store: &MemorySessionStore) -> WsAdapter {
    WsAdapter::new("/ws")
        .broker(broker.clone())
        .recovery(Recovery::new(store.clone()))
}
```

A broker of your own, for NATS or PostgreSQL `NOTIFY`, implements `WsBroker`: `publish` sends a payload to every node, and `subscribe` returns the payloads of the nodes. A store implements `WsSessionStore`.

### No sticky sessions

socket.io needs sticky sessions because its long-polling spreads one session over several HTTP requests. A plain WebSocket is one HTTP upgrade on one TCP connection. The load balancer chooses a node once, and every frame of the connection goes to it. Recovery is built so that the reconnection may land on any node. What a deployment needs:

- The load balancer passes the `Upgrade` header.
- Its idle timeout is longer than the heartbeat, 30 seconds by default. The heartbeat is a frame, so a connection that is quiet is not idle for the balancer. Load balancers often default to 60 seconds, so check yours.
- You stop a node with `SIGTERM`, after `enable_shutdown_hooks()`. It closes its sockets within `grace_period`, and with recovery on the pages reconnect to the other nodes.

### Redis

> `RedisBroker`, `RedisSessionStore` and the `WsBroker` and `WsSessionStore` traits may change before 1.0.

Redis is a cargo feature of `pravel-websockets`, not a crate of its own, and it is off by default. A build without it has no Redis client.

```toml
pravel-websockets = { git = "https://github.com/praveldev/websockets", features = ["redis"] }
# use "redis-tls" instead for rediss:// URLs
```

```rust
use std::error::Error;
use std::time::Duration;

use pravel_websockets::{Recovery, RedisBroker, RedisSessionStore, WsAdapter};

/// Builds the adapter of one node that reaches the others through the Redis server at `url`. Every node uses the
/// same `"chat"`, which names the channel and the keys. Fails when the first connection fails.
pub async fn adapter(url: &str) -> Result<WsAdapter, Box<dyn Error + Send + Sync>> {
    let broker = RedisBroker::connect(url, "chat").await?;
    let store = RedisSessionStore::connect(url, "chat").await?;
    let recovery = Recovery::new(store).max_disconnection(Duration::from_secs(120));
    Ok(WsAdapter::new("/ws").broker(broker).recovery(recovery))
}
```

- `RedisBroker` is Pub/Sub on the channel `pravel:ws:<name>`. It needs Redis 6 or later, because it speaks RESP3, or Valkey.
- `RedisSessionStore` keeps sessions as keys with an expiry, and the log as a stream: keys `pravel:ws:<name>:session:<token>` and `pravel:ws:<name>:log`. It needs Redis 6.2 or later. `max_entries(n)` (default 10,000) and `log_expiry(period)` (default one hour) tune the log. A client that was away longer than the log gets a gap.
- Use another name for each application that shares a Redis server.
- Both open their own connections, wait five seconds for an answer at most, and reconnect by themselves. Redis Cluster and Sentinel are not supported.

The Redis broker and store pass the same contract tests as those in memory, with Redis 8, also after a lost connection. They have not been run against Valkey or a cluster.

A Redis user with an ACL needs the channel pattern `pravel:ws:<name>*`, not only the channel: each subscription also uses a short-lived channel `pravel:ws:<name>:sync:<n>`, which marks where it begins.

When Redis is down, the gateway goes on:

- Delivery to the clients of the node never waits for the broker or the store.
- Emissions wait in the queue of the broker, 1,024 of them or 64 MiB. A full queue drops the new ones and warns, at most once every ten seconds. A `publish` that fails is logged and not tried again, because a retry would reorder the payloads.
- The node subscribes again after 100 milliseconds, then 200, doubling up to ten seconds, with jitter. Emissions of the other nodes made meanwhile do not reach the clients that stay connected. With recovery on, a client that reconnects reads them from the log.
- With recovery on, a store that is slow or down makes `emit` wait 250 milliseconds at most, `append_timeout`. The frame then goes out without an offset, and the store is skipped for five seconds. A replay that reaches such a gap is a gap: `recovered: false`. A connection that cannot be stored gets `token: null` and cannot be recovered. Nobody is disconnected for it.

## Recovery after a reconnect

> The frames of recovery (`pravel:recover`, `pravel:session`) and the `WsSessionStore` trait may change before 1.0.

A page loses its socket: the network drops, a node restarts, a deploy replaces the process. With recovery on, a page that reconnects, to any node, gets its client id and its rooms back, and the events it missed are replayed. This is `connectionStateRecovery` of socket.io, on plain WebSockets.

It is off by default. When it is off, the frames and the connection are exactly as described above.

### When to turn it on

Turn it on when a page builds state from broadcasts, such as a chat, a feed or a counter, and a gap would be a bug; or when you restart nodes while pages are open and do not want every page to reload. Leave it off when every message has a reply that carries all the state, because the page then reloads by asking.

What it costs:

- It needs a `WsSessionStore`: Redis for several nodes, `MemorySessionStore` for a single process.
- Every page must send a first frame, the hello. **The server waits for it for `hello_timeout`, 5 seconds, before the connect hooks run.** A page that sends nothing first waits that long. A page that sends another frame first starts a new session, and that frame is handled as an ordinary message.
- Every emission through `WsServer` or `WsEmitter` is written to the log of the store.
- The page must keep a token and an offset, and handle `recovered: false`. The helper below does it.

```rust
use std::time::Duration;

use pravel_websockets::{MemorySessionStore, Recovery, WsAdapter};

/// Serves `/ws` with recovery: a session is kept for two minutes after its connection is lost.
pub fn adapter() -> WsAdapter {
    let recovery = Recovery::new(MemorySessionStore::new())
        .max_disconnection(Duration::from_secs(120))
        .max_replay(1000);
    WsAdapter::new("/ws").recovery(recovery)
}
```

| Setting of `Recovery` | Default |
|---|---|
| `max_disconnection(period)`: how long a session outlives its connection | 2 minutes |
| `hello_timeout(period)`: how long a connection waits for the first frame | 5 seconds |
| `max_replay(events)`: more missed events count as a gap | 1,000 |
| `max_replay_bytes(bytes)`: more bytes of missed frames count as a gap | 4 MiB |
| `append_timeout(period)`: how long an `emit` waits for the log | 250 milliseconds |

### The protocol of a page

Every frame is JSON text. With recovery on, a page does the following.

1. **Hello.** Right after the socket opens, it sends `{"event":"pravel:recover","data":{"token":null,"offset":null}}`. The first time both are `null`. Later they are the `token` of the last `pravel:session` and the highest `offset` the page has seen.
2. **Session.** The server answers with `pravel:session`, always the first frame the page receives: `{"event":"pravel:session","data":{"id":"..","token":"..","recovered":false,"offset":"17-0"}}`. The `token` replaces the old one, which is spent: a token works once. A `null` token means this connection cannot be recovered. `recovered` is `true` when everything the page missed was replayed, and the replayed frames follow. `offset` is where the page stands before the frames that follow: the offset it sent, or the position of the log for a new session. **Always replace the offset of the page with it, even by a lower one**, and then take the highest offset of the frames.
3. **Offsets.** A frame of an emission through `WsServer` or `WsEmitter` carries `"offset":"<major>-<minor>"`. Replies, `client.emit` frames and the `exception` event do not. To compare two offsets, split each at the `-` and compare the two parts as numbers, not as text: `"9-0"` is lower than `"10-0"`. A frame without an offset must not lower it.
4. **Reconnect** after a random time between zero and a limit that starts at 0.5 seconds and doubles up to 30 seconds (full jitter). After the close code 1012 the first wait is between zero and 2 seconds. The limit goes back to the start after a connection that lasted. Without the jitter, every page of a node that went away comes back at once.

```text
page   -> {"event":"pravel:recover","data":{"token":null,"offset":null}}
server -> {"event":"pravel:session","data":{"id":"..","token":"Zk3..","recovered":false,"offset":"17-0"}}
server -> {"event":"news","data":"x","offset":"18-0"}
           ... the socket drops ...
page   -> {"event":"pravel:recover","data":{"token":"Zk3..","offset":"18-0"}}
server -> {"event":"pravel:session","data":{"id":"..","token":"Qp9..","recovered":true,"offset":"18-0"}}
server -> {"event":"news","data":"y","offset":"19-0"}
server -> {"event":"news","data":"z","offset":"20-0"}
```

What the page does on each close code:

| Code | Meaning | The page |
|---|---|---|
| 1012 | The server restarts, or another connection took the session | reconnects: it is not an error |
| 1001 | The server goes away without recovery, or the page reloads | reconnects |
| none (1006) | The socket ended without a close frame, or the handshake was refused with 403 (a refused origin, or `verify_client`): a browser reports both as 1006 and does not say why | reconnects, and tells the page after a few attempts that never opened |
| 1000 | A close on purpose, by either side. The session is gone | stays closed, and opens a new one only if the user asks |
| 1008 | A connect hook refused the page, after an `exception` event that says why | fixes the cause, such as the credentials, before it tries again |
| 1009 | The page sent a frame larger than `max_payload` | does not send it again |

With recovery on, a node that shuts down saves its sessions and closes with 1012 instead of 1001.

**A page that stops only on 1008 never stops when its origin is refused.** The refusal comes before the upgrade, so the page sees a failed connection (1006) that never opened, which is the same as a server that is away. The helper below cannot tell them apart, so it does not stop: after ten attempts that never opened it calls `onUnreachable` once, so that the page can tell the user, and it goes on trying every 30 seconds at most. An open connection starts the count again. A refused origin shows in the browser console and in the `warn` line of the server.

### The helper

A page does not have to write this each time. This helper is in [`client.js`](client.js). It is 43 lines, and has no dependency:

```js
// A WebSocket that reconnects by itself and asks the server for its session back (`pravel:recover`).
// `url` is a string, or a function that returns one, so that every attempt can name another node.
function newer(a, b) { // true when the offset `a` is higher than `b`: compare the two parts as numbers
  const [am, an] = a.split('-').map(Number), [bm, bn] = b.split('-').map(Number);
  return am !== bm ? am > bm : an > bn;
}

function recoveringSocket(url, { onEvent, onSession, onUnreachable }) {
  let token = null, offset = null, limit = 500, tries = 0, ws, done = false;
  function open() {
    const started = Date.now();
    let wasOpen = false;
    ws = new WebSocket(typeof url === 'function' ? url() : url);
    ws.onopen = () => { wasOpen = true; tries = 0; ws.send(JSON.stringify({ event: 'pravel:recover', data: { token, offset } })); };
    ws.onmessage = ({ data }) => {
      const frame = JSON.parse(data);
      if (frame.event !== 'pravel:session') {
        if (frame.offset && (!offset || newer(frame.offset, offset))) offset = frame.offset; // never lower it
        return onEvent(frame);
      }
      offset = frame.data.offset; // where the page stands before the frames that follow: replaces any offset
      token = frame.data.token; // the old token is spent; null means this connection cannot be recovered
      onSession(frame.data); // `recovered: false` means: load the state of the page again
    };
    ws.onclose = ({ code }) => {
      if (Date.now() - started > 10000) limit = 500; // the connection lasted: start the backoff again
      // 1000: closed on purpose. 1008: refused, fix the cause first. 1009: the frame was too large.
      if (done || [1000, 1008, 1009].includes(code)) return;
      // A refused handshake (403, such as a refused origin) and an outage look the same: code 1006, never opened.
      // Tell the page once after ten such attempts, and go on trying; an open connection starts the count again.
      if (!wasOpen && ++tries === 10 && onUnreachable) onUnreachable();
      // Full jitter, so that clients do not come back together. After 1012 the first wait is up to 2 seconds.
      setTimeout(open, Math.random() * (code === 1012 && limit === 500 ? 2000 : limit));
      limit = Math.min(limit * 2, 30000);
    };
  }
  open();
  return {
    send: (event, data) => ws.send(JSON.stringify({ event, data })),
    get socket() { return ws; },
    logout() { done = true; token = offset = null; ws.close(1000); }, // drop the token with the user
  };
}
```

It was run with `node` 22, which has a global `WebSocket`, against two nodes of the sample on ports 3100 and 3101. A client of the first node got a message said on the second. Its socket was then closed with the code 4000, a loss as far as the server can tell. It reconnected to the second node with the same id, `recovered` was `true`, and the message sent in between was replayed. The Redis path is not part of that run. After that run I added `onUnreachable`, called once after ten attempts that never opened; it was run against a port where nothing listens (called once, and the client kept trying), and once more against a node. A refused origin itself was checked with a raw handshake (403 and the `warn` line), not with a browser, because `node` sends no `Origin`.

### Identity: who a session belongs to

A token alone must not give the rooms of one user to another. The session is bound to the **identity** of the client:

- When your connect hook calls `client.set_identity(user)`, the identity is that value. A session is restored only for a connection that sets the same one. A different identity, or none, gets a new session: a new id, no rooms, `recovered: false`. The client is not closed.
- When the hooks set none, the identity is a salted digest of the credentials of the handshake: `Authorization`, `Cookie`, `Sec-WebSocket-Protocol` and the query string. The credentials themselves are never stored. A reconnection with other credentials gets a new session.

```rust
use pravel::prelude::*;
use pravel_websockets::{WsClient, gateway};

/// A gateway that names the user of a connection.
#[gateway]
impl AccountGateway {
    /// Names the user from the query string and puts the client in the room of the user.
    #[handle_connection]
    async fn on_connect(client: WsClient) -> Result<()> {
        let query = client.handshake().uri.query().unwrap_or_default();
        let user = query.strip_prefix("user=").unwrap_or("anonymous");
        client.set_identity(user).await?;
        client.join(format!("user:{user}"));
        Ok(())
    }

    /// A login by message: name the user as soon as it is known.
    #[subscribe_message("login")]
    async fn login(client: WsClient, user: String) -> Result<()> {
        client.set_identity(user.as_str()).await?;
        client.join(format!("user:{user}"));
        Ok(())
    }
}
```

`set_identity` returns an error when the store did not confirm the session in time. The identity is set on this node, but a recovery within `max_disconnection` may find the old one and start a new session. It also fails when another connection has taken the session: the error answers `is_superseded()` with `true`, the session keeps its old state, and this connection is being closed. `leave` fails in the same two cases. `client.identity()` returns what you set, and nothing else.

There are two cases that the server cannot see, and your application must:

1. **A login by message without `set_identity`.** A handshake without any credentials is anonymous, and the token alone restores it. If the page keeps its token, the next user of the same page gets the rooms of the one before. Call `set_identity` as soon as the user is known.
2. **A cookie that keeps its value across a logout and a login.** The default identity is the same for both users, so the second gets the rooms of the first. The page must **drop its token and its offset when the user logs out**, as `logout()` of the helper does, or the application must call `set_identity` with the user.

Restored rooms are not authorised again. The connect hooks run again, with their guards, and refuse a user who is blocked meanwhile: there is no `skipMiddlewares`. But a room the client joined earlier is joined again as it was. To take away access to a room, make the client leave it with `leave`, which writes the session before it returns, and do not rely on refusing the next `join`.

### What `recovered: false` asks of the page

`recovered: false` is not an error. It means that the server could not bring the page up to date: this is a new session, the token was spent or expired, another user is connecting, the page missed more than `max_replay` events, or the log had a gap. The page must load its state again, with an HTTP call or with a message, as it does on its first visit. The helper calls `onSession(data)` on every connection, so check `data.recovered` there.

Recovery does not always succeed, and the page must be ready for that. A page that disconnects within the latency of the broker of an emission from another node can miss it, even after recovery, when a later frame reached it first.

What is replayed:

- Only events from `WsServer` and `WsEmitter`, and not those of `.local()`. Replies, `client.emit` and `exception` answer a connected client and are not logged.
- Never an event emitted before the session began, or before the client joined the room that the event was for, or before the identity was set.
- Frames are replayed oldest first, at most `max_replay` of them and `max_replay_bytes`; the replay is built before `pravel:session` is sent. Live frames wait until it has been sent.
- `client.recovered()` is `true` in a message handler when this connection took over a session. It is `false` in the connect hooks.
- When another connection takes the session, the old one closes with 1012 and `client.is_replaced()` is `true` in its disconnect hook: do not mark the user offline then, because the new connection holds the id.

## Differences from NestJS

- **Handlers return `Result`.** A handler fails with `Err(WsException::new(..).into())` instead of `throw new WsException(..)`.
- **One message at a time for each client.** The messages of one client run one after another, in the order they arrived, and the client is not read while one runs. NestJS handles up to 1,000 messages of a client at once. Set `max_concurrent_messages(n)` to allow more. Clients do not wait for each other.
- **The hooks are part of the pipeline.** Guards, interceptors, pipes and filters run for `#[handle_connection]` and `#[handle_disconnect]`. A refused connect hook sends the `exception` event and closes with 1008. In NestJS, `handleConnection` is not a gate.
- **A `BadRequestException` is shown to the client.** Pipes and the decoder of `message_body` raise it, so the client sees ``missing field `text` ``, in the words of serde. NestJS shows `Internal server error` for it unless the pipe throws a `WsException`. Every other error that is not a `WsException` is still hidden behind `Internal server error`.
- **One path for all gateways.** `WsAdapter::new("/ws")` takes the path; there is no `@WebSocketGateway({ path, port, namespace, cors })`; the origins are `allowed_origins` on the adapter. The global prefix does not apply to it, as in NestJS. A second adapter on the same path fails at `init`.
- **A gateway is in `controllers`**, not in `providers`, and `@WebSocketServer()` is `Arc<WsServer>` in a field. `WebSocketModule` provides and exports it.
- **No `afterInit`.** Use `OnApplicationBootstrap`.
- **Rooms and recovery are on plain WebSockets.** In NestJS they come with socket.io. The frames `pravel:recover` and `pravel:session` are pravel's own, not the protocol of socket.io.
- **The origin is checked by default.** `ws` in NestJS accepts every origin. Here only the server's own origin is served until you call `allowed_origins([..])` or `allow_any_origin()`: see [Origin](#origin).
- **socket.io is not supported.** No `IoAdapter`, no namespaces, no acknowledgements, no long-polling, no `socket.io-client`: a page uses the plain `WebSocket` API.
- **Binary frames are ignored.** So are text frames that are not JSON, JSON that is not `{ "event": .., "data": .. }`, and events that no handler claims. They are logged at debug level, and the connection stays open.
- **A request-scoped provider lives for one message**, the request of a gateway. In NestJS the request context is kept on the client object, so a request-scoped provider lives as long as the connection.
- **Shutdown** sends the close code 1001, or 1012 with recovery, waits for the handlers that run, within `grace_period`, and then ends.
- A gateway is a controller, so everything that a controller has works in it: custom decorators, `#[set_metadata]`, request scope and the rest of the pipeline.

## Not supported yet

- The socket.io protocol, namespaces, acknowledgements (`@Ack`), `fetchSockets`, `serverSideEmit` and `socketsJoin` for a client of another node. They belong to socket.io; pravel has no adapter for it yet.
- Binary frames.
- The options of `@WebSocketGateway` other than the path: a separate port for a gateway, `namespace`, `cors`, `transports`.
- A WebSocket client in `pravel-testing`. A test opens a real socket, as above.
- Redis Cluster and Sentinel.
- Signed or encrypted payloads on the broker. Brokers and stores are trusted infrastructure.
- Replay of replies and of `client.emit` frames.
- `skipMiddlewares`: the connect hooks always run again after a recovery.
