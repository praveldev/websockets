//! WS9: a gateway written with `#[gateway]` and the same one written by hand behave alike over a real socket.

// The helpers are not `#[test]` functions, so clippy does not count them as tests.
#![allow(clippy::unwrap_used, clippy::panic, clippy::indexing_slicing)]

use std::{net::SocketAddr, sync::Arc, time::Duration};

use futures_util::{SinkExt, StreamExt};
use pravel::{Export, Module, ParseIntPipe, Value, prelude::*};
use pravel_websockets::{
    ClientId, WebSocketModule, WsAdapter, WsClient, WsResponse, WsServer, message_body_field,
};
use pravel_websockets_macros::gateway;
use serde::Deserialize;
use serde_json::json;
use tokio::{net::TcpStream, time::timeout};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message as Frame,
};

/// How long a test waits for a frame, so that a bug fails the test instead of hanging it.
const PATIENCE: Duration = Duration::from_secs(20);

/// Data of the `dto` event.
#[derive(Deserialize)]
struct Dto {
    name: String,
}

/// Guard that refuses everything.
#[injectable]
pub struct Deny;

impl CanActivate for Deny {
    /// Refuses.
    async fn can_activate(&self, _ctx: &ExecutionContext) -> Result<bool> {
        Ok(false)
    }
}

/// The gateway in the syntax of the macro.
mod sugar {
    use super::*;

    /// Root module.
    #[module(imports = [WebSocketModule], controllers = [Chat], exports = [WsServer])]
    pub struct App;

    /// Gateway under test.
    pub struct Chat {
        server: Arc<WsServer>,
    }

    #[gateway]
    impl Chat {
        /// Takes the server, for broadcasting.
        fn new(server: Arc<WsServer>) -> Self {
            Self { server }
        }

        /// Greets the client with its id.
        #[handle_connection]
        async fn on_connect(&self, #[connected_socket] client: WsClient) -> Result<()> {
            client.emit("welcome", client.id()).await
        }

        /// Tells the others who has left.
        #[handle_disconnect]
        async fn on_leave(&self, #[connected_socket] client: WsClient) -> Result<()> {
            self.server.broadcast("left", client.id()).await
        }

        /// Returns `n + 1`.
        #[subscribe_message("events")]
        async fn events(&self, #[message_body("n")] n: i64) -> i64 {
            n + 1
        }

        /// Returns the field `id` of the data.
        #[subscribe_message("field")]
        fn field(&self, #[message_body("id")] id: Value) -> Value {
            id
        }

        /// Names the event of its reply.
        #[subscribe_message("dto")]
        async fn dto(&self, #[message_body] dto: Dto) -> WsResponse<String> {
            WsResponse::new("name", dto.name)
        }

        /// Returns the id of the client.
        #[subscribe_message("who")]
        async fn who(&self, #[connected_socket] client: WsClient) -> ClientId {
            client.id()
        }

        /// Reads a field through a pipe.
        #[subscribe_message("piped")]
        async fn piped(&self, #[custom(message_body_field("n").pipe(ParseIntPipe))] n: i64) -> i64 {
            n
        }

        /// Never runs.
        #[subscribe_message("deny")]
        #[use_guards(Deny)]
        async fn deny(&self) {}
    }
}

/// The gateway of `sugar` without the attributes that `#[gateway]` infers.
mod inferred {
    use super::*;

    /// Root module.
    #[module(imports = [WebSocketModule], controllers = [Chat], exports = [WsServer])]
    pub struct App;

    /// Gateway under test.
    pub struct Chat {
        server: Arc<WsServer>,
    }

    #[gateway]
    impl Chat {
        /// Takes the server, for broadcasting.
        fn new(server: Arc<WsServer>) -> Self {
            Self { server }
        }

        /// Greets the client with its id.
        #[handle_connection]
        async fn on_connect(&self, client: WsClient) -> Result<()> {
            client.emit("welcome", client.id()).await
        }

        /// Tells the others who has left.
        #[handle_disconnect]
        async fn on_leave(&self, client: WsClient) -> Result<()> {
            self.server.broadcast("left", client.id()).await
        }

        /// Returns `n + 1`.
        #[subscribe_message("events")]
        async fn events(&self, #[message_body("n")] n: i64) -> i64 {
            n + 1
        }

        /// Returns the field `id` of the data.
        #[subscribe_message("field")]
        fn field(&self, #[message_body("id")] id: Value) -> Value {
            id
        }

        /// Names the event of its reply.
        #[subscribe_message("dto")]
        async fn dto(&self, dto: Dto) -> WsResponse<String> {
            WsResponse::new("name", dto.name)
        }

        /// Returns the id of the client.
        #[subscribe_message("who")]
        async fn who(&self, client: WsClient) -> ClientId {
            client.id()
        }

        /// Reads a field through a pipe.
        #[subscribe_message("piped")]
        async fn piped(&self, #[custom(message_body_field("n").pipe(ParseIntPipe))] n: i64) -> i64 {
            n
        }

        /// Never runs.
        #[subscribe_message("deny")]
        #[use_guards(Deny)]
        async fn deny(&self) {}
    }
}

/// CT1-c, SF1-c: the gateway of `inferred` with a constructor and without `&self`.
mod constructor {
    use super::*;

    /// Root module.
    #[module(imports = [WebSocketModule], controllers = [Chat], exports = [WsServer])]
    pub struct App;

    /// Gateway under test.
    #[gateway]
    impl Chat {
        fn constructor(server: WsServer);

        /// Greets the client with its id.
        #[handle_connection]
        async fn on_connect(client: WsClient) -> Result<()> {
            client.emit("welcome", client.id()).await
        }

        /// Tells the others who has left.
        #[handle_disconnect]
        async fn on_leave(client: WsClient) -> Result<()> {
            self.tell("left", client.id()).await
        }

        /// Returns `n + 1`.
        #[subscribe_message("events")]
        async fn events(#[message_body("n")] n: i64) -> i64 {
            Self::next(n)
        }

        /// Returns the field `id` of the data.
        #[subscribe_message("field")]
        fn field(#[message_body("id")] id: Value) -> Value {
            id
        }

        /// Names the event of its reply.
        #[subscribe_message("dto")]
        async fn dto(dto: Dto) -> WsResponse<String> {
            WsResponse::new("name", dto.name)
        }

        /// Returns the id of the client.
        #[subscribe_message("who")]
        async fn who(client: WsClient) -> ClientId {
            client.id()
        }

        /// Reads a field through a pipe.
        #[subscribe_message("piped")]
        async fn piped(#[custom(message_body_field("n").pipe(ParseIntPipe))] n: i64) -> i64 {
            n
        }

        /// Never runs.
        #[subscribe_message("deny")]
        #[use_guards(Deny)]
        async fn deny() {}

        /// Helper that uses `self`.
        async fn tell(event: &str, id: ClientId) -> Result<()> {
            self.server.broadcast(event, id).await
        }

        /// Helper that does not.
        fn next(n: i64) -> i64 {
            n + 1
        }
    }
}

/// The same gateway in the form without macros.
mod manual {
    use super::*;
    use pravel::{Controller, ControllerBuilder, Injectable};
    use pravel_websockets::{
        connected_socket, message_body, on_connection, on_disconnect, subscribe_message,
    };

    /// Root module.
    #[module(imports = [WebSocketModule], controllers = [Chat], exports = [WsServer])]
    pub struct App;

    /// Gateway under test.
    pub struct Chat {
        server: Arc<WsServer>,
    }

    impl Injectable for Chat {
        type Dependencies = (Arc<WsServer>,);

        /// Takes the server, for broadcasting.
        async fn inject((server,): Self::Dependencies) -> Result<Self> {
            Ok(Self { server })
        }
    }

    impl Controller for Chat {
        type Injectables = (Arc<Deny>,);

        /// Declares the handlers.
        fn routes((deny,): Self::Injectables) -> ControllerBuilder<Self> {
            ControllerBuilder::new("")
                .route(
                    on_connection()
                        .params((connected_socket(),))
                        .handler(Self::on_connect),
                )
                .route(
                    on_disconnect()
                        .params((connected_socket(),))
                        .handler(Self::on_leave),
                )
                .route(
                    subscribe_message("events")
                        .params((message_body_field("n").to::<i64>(),))
                        .handler(Self::events),
                )
                .route(
                    subscribe_message("field")
                        .params((message_body_field("id").to::<Value>(),))
                        .handler(Self::field),
                )
                .route(
                    subscribe_message("dto")
                        .params((message_body().to::<Dto>(),))
                        .handler(Self::dto),
                )
                .route(
                    subscribe_message("who")
                        .params((connected_socket(),))
                        .handler(Self::who),
                )
                .route(
                    subscribe_message("piped")
                        .params((message_body_field("n").pipe(ParseIntPipe),))
                        .handler(Self::piped),
                )
                .route(
                    subscribe_message("deny")
                        .use_guards(deny)
                        .handler(Self::deny),
                )
        }
    }

    impl Chat {
        /// Greets the client with its id.
        async fn on_connect(self: Arc<Self>, client: WsClient) -> Result<()> {
            client.emit("welcome", client.id()).await
        }

        /// Tells the others who has left.
        async fn on_leave(self: Arc<Self>, client: WsClient) -> Result<()> {
            self.server.broadcast("left", client.id()).await
        }

        /// Returns `n + 1`.
        async fn events(self: Arc<Self>, n: i64) -> Result<i64> {
            Ok(n + 1)
        }

        /// Returns the field `id` of the data.
        async fn field(self: Arc<Self>, id: Value) -> Result<Value> {
            Ok(id)
        }

        /// Names the event of its reply.
        async fn dto(self: Arc<Self>, dto: Dto) -> Result<WsResponse<String>> {
            Ok(WsResponse::new("name", dto.name))
        }

        /// Returns the id of the client.
        async fn who(self: Arc<Self>, client: WsClient) -> Result<ClientId> {
            Ok(client.id())
        }

        /// Reads a field through a pipe.
        async fn piped(self: Arc<Self>, n: i64) -> Result<i64> {
            Ok(n)
        }

        /// Never runs.
        async fn deny(self: Arc<Self>) -> Result<()> {
            Ok(())
        }
    }
}

/// A client of the tests.
struct Client(WebSocketStream<MaybeTlsStream<TcpStream>>);

impl Client {
    /// Connects to the application, and returns the greeting too.
    async fn connect(address: SocketAddr) -> (Self, Value) {
        let socket = connect_async(format!("ws://{address}/ws")).await.unwrap().0;
        let mut client = Self(socket);
        let greeting = client.next().await;
        (client, greeting)
    }

    /// Returns the JSON of the next text frame.
    async fn next(&mut self) -> Value {
        loop {
            match timeout(PATIENCE, self.0.next()).await.unwrap() {
                Some(Ok(Frame::Text(text))) => return serde_json::from_str(text.as_str()).unwrap(),
                Some(Ok(Frame::Ping(_) | Frame::Pong(_))) => {}
                other => panic!("expected a text frame, got {other:?}"),
            }
        }
    }

    /// Sends an event and returns the next frame.
    async fn ask(&mut self, event: &str, data: Value) -> Value {
        let text = json!({ "event": event, "data": data }).to_string();
        self.0.send(Frame::text(text)).await.unwrap();
        self.next().await
    }
}

/// Runs the application on a free port, uses every handler, and returns the answers in order. Those with the id of a
/// client are checked here, because ids differ between runs.
async fn answers<M: Module + Export<WsServer>>() -> Vec<Value> {
    let mut app = Factory::create::<M>().await.unwrap();
    let server = app.get::<WsServer>();
    WsAdapter::new("/ws").attach(&mut app, server).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let stop = app.shutdown_handle();
    let done = tokio::spawn(app.listen(listener));

    let (mut client, greeting) = Client::connect(address).await;
    assert_eq!(greeting["event"], "welcome");
    let (mut other, other_greeting) = Client::connect(address).await;
    assert_ne!(greeting["data"], other_greeting["data"]);
    assert_eq!(client.ask("who", Value::Null).await, greeting["data"]);

    let mut answers = Vec::new();
    for (event, data) in [
        ("events", json!({ "n": 1 })),
        ("events", json!({ "n": "x" })),
        ("field", json!({ "id": "a" })),
        ("dto", json!({ "name": "Tom" })),
        ("dto", json!({})),
        ("piped", json!({ "n": "12" })),
        ("piped", json!({ "n": "x" })),
        ("deny", Value::Null),
    ] {
        answers.push(client.ask(event, data).await);
    }

    other.0.close(None).await.unwrap();
    let left = json!({ "event": "left", "data": other_greeting["data"] });
    assert_eq!(client.next().await, left);
    // The handler ran once: the next frame is an answer again.
    answers.push(client.ask("events", json!({ "n": 2 })).await);

    // The server waits for connections that do not answer its close frame.
    drop(client);
    drop(other);
    stop.shutdown();
    done.await.unwrap().unwrap();
    answers
}

/// WS9 for WS1-a, WS3 and WS5-a, a pipe and a guard, with and without attributes on the parameters.
#[tokio::test]
async fn ws9_sugar_equals_the_form_without_macros() {
    let sugar = answers::<sugar::App>().await;
    assert_eq!(sugar, answers::<manual::App>().await);
    // WS-I1 to WS-I3.
    assert_eq!(sugar, answers::<inferred::App>().await);
    // CT1-c, SF1-c.
    assert_eq!(sugar, answers::<constructor::App>().await);

    let errors = |index: usize| sugar.get(index).unwrap()["event"] == "exception";
    assert_eq!(sugar.len(), 9);
    assert_eq!(sugar.first(), Some(&json!(2)));
    assert!(errors(1) && errors(4) && errors(6) && errors(7));
    assert_eq!(sugar.get(2), Some(&json!("a")));
    let named = json!({ "event": "name", "data": "Tom" });
    assert_eq!(sugar.get(3), Some(&named));
    assert_eq!(sugar.get(5), Some(&json!(12)));
    assert_eq!(sugar.get(8), Some(&json!(3)));
}

/// EC1: a gateway without dependencies, whose class is declared nowhere else.
mod no_constructor {
    use super::*;

    /// Root module.
    #[module(imports = [WebSocketModule], controllers = [Echo])]
    pub struct App;

    #[gateway]
    impl Echo {
        /// Answers with the number.
        #[subscribe_message("echo")]
        async fn echo(n: i64) -> i64 {
            n
        }
    }
}

/// EC1: the gateway is created.
#[tokio::test]
async fn gateway_without_constructor() {
    let mut app = Factory::create::<no_constructor::App>().await.unwrap();
    app.init().await.unwrap();
    app.close().await.unwrap();
}

/// PV: a gateway with a source of its own and message data with rules.
mod named {
    use pravel::{ParamSource, Validate, custom_typed};

    use super::*;

    /// Root module.
    #[module(imports = [WebSocketModule], controllers = [Named], exports = [WsServer])]
    pub struct App;

    impl Validate for Dto {
        /// The name is not empty.
        fn validate(&self) -> Vec<String> {
            let broken = self.name.is_empty().then(|| "name is empty".to_owned());
            broken.into_iter().collect()
        }
    }

    /// Source that always gives the same user.
    fn current_user() -> impl ParamSource<Output = String> {
        custom_typed(|_| Ok("Ann".to_owned()))
    }

    #[gateway]
    impl Named {
        /// Names both.
        #[subscribe_message("greet")]
        async fn greet(#[current_user] user: String, dto: Dto) -> String {
            format!("{user} greets {}", dto.name)
        }
    }
}

/// PV-R1, PV-R7: the source is used, and the data is validated.
#[tokio::test]
async fn named_source_and_validated_data() {
    let mut app = Factory::create::<named::App>().await.unwrap();
    let server = app.get::<WsServer>();
    WsAdapter::new("/ws").attach(&mut app, server).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let stop = app.shutdown_handle();
    let done = tokio::spawn(app.listen(listener));

    let (stream, _) = connect_async(format!("ws://{address}/ws")).await.unwrap();
    let mut client = Client(stream);
    let answer = client.ask("greet", json!({ "name": "Tom" })).await;
    assert_eq!(answer, json!("Ann greets Tom"));
    let answer = client.ask("greet", json!({ "name": "" })).await;
    assert_eq!(answer["event"], "exception");
    assert!(answer.to_string().contains("400 Bad Request"), "{answer}");

    drop(client);
    stop.shutdown();
    done.await.unwrap().unwrap();
}
