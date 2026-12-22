//! Tests over real sockets on free ports, named after the scenarios of the design notes.
//!
//! Each test runs on its own thread with its own runtime, and the handlers run on that thread too, so the log and
//! the gate below belong to one test.

use std::{
    cell::{Cell, RefCell},
    io,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};

use futures_util::{SinkExt, StreamExt};
use pravel::{
    App, AppError, ArgumentMetadata, AxumAdapter, CallHandler, CanActivate, Controller,
    ControllerBuilder, ExecutionContext, Export, Factory, Handshake, Injectable, Interceptor,
    Module, ModuleBuilder, NotFoundException, PipeTransform, Reply, RequestProvider, RequestScoped,
    Result, RouteBuilder, ShutdownHandle, Value, request_scoped,
};
use serde::Deserialize;
use serde_json::json;
use tokio::{
    net::TcpStream,
    sync::{Notify, Semaphore},
    task::JoinHandle,
    time::timeout,
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{self, Message as Frame, client::IntoClientRequest},
};

use crate::{
    ClientId, WebSocketModule, WsAdapter, WsArgs, WsClient, WsException, WsResponse, WsSendError,
    WsServer, connected_socket, message_body, message_body_field, on_connection, on_disconnect,
    subscribe_message,
};

/// A number that must be positive, for the validation of a message body (PV-R7).
#[derive(Deserialize)]
struct Positive(i64);

impl pravel::Validate for Positive {
    /// Breaks the rule for a number that is not above zero.
    fn validate(&self) -> Vec<String> {
        if self.0 > 0 {
            Vec::new()
        } else {
            vec!["number must be positive".to_owned()]
        }
    }
}

/// Writes the expression that a macro writes around `message_body().to::<T>()` (PV-R7).
macro_rules! validating {
    ($source:expr) => {{
        #[allow(unused_imports)]
        use pravel::__private::{DetectValidate, SkipValidate, ValidateProbe};
        let source = $source;
        (&ValidateProbe::of(&source)).__pravel_validated(source)
    }};
}

/// How long a test waits for something that must happen, so that a bug fails the test instead of hanging it.
const PATIENCE: Duration = Duration::from_secs(20);

thread_local! {
    /// What happened in the current test.
    static LOG: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
    /// Wakes `wait_for` when the log grows.
    static GROWN: Arc<Notify> = Arc::new(Notify::new());
    /// Handlers that wait take a permit from it; a test adds permits to let them go.
    static GATE: Arc<Semaphore> = Arc::new(Semaphore::new(0));
    /// How many tickets of the current test were created.
    static TICKETS: Cell<u32> = const { Cell::new(0) };
    /// Makes the first disconnection hook of the current test fail.
    static FAILING_HOOK: Cell<bool> = const { Cell::new(false) };
}

/// Collects what is logged at warn or above on the thread of a test.
#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<u8>>>);

impl io::Write for Warnings {
    /// Appends the bytes.
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().write(bytes)
    }

    /// Does nothing: nothing is held back.
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Appends an event to the log of the current test.
fn record(event: impl Into<String>) {
    LOG.with_borrow_mut(|log| log.push(event.into()));
    GROWN.with(|grown| grown.notify_one());
}

/// Returns the events so far and clears the log.
fn take_log() -> Vec<String> {
    LOG.take()
}

/// Returns the events of [`Shakes`] so far and clears the whole log.
fn shakes() -> Vec<String> {
    let mut log = take_log();
    log.retain(|event| event.contains("handshake"));
    log
}

/// Waits until the log has the event.
async fn wait_for(event: &str) {
    let grown = GROWN.with(Arc::clone);
    let seen = async {
        while !LOG.with_borrow(|log| log.iter().any(|logged| logged == event)) {
            grown.notified().await;
        }
    };
    timeout(PATIENCE, seen).await.unwrap();
}

/// Lets `count` waiting handlers go.
fn release(count: usize) {
    GATE.with(|gate| gate.add_permits(count));
}

/// Guard, interceptor and pipe that record their level.
struct Rec(&'static str);

impl CanActivate for Rec {
    /// Records the level and the kind of context, and allows.
    async fn can_activate(&self, ctx: &ExecutionContext) -> Result<bool> {
        record(format!("guard {} {:?}", self.0, ctx.get_type()));
        Ok(true)
    }
}

impl Interceptor for Rec {
    /// Records the level and runs the rest.
    async fn intercept(&self, _ctx: &ExecutionContext, next: CallHandler<'_>) -> Result<Reply> {
        record(format!("interceptor {}", self.0));
        next.handle().await
    }
}

impl PipeTransform for Rec {
    type Output = Value;

    /// Records the level and passes the value on.
    async fn transform(&self, value: Value, _metadata: &ArgumentMetadata) -> Result<Value> {
        record(format!("pipe {}", self.0));
        Ok(value)
    }
}

/// Guard that refuses everything.
struct Deny;

impl CanActivate for Deny {
    /// Refuses.
    async fn can_activate(&self, _ctx: &ExecutionContext) -> Result<bool> {
        Ok(false)
    }
}

/// Guard that refuses a client whose handshake has the header `x-refuse`.
struct RefuseMarked;

impl CanActivate for RefuseMarked {
    /// Reads the handshake of the client.
    async fn can_activate(&self, ctx: &ExecutionContext) -> Result<bool> {
        let args = ctx.switch_to_custom::<WsArgs>()?;
        Ok(!args
            .get_client()
            .handshake()
            .headers
            .contains_key("x-refuse"))
    }
}

/// Guard that records what the `Handshake` of the host says, and allows.
struct Shakes;

impl CanActivate for Shakes {
    /// Records the path of the upgrade and whether the client has left.
    async fn can_activate(&self, ctx: &ExecutionContext) -> Result<bool> {
        let shake = ctx.extension::<Handshake>();
        record(match shake {
            Some(shake) => format!("handshake {} {}", shake.head().uri.path(), shake.has_left()),
            None => "no handshake".to_owned(),
        });
        Ok(true)
    }
}

/// A request-scoped value that counts how often it is created.
struct Ticket(u32);

impl RequestScoped for Ticket {
    type Dependencies = ();

    /// Takes the next number.
    async fn create((): (), _ctx: &ExecutionContext) -> Result<Self> {
        let number = TICKETS.get() + 1;
        TICKETS.set(number);
        Ok(Self(number))
    }
}

/// Data of the `dto` event.
#[derive(Deserialize)]
struct Dto {
    name: String,
}

/// Root module and gateway of the tests.
struct Chat {
    server: Arc<WsServer>,
    tickets: Arc<RequestProvider<Ticket>>,
}

impl Module for Chat {
    type Imports = (Arc<WebSocketModule>,);

    /// Takes the server and creates the provider of tickets.
    async fn create((sockets,): (Arc<WebSocketModule>,)) -> Result<Self> {
        let tickets = Arc::new(RequestProvider::inject(()).await?);
        Ok(Self {
            server: sockets.get(),
            tickets,
        })
    }

    /// Declares the gateway.
    fn configure(self: &Arc<Self>, module: &mut ModuleBuilder) {
        module.controller(self, (self.tickets.clone(),));
    }
}

impl Export<WsServer> for Chat {
    /// Exports the server, so that `main` can attach the adapter.
    fn export(&self) -> Arc<WsServer> {
        self.server.clone()
    }
}

impl Controller for Chat {
    type Injectables = (Arc<RequestProvider<Ticket>>,);

    /// Declares one handler per behaviour.
    fn routes((tickets,): Self::Injectables) -> ControllerBuilder<Self> {
        ControllerBuilder::new("")
            .use_guards(Rec("controller"))
            .use_interceptors(Rec("controller"))
            .use_pipes(Rec("controller"))
            .route(
                subscribe_message("events")
                    .params((message_body_field("n").to::<i64>(),))
                    .handler(Self::events),
            )
            .route(
                subscribe_message("positive")
                    .params((validating!(message_body().to::<Positive>()),))
                    .handler(Self::positive),
            )
            .route(subscribe_message("sum").handler(Self::sum))
            .route(subscribe_message("silent").handler(Self::silent))
            .route(subscribe_message("slow").handler(Self::slow))
            .route(subscribe_message("fast").handler(Self::fast))
            .route(
                subscribe_message("guarded")
                    .use_guards(Rec("method"))
                    .use_interceptors(Rec("method"))
                    .use_pipes(Rec("method"))
                    .params((message_body(),))
                    .handler(Self::guarded),
            )
            .route(
                subscribe_message("deny")
                    .use_guards(Deny)
                    .handler(Self::silent),
            )
            .route(subscribe_message("bad").handler(Self::bad))
            .route(subscribe_message("object").handler(Self::object))
            .route(subscribe_message("missing").handler(Self::missing))
            .route(subscribe_message("panic").handler(Self::panic))
            .route(
                subscribe_message("field")
                    .params((message_body_field("id"),))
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
                subscribe_message("scoped")
                    .params((request_scoped(tickets.clone()), request_scoped(tickets)))
                    .handler(Self::scoped),
            )
            .route(
                on_connection()
                    .use_guards(RefuseMarked)
                    .params((connected_socket(),))
                    .handler(Self::connected),
            )
            .route(on_disconnect().handler(Self::fails_if_asked))
            .route(
                on_disconnect()
                    .params((connected_socket(),))
                    .handler(Self::disconnected),
            )
    }
}

impl Chat {
    /// Returns `n + 1` (`WS1-a`).
    async fn events(self: Arc<Self>, n: i64) -> Result<i64> {
        Ok(n + 1)
    }

    /// Names the event of its reply (`WS1-b`).
    async fn sum(self: Arc<Self>) -> Result<WsResponse<i64>> {
        Ok(WsResponse::new("sum", 3))
    }

    /// Returns the number that passed validation.
    async fn positive(self: Arc<Self>, number: Positive) -> Result<i64> {
        Ok(number.0)
    }

    /// Sends nothing (`WS1-c`).
    async fn silent(self: Arc<Self>) -> Result<()> {
        Ok(())
    }

    /// Waits for the gate, then answers `slow`.
    async fn slow(self: Arc<Self>) -> Result<&'static str> {
        record("slow started");
        let gate = GATE.with(Arc::clone);
        gate.acquire().await?.forget();
        Ok("slow")
    }

    /// Answers `fast` at once.
    async fn fast(self: Arc<Self>) -> Result<&'static str> {
        Ok("fast")
    }

    /// Records that it ran, after the guards, interceptors and pipes of every level.
    async fn guarded(self: Arc<Self>, _data: Value) -> Result<()> {
        record("handler");
        Ok(())
    }

    /// Fails with a message.
    async fn bad(self: Arc<Self>) -> Result<()> {
        Err(WsException::new("bad").into())
    }

    /// Fails with a JSON object.
    async fn object(self: Arc<Self>) -> Result<()> {
        Err(WsException::new(json!({ "code": 7 })).into())
    }

    /// Fails with an HTTP exception, which a gateway does not show.
    async fn missing(self: Arc<Self>) -> Result<()> {
        Err(NotFoundException::new("secret").into())
    }

    /// Panics.
    async fn panic(self: Arc<Self>) -> Result<()> {
        panic!("a handler that panics");
    }

    /// Returns the field `id` of the data.
    async fn field(self: Arc<Self>, id: Value) -> Result<Value> {
        Ok(id)
    }

    /// Returns the name of the decoded data.
    async fn dto(self: Arc<Self>, dto: Dto) -> Result<String> {
        Ok(dto.name)
    }

    /// Returns the id of the client.
    async fn who(self: Arc<Self>, client: WsClient) -> Result<ClientId> {
        Ok(client.id())
    }

    /// Returns the number of the ticket, and whether both arguments are the same one.
    async fn scoped(self: Arc<Self>, a: Arc<Ticket>, b: Arc<Ticket>) -> Result<(u32, bool)> {
        Ok((a.0, Arc::ptr_eq(&a, &b)))
    }

    /// Greets the client with its id, which also tells the test that it is listed.
    async fn connected(self: Arc<Self>, client: WsClient) -> Result<()> {
        client.emit("welcome", client.id()).await
    }

    /// A disconnection hook that fails when the test asks for it.
    async fn fails_if_asked(self: Arc<Self>) -> Result<()> {
        if FAILING_HOOK.get() {
            return Err(WsException::new("the cleanup failed").into());
        }
        Ok(())
    }

    /// Records the departure.
    async fn disconnected(self: Arc<Self>, client: WsClient) -> Result<()> {
        record(format!("disconnect {}", client.id()));
        record("disconnected");
        Ok(())
    }
}

/// Module with two handlers for one event.
struct Twice;

impl Module for Twice {
    type Imports = ();

    /// Creates the module.
    async fn create((): ()) -> Result<Self> {
        Ok(Self)
    }

    /// Declares the gateway.
    fn configure(self: &Arc<Self>, module: &mut ModuleBuilder) {
        module.controller(self, ());
    }
}

impl Controller for Twice {
    type Injectables = ();

    /// Declares `same` twice.
    fn routes((): ()) -> ControllerBuilder<Self> {
        ControllerBuilder::new("")
            .route(subscribe_message("same").handler(Self::run))
            .route(subscribe_message("same").handler(Self::run))
    }
}

impl Twice {
    /// Does nothing.
    async fn run(self: Arc<Self>) -> Result<()> {
        Ok(())
    }
}

/// Module with an HTTP route at the path of the gateway.
struct Page;

impl Module for Page {
    type Imports = ();

    /// Creates the module.
    async fn create((): ()) -> Result<Self> {
        Ok(Self)
    }

    /// Declares the controller.
    fn configure(self: &Arc<Self>, module: &mut ModuleBuilder) {
        module.controller(self, ());
    }
}

impl Controller for Page {
    type Injectables = ();

    /// Declares `GET /ws`.
    fn routes((): ()) -> ControllerBuilder<Self> {
        ControllerBuilder::new("").route(RouteBuilder::get("ws").handler(Self::index))
    }
}

impl Page {
    /// Answers the page.
    async fn index(self: Arc<Self>) -> Result<&'static str> {
        Ok("page")
    }
}

/// A client of the tests.
type Client = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// An application that listens on a free port.
struct Running {
    address: SocketAddr,
    server: Arc<WsServer>,
    stop: ShutdownHandle,
    done: JoinHandle<Result<(), AppError>>,
}

/// Attaches the adapter at `/ws` to a new application and listens on a free port.
async fn start(adapter: WsAdapter) -> Running {
    start_with(adapter, |_| {}).await
}

/// Like `start`, after `configure` has changed the application.
async fn start_with(
    adapter: WsAdapter,
    configure: impl FnOnce(&mut App<Chat, AxumAdapter>),
) -> Running {
    let mut app = Factory::create::<Chat>().await.unwrap();
    let server = app.get::<WsServer>();
    adapter.attach(&mut app, server.clone()).unwrap();
    configure(&mut app);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let stop = app.shutdown_handle();
    let done = tokio::spawn(app.listen(listener));
    Running {
        address,
        server,
        stop,
        done,
    }
}

/// Connects a client and waits for the greeting of the connection handler, which carries its id.
async fn connect_with_id(address: SocketAddr) -> (Client, String) {
    let mut client = connect_async(format!("ws://{address}/ws")).await.unwrap().0;
    let welcome = next_json(&mut client).await;
    assert_eq!(welcome["event"], "welcome");
    let id = welcome["data"].as_str().unwrap().to_owned();
    (client, id)
}

/// Connects a client and waits for its greeting.
async fn connect(address: SocketAddr) -> Client {
    connect_with_id(address).await.0
}

/// Sends a text frame.
async fn send(client: &mut Client, text: &str) {
    client.send(Frame::text(text)).await.unwrap();
}

/// Sends an event.
async fn emit(client: &mut Client, event: &str, data: Value) {
    send(client, &json!({ "event": event, "data": data }).to_string()).await;
}

/// Returns the next frame that is not a ping or a pong, or `None` when the connection has ended.
async fn next_frame(client: &mut Client) -> Option<Frame> {
    loop {
        match timeout(PATIENCE, client.next()).await.unwrap() {
            Some(Ok(Frame::Ping(_) | Frame::Pong(_))) => {}
            Some(Ok(frame)) => return Some(frame),
            Some(Err(_)) | None => return None,
        }
    }
}

/// Returns the JSON of the next text frame.
async fn next_json(client: &mut Client) -> Value {
    match next_frame(client).await {
        Some(Frame::Text(text)) => serde_json::from_str(text.as_str()).unwrap(),
        other => panic!("expected a text frame, got {other:?}"),
    }
}

/// Returns the code of the next close frame.
async fn next_close_code(client: &mut Client) -> u16 {
    match next_frame(client).await {
        Some(Frame::Close(Some(frame))) => frame.code.into(),
        other => panic!("expected a close frame, got {other:?}"),
    }
}

/// Sends an event and returns the next frame as JSON.
async fn ask(client: &mut Client, event: &str, data: Value) -> Value {
    emit(client, event, data).await;
    next_json(client).await
}

/// Builds the answer a failed handler gets, with the cause the NestJS filter adds.
fn failure(message: &str, event: &str, data: Value) -> Value {
    let cause = json!({ "pattern": event, "data": data });
    json!({ "event": "exception", "data": { "status": "error", "message": message, "cause": cause } })
}

/// A value is sent as its JSON, and a response names its event.
#[tokio::test]
async fn ws1_a_and_b_replies() {
    let running = start(WsAdapter::new("/ws")).await;
    let mut client = connect(running.address).await;
    assert_eq!(
        ask(&mut client, "events", json!({ "n": 1 })).await,
        json!(2)
    );
    let sum = ask(&mut client, "sum", Value::Null).await;
    assert_eq!(sum, json!({ "event": "sum", "data": 3 }));
}

/// A handler that returns `()` sends nothing: the next frame answers the next message.
#[tokio::test]
async fn ws1_c_unit_sends_nothing() {
    let running = start(WsAdapter::new("/ws")).await;
    let mut client = connect(running.address).await;
    emit(&mut client, "silent", Value::Null).await;
    assert_eq!(
        ask(&mut client, "events", json!({ "n": 4 })).await,
        json!(5)
    );
}

/// Unknown events, text that is no event, and binary frames are ignored without closing the connection.
#[tokio::test]
async fn ws1_d_what_is_not_an_event_is_ignored() {
    let running = start(WsAdapter::new("/ws")).await;
    let mut client = connect(running.address).await;
    emit(&mut client, "nobody", Value::Null).await;
    for text in ["not json", r#"{"event":5}"#, r#"{"data":1}"#, "[1]", "null"] {
        send(&mut client, text).await;
    }
    client.send(Frame::binary(vec![1, 2, 3])).await.unwrap();
    assert_eq!(
        ask(&mut client, "events", json!({ "n": 0 })).await,
        json!(1)
    );
}

/// WS2-a: the three levels run in the order of the pipeline, in a context of type `Custom("ws")`.
#[tokio::test]
async fn ws2_a_levels_run_in_order() {
    let adapter = WsAdapter::new("/ws")
        .use_global_guards(Rec("global"))
        .use_global_interceptors(Rec("global"))
        .use_global_pipes(Rec("global"));
    let running = start(adapter).await;
    let mut client = connect(running.address).await;
    take_log();
    emit(&mut client, "guarded", json!(1)).await;
    wait_for("handler").await;
    let ws = r#"Custom("ws")"#;
    let expected = [
        format!("guard global {ws}"),
        format!("guard controller {ws}"),
        format!("guard method {ws}"),
        "interceptor global".to_owned(),
        "interceptor controller".to_owned(),
        "interceptor method".to_owned(),
        "pipe global".to_owned(),
        "pipe controller".to_owned(),
        "pipe method".to_owned(),
        "handler".to_owned(),
    ];
    assert_eq!(take_log(), expected);
}

/// WS2-b: a refused guard is a `WsException("Forbidden resource")`.
#[tokio::test]
async fn ws2_b_refused_guard() {
    let running = start(WsAdapter::new("/ws")).await;
    let mut client = connect(running.address).await;
    let answer = ask(&mut client, "deny", json!(1)).await;
    assert_eq!(answer, failure("Forbidden resource", "deny", json!(1)));
}

/// WS2-c: a `WsException` shows its content; any other error, a panic included, shows "Internal server error",
/// and the connection stays usable.
#[tokio::test]
async fn ws2_c_errors() {
    let running = start(WsAdapter::new("/ws")).await;
    let mut client = connect(running.address).await;
    assert_eq!(
        ask(&mut client, "bad", json!(2)).await,
        failure("bad", "bad", json!(2))
    );
    let object = ask(&mut client, "object", Value::Null).await;
    assert_eq!(
        object,
        json!({ "event": "exception", "data": { "code": 7 } })
    );
    let missing = ask(&mut client, "missing", Value::Null).await;
    assert_eq!(
        missing,
        failure("Internal server error", "missing", Value::Null)
    );
    let panic = ask(&mut client, "panic", Value::Null).await;
    assert_eq!(panic["data"]["message"], "Internal server error");
    assert_eq!(
        ask(&mut client, "events", json!({ "n": 9 })).await,
        json!(10)
    );
}

/// The cause can be left out of the `exception` event.
#[tokio::test]
async fn the_cause_can_be_left_out() {
    let running = start(WsAdapter::new("/ws").include_cause(false)).await;
    let mut client = connect(running.address).await;
    let answer = ask(&mut client, "bad", json!("private")).await;
    let data = json!({ "status": "error", "message": "bad" });
    assert_eq!(answer, json!({ "event": "exception", "data": data }));
}

/// WS2-d: the global components of the application apply to messages only with `inherit_app_config(true)`.
#[tokio::test]
async fn ws2_d_inherit_app_config() {
    for inherit in [true, false] {
        let adapter = WsAdapter::new("/ws").inherit_app_config(inherit);
        let running = start_with(adapter, |app| {
            app.use_global_guards(Rec("app"));
        })
        .await;
        let mut client = connect(running.address).await;
        take_log();
        assert_eq!(ask(&mut client, "fast", Value::Null).await, json!("fast"));
        let ran = take_log().contains(&r#"guard app Custom("ws")"#.to_owned());
        assert_eq!(ran, inherit);
    }
}

/// WS3: a field, a decoded body that does not fit, and the client.
#[tokio::test]
async fn ws3_arguments() {
    let running = start(WsAdapter::new("/ws")).await;
    let mut first = connect(running.address).await;
    let mut second = connect(running.address).await;
    assert_eq!(ask(&mut first, "field", json!({ "id": 7 })).await, json!(7));
    assert_eq!(
        ask(&mut first, "field", json!({ "id": "a" })).await,
        json!("a")
    );
    assert_eq!(
        ask(&mut first, "dto", json!({ "name": "x" })).await,
        json!("x")
    );
    let wrong = ask(&mut first, "dto", json!({ "other": 1 })).await;
    assert_eq!(wrong["event"], "exception");
    let message = wrong["data"]["message"].as_str().unwrap().to_owned();
    assert!(message.contains("name"), "{message}");
    let (first_id, second_id) = (
        ask(&mut first, "who", Value::Null).await,
        ask(&mut second, "who", Value::Null).await,
    );
    assert_ne!(first_id, second_id);
    assert_eq!(first_id.as_str().map(str::len), Some(32));
}

/// WS4: messages of a client run in arrival order, other clients are not held up, and a higher limit lets the fast
/// message pass the slow one.
#[tokio::test]
async fn ws4_messages_of_one_client_run_in_order() {
    let running = start(WsAdapter::new("/ws")).await;
    let mut first = connect(running.address).await;
    let mut second = connect(running.address).await;
    emit(&mut first, "slow", Value::Null).await;
    emit(&mut first, "fast", Value::Null).await;
    assert_eq!(ask(&mut second, "fast", Value::Null).await, json!("fast"));
    release(1);
    assert_eq!(next_json(&mut first).await, json!("slow"));
    assert_eq!(next_json(&mut first).await, json!("fast"));

    let running = start(WsAdapter::new("/ws").max_concurrent_messages(2)).await;
    let mut client = connect(running.address).await;
    emit(&mut client, "slow", Value::Null).await;
    assert_eq!(ask(&mut client, "fast", Value::Null).await, json!("fast"));
    release(1);
    assert_eq!(next_json(&mut client).await, json!("slow"));
}

/// WS5-a: the connection and disconnection handlers run once each, with the client.
#[tokio::test]
async fn ws5_a_hooks() {
    let running = start(WsAdapter::new("/ws")).await;
    let (mut client, id) = connect_with_id(running.address).await;
    take_log();
    client.close(None).await.unwrap();
    wait_for("disconnected").await;
    let log = take_log();
    let departures = log.iter().filter(|event| event.starts_with("disconnect "));
    assert_eq!(departures.count(), 1);
    assert!(log.contains(&format!("disconnect {id}")));
}

/// A disconnection hook that fails does not stop the ones after it, and the failure is logged at warn.
#[tokio::test]
async fn a_failing_disconnect_hook_does_not_stop_the_others() {
    let warnings = Warnings::default();
    let writer = warnings.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    let _log = tracing::subscriber::set_default(subscriber);
    FAILING_HOOK.set(true);
    let running = start(WsAdapter::new("/ws")).await;
    let mut client = connect(running.address).await;
    client.close(None).await.unwrap();
    wait_for("disconnected").await;
    let log = String::from_utf8(warnings.0.lock().unwrap().clone()).unwrap();
    assert!(
        log.contains("WARN") && log.contains("the cleanup failed"),
        "{log}"
    );
}

/// Guards of the connection hook and of a message see an open `Handshake`, those of the disconnection hook one that
/// has left (section 1.2 of the design notes).
#[tokio::test]
async fn guards_read_the_handshake_of_the_connection() {
    let adapter = WsAdapter::new("/ws").inherit_app_config(true);
    let running = start_with(adapter, |app| {
        app.use_global_guards(Shakes);
    })
    .await;
    let mut client = connect(running.address).await;
    assert_eq!(shakes(), ["handshake /ws false"]);
    assert_eq!(
        ask(&mut client, "events", json!({ "n": 1 })).await,
        json!(2)
    );
    assert_eq!(shakes(), ["handshake /ws false"]);
    client.close(None).await.unwrap();
    wait_for("disconnected").await;
    // The gateway has two disconnection hooks.
    assert_eq!(shakes(), ["handshake /ws true"; 2]);
}

/// WS5-b: a guard that refuses the connection handler closes the connection after the `exception` event.
#[tokio::test]
async fn ws5_b_refused_connection() {
    let running = start(WsAdapter::new("/ws")).await;
    let mut request = format!("ws://{}/ws", running.address)
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("x-refuse", tungstenite::http::HeaderValue::from_static("1"));
    let (mut client, _) = connect_async(request).await.unwrap();
    let exception = next_json(&mut client).await;
    assert_eq!(exception["data"]["message"], "Forbidden resource");
    assert_eq!(next_close_code(&mut client).await, 1008);
}

/// WS6: a broadcast reaches the clients that are there, and a client that has left is no error.
#[tokio::test]
async fn ws6_broadcast() {
    let running = start(WsAdapter::new("/ws")).await;
    let mut clients = vec![connect(running.address).await];
    clients.push(connect(running.address).await);
    let (mut gone, id) = connect_with_id(running.address).await;
    gone.close(None).await.unwrap();
    wait_for(&format!("disconnect {id}")).await;
    running
        .server
        .broadcast("news", json!({ "n": 1 }))
        .await
        .unwrap();
    for client in &mut clients {
        let news = next_json(client).await;
        assert_eq!(news, json!({ "event": "news", "data": { "n": 1 } }));
    }
}

/// WS7: shutdown lets a running handler finish, closes the sockets with 1001, and `listen` returns `Ok`.
#[tokio::test]
async fn ws7_shutdown() {
    let running = start(WsAdapter::new("/ws")).await;
    let mut client = connect(running.address).await;
    emit(&mut client, "slow", Value::Null).await;
    wait_for("slow started").await;
    running.stop.shutdown();
    release(1);
    assert_eq!(next_json(&mut client).await, json!("slow"));
    assert_eq!(next_close_code(&mut client).await, 1001);
    assert!(next_frame(&mut client).await.is_none());
    timeout(PATIENCE, running.done)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

/// The grace period ends a shutdown that a handler would hold up for ever.
#[tokio::test]
async fn shutdown_gives_up_after_the_grace_period() {
    let adapter = WsAdapter::new("/ws").grace_period(Some(Duration::from_millis(50)));
    let running = start(adapter).await;
    let mut client = connect(running.address).await;
    emit(&mut client, "slow", Value::Null).await;
    wait_for("slow started").await;
    running.stop.shutdown();
    assert!(next_frame(&mut client).await.is_none());
    timeout(PATIENCE, running.done)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

/// WS8: a request-scoped value is created once per message.
#[tokio::test]
async fn ws8_request_scope() {
    let running = start(WsAdapter::new("/ws")).await;
    let mut client = connect(running.address).await;
    assert_eq!(
        ask(&mut client, "scoped", Value::Null).await,
        json!([1, true])
    );
    assert_eq!(
        ask(&mut client, "scoped", Value::Null).await,
        json!([2, true])
    );
}

/// A message above the limit closes the connection with code 1009.
#[tokio::test]
async fn a_message_above_the_limit_is_refused() {
    let running = start(WsAdapter::new("/ws").max_payload(1024)).await;
    let mut client = connect(running.address).await;
    assert_eq!(
        ask(&mut client, "events", json!({ "n": 1 })).await,
        json!(2)
    );
    send(&mut client, &"x".repeat(2048)).await;
    assert_eq!(next_close_code(&mut client).await, 1009);
}

/// Opens a socket to `address` with the headers given, and tells whether the server served the handshake. Fails the
/// test when the refusal is anything but 403.
async fn handshake_served(address: SocketAddr, headers: &[(&str, &str)]) -> bool {
    let mut request = format!("ws://{address}/ws").into_client_request().unwrap();
    for (name, value) in headers {
        let name = tungstenite::http::HeaderName::from_bytes(name.as_bytes()).unwrap();
        let value = tungstenite::http::HeaderValue::from_str(value).unwrap();
        request.headers_mut().insert(name, value);
    }
    match connect_async(request).await {
        Ok(_) => true,
        Err(tungstenite::Error::Http(response)) => {
            assert_eq!(response.status(), 403, "{headers:?}");
            false
        }
        Err(error) => panic!("{error}"),
    }
}

/// Without a setting, only the origin of the server is served: its host and port, without regard to case; a client
/// that sends no `Origin` is served; `null`, other ports, other hosts, schemes that are not web ones and what cannot
/// be parsed are refused with 403.
#[tokio::test]
async fn the_own_origin_is_the_default() {
    let running = start(WsAdapter::new("/ws")).await;
    let own = format!("http://{}", running.address);
    let port = running.address.port();
    for (origin, served) in [
        (Some(own.clone()), true),
        (Some(own.to_uppercase()), true),
        (Some(format!("ws://{}", running.address)), true),
        (None, true),
        (Some("null".to_owned()), false),
        (Some(format!("http://127.0.0.1:{}", port + 1)), false),
        (Some(format!("http://localhost:{port}")), false),
        (Some("http://localhost:5173".to_owned()), false),
        (Some(format!("{own}/path")), false),
        (Some(format!("http://user@{}", running.address)), false),
        (Some(format!("http://127.0.0.1:{port}x")), false),
        (Some("http://".to_owned()), false),
        (Some("not an origin".to_owned()), false),
        (
            Some(format!("chrome-extension://{}", running.address)),
            false,
        ),
    ] {
        let headers: Vec<(&str, &str)> = origin.iter().map(|o| ("origin", o.as_str())).collect();
        assert_eq!(
            handshake_served(running.address, &headers).await,
            served,
            "{origin:?}"
        );
    }
}

/// The default port of the scheme counts as no port, on either side; another port does not match.
#[tokio::test]
async fn default_ports_count_as_absent() {
    let running = start(WsAdapter::new("/ws")).await;
    for (host, origin, served) in [
        ("example.com", "http://example.com:80", true),
        ("example.com:80", "http://EXAMPLE.com", true),
        ("example.com", "https://example.com:443", true),
        ("example.com:443", "wss://example.com", true),
        ("example.com", "https://example.com", true),
        ("example.com:3000", "http://example.com:3000", true),
        ("example.com", "http://example.com:3000", false),
        ("example.com:80", "https://example.com", false),
        ("example.com:3000", "http://example.com", false),
        ("[::1]:3000", "http://[::1]:3000", true),
        ("[::1]", "http://[::1]:80", true),
        ("example.com:", "http://example.com", false),
    ] {
        let headers = [("host", host), ("origin", origin)];
        assert_eq!(
            handshake_served(running.address, &headers).await,
            served,
            "{host} {origin}"
        );
    }
}

/// A host that `X-Forwarded-Host` names is not the host of the server: any client can send that header.
#[tokio::test]
async fn forwarded_host_is_not_trusted() {
    let running = start(WsAdapter::new("/ws")).await;
    let headers = [
        ("origin", "http://app.example"),
        ("x-forwarded-host", "app.example"),
        ("forwarded", "host=app.example"),
    ];
    assert!(!handshake_served(running.address, &headers).await);
}

/// A list of origins keeps its meaning: its entries are served without regard to case, the others are refused, and
/// so is the origin of the server unless it is in the list; a client without `Origin` is served.
#[tokio::test]
async fn origins_can_be_restricted() {
    let adapter =
        WsAdapter::new("/ws").allowed_origins(["https://app.example", "http://localhost:5173"]);
    let running = start(adapter).await;
    let own = format!("http://{}", running.address);
    for (origin, served) in [
        (Some("https://app.example"), true),
        (Some("HTTPS://APP.EXAMPLE"), true),
        (Some("http://localhost:5173"), true),
        (Some("https://evil.example"), false),
        (Some("null"), false),
        (Some(own.as_str()), false),
        (None, true),
    ] {
        let headers: Vec<(&str, &str)> = origin.iter().map(|o| ("origin", *o)).collect();
        assert_eq!(
            handshake_served(running.address, &headers).await,
            served,
            "{origin:?}"
        );
    }
}

/// An entry of the list that could never match makes `attach` fail, and says which one; `null` and the schemes of
/// native shells are valid entries.
#[tokio::test]
async fn an_origin_entry_with_a_path_fails_at_attach() {
    for (entry, valid) in [
        ("https://app.example/", false),
        ("https://app.example/app", false),
        ("https://*.example", false),
        ("app.example", false),
        ("https://app.example", true),
        ("null", true),
        ("capacitor://localhost", true),
    ] {
        let mut app = Factory::create::<Chat>().await.unwrap();
        let server = app.get::<WsServer>();
        let result = WsAdapter::new("/ws")
            .allowed_origins([entry])
            .attach(&mut app, server);
        assert_eq!(result.is_ok(), valid, "{entry}");
        if let Err(error) = result {
            assert!(error.to_string().contains(entry), "{error}");
        }
    }
}

/// Certificate chain of the fixture of the HTTPS tests of `pravel-platform-axum`, for `localhost`. For tests only.
const CERT: &[u8] = include_bytes!("../tests/fixtures/localhost-cert.pem");

/// Private key of the fixture.
const KEY: &[u8] = include_bytes!("../tests/fixtures/localhost-key.pem");

/// Opens a `wss://localhost` socket to `address` that trusts the fixture, with the `Origin` given, and tells
/// whether the handshake was served. Fails the test when the refusal is anything but 403.
async fn secure_handshake_served(address: SocketAddr, origin: &str) -> bool {
    use tokio_rustls::{
        TlsConnector,
        rustls::{
            ClientConfig, RootCertStore,
            pki_types::{CertificateDer, ServerName, pem::PemObject},
        },
    };
    let mut roots = RootCertStore::empty();
    for certificate in CertificateDer::pem_slice_iter(CERT) {
        roots.add(certificate.unwrap()).unwrap();
    }
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    let tcp = TcpStream::connect(address).await.unwrap();
    let name = ServerName::try_from("localhost").unwrap();
    let stream = TlsConnector::from(Arc::new(config))
        .connect(name, tcp)
        .await
        .unwrap();
    let url = format!("wss://localhost:{}/ws", address.port());
    let mut request = url.into_client_request().unwrap();
    request
        .headers_mut()
        .insert("origin", origin.parse().unwrap());
    match tokio_tungstenite::client_async(request, stream).await {
        Ok(_) => true,
        Err(tungstenite::Error::Http(response)) => {
            assert_eq!(response.status(), 403, "{origin}");
            false
        }
        Err(error) => panic!("{error}"),
    }
}

/// An application that serves HTTPS itself has the gateway served over `wss`, and its own origin is the https one:
/// the page of the same host over plain http is refused.
#[tokio::test]
async fn a_gateway_over_https_accepts_only_secure_origins() {
    let running = start_with(WsAdapter::new("/ws"), |app| {
        app.set_https_options(pravel::HttpsOptions::from_pem(CERT, KEY));
    })
    .await;
    let port = running.address.port();
    for (origin, served) in [
        (format!("https://localhost:{port}"), true),
        (format!("wss://localhost:{port}"), true),
        (format!("http://localhost:{port}"), false),
        (format!("ws://localhost:{port}"), false),
        (format!("https://localhost:{}", port + 1), false),
    ] {
        assert_eq!(
            secure_handshake_served(running.address, &origin).await,
            served,
            "{origin}"
        );
    }
}

/// `allow_any_origin` switches the check off, and a later list switches it on again.
#[tokio::test]
async fn any_origin_can_be_allowed() {
    let running = start(WsAdapter::new("/ws").allow_any_origin()).await;
    for origin in ["https://evil.example", "null", "not an origin"] {
        assert!(
            handshake_served(running.address, &[("origin", origin)]).await,
            "{origin}"
        );
    }
    let adapter = WsAdapter::new("/ws")
        .allow_any_origin()
        .allowed_origins(["https://app.example"]);
    let running = start(adapter).await;
    assert!(!handshake_served(running.address, &[("origin", "https://evil.example")]).await);
}

/// `verify_client` runs after the origin check: it cannot let an origin through that the check refused, and it can
/// refuse the origin that passed.
#[tokio::test]
async fn verify_client_runs_after_the_origin_check() {
    let adapter = WsAdapter::new("/ws").verify_client(|handshake| handshake.uri.query().is_some());
    let running = start(adapter).await;
    let own = format!("http://{}", running.address);
    let url = |query: &str| format!("ws://{}/ws{query}", running.address);
    for (query, origin, served) in [
        ("?token=1", own.as_str(), true),
        ("", own.as_str(), false),
        ("?token=1", "https://evil.example", false),
    ] {
        let mut request = url(query).into_client_request().unwrap();
        request
            .headers_mut()
            .insert("origin", origin.parse().unwrap());
        assert_eq!(
            connect_async(request).await.is_ok(),
            served,
            "{query} {origin}"
        );
    }
}

/// A verification function can refuse a handshake.
#[tokio::test]
async fn verify_client_can_refuse() {
    let adapter = WsAdapter::new("/ws").verify_client(|handshake| handshake.uri.query().is_some());
    let running = start(adapter).await;
    let refused = connect_async(format!("ws://{}/ws", running.address)).await;
    assert!(matches!(refused, Err(tungstenite::Error::Http(_))));
    let served = connect_async(format!("ws://{}/ws?token=1", running.address)).await;
    assert!(served.is_ok());
}

/// A client that sends nothing, not even answers to pings, is dropped by the heartbeat.
#[tokio::test]
async fn the_heartbeat_drops_a_silent_client() {
    let adapter = WsAdapter::new("/ws").heartbeat(Some(Duration::from_millis(20)));
    let running = start(adapter).await;
    // Not read from, so that the library of the client does not answer the pings.
    let _silent = connect_async(format!("ws://{}/ws", running.address))
        .await
        .unwrap();
    wait_for("disconnected").await;
}

/// A client with more bytes waiting than the limit is refused the frame, and disconnected.
#[tokio::test]
async fn a_slow_client_is_disconnected() {
    let (head, _) = axum::http::Request::new(()).into_parts();
    let (client, _outbox, _queued) = {
        let server = WsServer::new();
        WsClient::new(server.next_id(), head, 200, server.registry.clone(), None)
    };
    client.release(std::collections::HashSet::new(), None);
    assert!(client.emit("small", 1).await.is_ok());
    let error = client.emit("large", "x".repeat(300)).await.unwrap_err();
    assert_eq!(
        error.downcast_ref::<WsSendError>(),
        Some(&WsSendError::QueueFull)
    );
    timeout(PATIENCE, client.aborted()).await.unwrap();
}

/// A client whose connection is gone cannot be sent to.
#[tokio::test]
async fn a_gone_client_is_an_error() {
    let (head, _) = axum::http::Request::new(()).into_parts();
    let (client, outbox, _queued) = {
        let server = WsServer::new();
        WsClient::new(server.next_id(), head, 200, server.registry.clone(), None)
    };
    client.release(std::collections::HashSet::new(), None);
    drop(outbox);
    let error = client.emit("late", 1).await.unwrap_err();
    assert_eq!(
        error.downcast_ref::<WsSendError>(),
        Some(&WsSendError::ClientGone)
    );
}

/// Two handlers for one event fail `init`, and an adapter attaches once, before `init`, at a plain path.
#[tokio::test]
async fn invalid_setups_are_refused() {
    let mut app = Factory::create::<Twice>().await.unwrap();
    WsAdapter::new("/ws")
        .attach(&mut app, Arc::new(WsServer::new()))
        .unwrap();
    let error = app.init().await.unwrap_err();
    assert!(matches!(error, AppError::InvalidHandler { .. }), "{error}");

    let mut app = Factory::create::<Chat>().await.unwrap();
    let server = app.get::<WsServer>();
    let attach = WsAdapter::new("ws").attach(&mut app, server.clone());
    assert!(matches!(attach, Err(AppError::InvalidRoute { .. })));
    WsAdapter::new("/ws")
        .attach(&mut app, server.clone())
        .unwrap();
    let again = WsAdapter::new("/other").attach(&mut app, server.clone());
    assert!(matches!(again, Err(AppError::Internal(_))));
    app.init().await.unwrap();
    let late = WsAdapter::new("/late").attach(&mut app, Arc::new(WsServer::new()));
    assert!(matches!(late, Err(AppError::Internal(_))));
}

/// A route of the application at the path of a gateway, and a second gateway on one path, are errors at `init`.
#[tokio::test]
async fn a_path_that_is_taken_is_an_error_at_init() {
    let mut app = Factory::create::<Page>().await.unwrap();
    WsAdapter::new("/ws")
        .attach(&mut app, Arc::new(WsServer::new()))
        .unwrap();
    let error = app.init().await.unwrap_err();
    assert!(
        matches!(&error, AppError::InvalidRoute { path, .. } if path == "/ws"),
        "{error}"
    );

    let mut app = Factory::create::<Chat>().await.unwrap();
    let server = app.get::<WsServer>();
    WsAdapter::new("/ws").attach(&mut app, server).unwrap();
    WsAdapter::new("/ws")
        .attach(&mut app, Arc::new(WsServer::new()))
        .unwrap();
    let error = app.init().await.unwrap_err();
    assert!(
        matches!(&error, AppError::InvalidRoute { path, .. } if path == "/ws"),
        "{error}"
    );

    // Another path of the same application is fine.
    let mut app = Factory::create::<Page>().await.unwrap();
    WsAdapter::new("/sockets")
        .attach(&mut app, Arc::new(WsServer::new()))
        .unwrap();
    app.init().await.unwrap();
}

/// The global prefix does not apply to a gateway, as with `@nestjs/platform-ws`.
#[tokio::test]
async fn the_global_prefix_does_not_apply_to_a_gateway() {
    let running = start_with(WsAdapter::new("/ws"), |app| {
        app.set_global_prefix("api");
    })
    .await;
    let mut client = connect(running.address).await;
    assert_eq!(
        ask(&mut client, "events", json!({ "n": 1 })).await,
        json!(2)
    );
    let prefixed = connect_async(format!("ws://{}/api/ws", running.address)).await;
    assert!(prefixed.is_err());
}

/// Without `grace_period`, the shutdown timeout of the application is the grace period.
#[tokio::test]
async fn the_grace_period_follows_the_shutdown_timeout_of_the_application() {
    let running = start_with(WsAdapter::new("/ws"), |app| {
        app.set_shutdown_timeout(Some(Duration::from_millis(100)));
    })
    .await;
    let mut client = connect(running.address).await;
    emit(&mut client, "slow", Value::Null).await;
    wait_for("slow started").await;
    let began = std::time::Instant::now();
    running.stop.shutdown();
    assert!(next_frame(&mut client).await.is_none());
    assert!(
        began.elapsed() < Duration::from_secs(5),
        "{:?}",
        began.elapsed()
    );
}

/// PV-R7 for gateways: a message body that breaks a rule of its type answers with an `exception` event for a 400; a
/// valid one reaches the handler.
#[tokio::test]
async fn a_message_body_is_validated_by_its_type() {
    let running = start(WsAdapter::new("/ws")).await;
    let mut client = connect(running.address).await;
    assert_eq!(ask(&mut client, "positive", json!(4)).await, json!(4));
    let answer = ask(&mut client, "positive", json!(-1)).await;
    assert_eq!(answer["event"], "exception", "{answer}");
    // The gateway filter shows an `HttpException` by its status, as it does for any other.
    assert_eq!(
        answer["data"]["message"], "HTTP exception 400 Bad Request",
        "{answer}"
    );
    let answer = ask(&mut client, "positive", json!("x")).await;
    assert_eq!(answer["event"], "exception", "{answer}");
}
