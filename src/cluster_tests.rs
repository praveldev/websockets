//! Tests of rooms, the broker and recovery (`WM` of the design notes, section 9.7 of the spec), over real
//! sockets. Two applications of one process, each on its own free port, are two nodes: they share a [`MemoryBroker`]
//! and a [`MemorySessionStore`], which are clones of one value.

use std::{
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use axum::body::Bytes;
use futures_util::{SinkExt, StreamExt, stream::BoxStream};
use pravel::{
    AppError, BoxFuture, CanActivate, Controller, ControllerBuilder, ExecutionContext, Export,
    Factory, Module, ModuleBuilder, Result, ShutdownHandle,
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::{net::TcpStream, task::JoinHandle, time::timeout};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{
        self, Message as Frame,
        client::IntoClientRequest,
        http::{HeaderName, HeaderValue},
    },
};

use crate::{
    ClientId, MemoryBroker, MemorySessionStore, Offset, Recovery, Refreshed, Replay, SessionKey,
    WebSocketModule, WsAdapter, WsArgs, WsBroker, WsBrokerError, WsClient, WsResponse, WsSendError,
    WsServer, WsSessionStore, WsStoreError,
    broker::{Link, encode_entry},
    connected_socket, message_body, on_connection, on_disconnect,
    recovery::{Missed, Runtime},
    rooms::Audience,
    subscribe_message,
};

/// How long a test waits for something that must happen.
const PATIENCE: Duration = Duration::from_secs(20);

/// Data of the `say` event.
#[derive(Deserialize)]
struct Say {
    room: String,
    text: String,
}

/// Guard that refuses a handshake with the header `x-refuse`.
struct Refuse;

impl CanActivate for Refuse {
    /// Reads the handshake of the client.
    async fn can_activate(&self, ctx: &ExecutionContext) -> Result<bool> {
        let args = ctx.switch_to_custom::<WsArgs>()?;
        let headers = &args.get_client().handshake().headers;
        if headers.contains_key("x-slow") {
            tokio::time::sleep(Duration::from_millis(300)).await;
            return Ok(false);
        }
        Ok(!headers.contains_key("x-refuse"))
    }
}

thread_local! {
    /// How many `work` messages the current test handled.
    static WORKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// For each disconnect hook the current test ran, whether the connection had been replaced.
    static GONE: std::cell::RefCell<Vec<bool>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Root module and gateway of the tests: it joins the rooms named by `x-room` and takes the identity `x-user`.
struct Hub {
    server: Arc<WsServer>,
}

impl Module for Hub {
    type Imports = (Arc<WebSocketModule>,);

    /// Takes the server.
    async fn create((sockets,): (Arc<WebSocketModule>,)) -> Result<Self> {
        Ok(Self {
            server: sockets.get(),
        })
    }

    /// Declares the gateway.
    fn configure(self: &Arc<Self>, module: &mut ModuleBuilder) {
        module.controller(self, ());
    }
}

impl Export<WsServer> for Hub {
    /// Exports the server, so that `main` can attach the adapter.
    fn export(&self) -> Arc<WsServer> {
        self.server.clone()
    }
}

impl Controller for Hub {
    type Injectables = ();

    /// Declares the handlers.
    fn routes((): ()) -> ControllerBuilder<Self> {
        ControllerBuilder::new("")
            .route(
                on_connection()
                    .use_guards(Refuse)
                    .params((connected_socket(),))
                    .handler(Self::connected),
            )
            .route(
                on_disconnect()
                    .params((connected_socket(),))
                    .handler(Self::gone),
            )
            .route(
                subscribe_message("join")
                    .params((connected_socket(), message_body().to::<String>()))
                    .handler(Self::join),
            )
            .route(
                subscribe_message("leave")
                    .params((connected_socket(), message_body().to::<String>()))
                    .handler(Self::leave),
            )
            .route(
                subscribe_message("ident")
                    .params((connected_socket(), message_body().to::<String>()))
                    .handler(Self::ident),
            )
            .route(
                subscribe_message("say")
                    .params((connected_socket(), message_body().to::<Say>()))
                    .handler(Self::say),
            )
            .route(
                subscribe_message("kick")
                    .params((connected_socket(),))
                    .handler(Self::kick),
            )
            .route(subscribe_message("work").handler(Self::work))
            .route(
                subscribe_message("me")
                    .params((connected_socket(),))
                    .handler(Self::me),
            )
    }
}

impl Hub {
    /// Joins the rooms of `x-room` (separated by commas) and takes the identity of `x-user`.
    async fn connected(self: Arc<Self>, client: WsClient) -> Result<()> {
        let headers = &client.handshake().headers;
        let text = |name: &str| headers.get(name).and_then(|value| value.to_str().ok());
        if let Some(rooms) = text("x-room") {
            rooms.split(',').for_each(|room| client.join(room));
        }
        if let Some(rooms) = text("x-leave") {
            for room in rooms.split(',') {
                client.leave(room).await?;
            }
        }
        if let Some(rooms) = text("x-rejoin") {
            rooms.split(',').for_each(|room| client.join(room));
        }
        if let Some(user) = text("x-user") {
            client.set_identity(user).await?;
        }
        if text("x-early").is_some() {
            client.emit("early", 1).await?;
        }
        if text("x-hold").is_some() {
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        Ok(())
    }

    /// Notes whether the connection was replaced, and tells the room `lobby` when the handshake asks for it.
    async fn gone(self: Arc<Self>, client: WsClient) -> Result<()> {
        GONE.with_borrow_mut(|gone| gone.push(client.is_replaced()));
        if client.handshake().headers.contains_key("x-announce") {
            self.server.to("lobby").emit("left", 1).await?;
        }
        Ok(())
    }

    /// Joins a room.
    async fn join(self: Arc<Self>, client: WsClient, room: String) -> Result<&'static str> {
        client.join(room);
        Ok("joined")
    }

    /// Leaves a room, which is written to the session before the reply.
    async fn leave(self: Arc<Self>, client: WsClient, room: String) -> Result<&'static str> {
        match client.leave(&room).await {
            Ok(()) => Ok("left"),
            Err(error) if error.is_superseded() => Ok("superseded"),
            Err(error) => Err(error.into()),
        }
    }

    /// Sets the identity.
    async fn ident(self: Arc<Self>, client: WsClient, name: String) -> Result<&'static str> {
        client.set_identity(name).await?;
        Ok("identified")
    }

    /// Sends to a room, except to the sender.
    async fn say(self: Arc<Self>, client: WsClient, say: Say) -> Result<&'static str> {
        let emission = self.server.to(say.room).except_client(client.id());
        emission.emit("said", say.text).await?;
        Ok("sent")
    }

    /// Closes the connection from the server side.
    async fn kick(self: Arc<Self>, client: WsClient) -> Result<()> {
        client.close().await;
        Ok(())
    }

    /// Counts a message.
    async fn work(self: Arc<Self>) -> Result<()> {
        WORKS.set(WORKS.get() + 1);
        Ok(())
    }

    /// Tells what the server knows about the client.
    async fn me(self: Arc<Self>, client: WsClient) -> Result<WsResponse<Value>> {
        let mut rooms: Vec<String> = client.rooms().iter().map(ToString::to_string).collect();
        rooms.sort();
        let me = json!({
            "id": client.id(),
            "recovered": client.recovered(),
            "rooms": rooms,
            "identity": client.identity().as_deref(),
        });
        Ok(WsResponse::new("me", me))
    }
}

/// Headers of a handshake.
type Headers<'a> = &'a [(&'a str, &'a str)];

/// A client of the tests.
type Client = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// A node: an application on a free port.
struct Node {
    address: SocketAddr,
    server: Arc<WsServer>,
    stop: ShutdownHandle,
    done: JoinHandle<Result<(), AppError>>,
}

/// Starts a node with the broker and the recovery given, on a free port.
async fn node(broker: Option<MemoryBroker>, recovery: Option<Recovery>) -> Node {
    node_with(
        broker.map(|broker| WsAdapter::new("/ws").broker(broker)),
        recovery,
    )
    .await
}

/// Starts a node with an adapter that has its broker already, and the recovery given.
async fn node_with(adapter: Option<WsAdapter>, recovery: Option<Recovery>) -> Node {
    let mut app = Factory::create::<Hub>().await.unwrap();
    let server = app.get::<WsServer>();
    let mut adapter = adapter.unwrap_or_else(|| WsAdapter::new("/ws"));
    if let Some(recovery) = recovery {
        adapter = adapter.recovery(recovery);
    }
    adapter.attach(&mut app, server.clone()).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let stop = app.shutdown_handle();
    let done = tokio::spawn(app.listen(listener));
    Node {
        address,
        server,
        stop,
        done,
    }
}

/// Connects a client with the headers given, without a hello.
async fn open(address: SocketAddr, headers: &[(&str, &str)]) -> Client {
    let mut request = format!("ws://{address}/ws").into_client_request().unwrap();
    for (name, value) in headers {
        let name = HeaderName::from_bytes(name.as_bytes()).unwrap();
        request
            .headers_mut()
            .insert(name, HeaderValue::from_str(value).unwrap());
    }
    connect_async(request).await.unwrap().0
}

/// Sends an event.
async fn emit(client: &mut Client, event: &str, data: Value) {
    let text = json!({ "event": event, "data": data }).to_string();
    client.send(Frame::text(text)).await.unwrap();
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

/// Sends the hello of recovery.
async fn hello(client: &mut Client, token: Option<&str>, offset: Option<&str>) {
    emit(
        client,
        "pravel:recover",
        json!({ "token": token, "offset": offset }),
    )
    .await;
}

/// Connects with recovery on: sends the hello and returns the client with the data of its `pravel:session`.
async fn join_session(
    address: SocketAddr,
    headers: &[(&str, &str)],
    token: Option<&str>,
    offset: Option<&str>,
) -> (Client, Value) {
    let mut client = open(address, headers).await;
    hello(&mut client, token, offset).await;
    let frame = next_json(&mut client).await;
    assert_eq!(frame["event"], "pravel:session");
    (client, frame["data"].clone())
}

/// Returns the token of a session as text.
fn token_of(session: &Value) -> String {
    session["token"].as_str().unwrap().to_owned()
}

/// Returns the client `n` of the node, which has `who` joined when the test needs to know it is listed.
async fn listed(server: &WsServer, count: usize) {
    timeout(PATIENCE, async {
        while server.clients().len() != count {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

/// Broadcasts from `node` and reads each client up to the broadcast: whatever was emitted before it from that node has
/// reached the clients already, because a broker keeps the order of a publisher, so a client that sees anything
/// else first was sent something it must not have had.
async fn settle(node: &Node, clients: &mut [&mut Client]) {
    node.server.broadcast("barrier", 0).await.unwrap();
    for client in clients {
        let frame = next_json(client).await;
        assert_eq!(
            frame["event"], "barrier",
            "a frame came before the barrier: {frame}"
        );
    }
}

/// Makes sure the hooks of a connection have run, which they do before its first message.
async fn ready(client: &mut Client) {
    ask(client, "me", Value::Null).await;
}

/// WM1-a and WM1-b: a broadcast reaches the clients of both nodes with a broker, and only those of the node
/// without one.
#[tokio::test]
async fn wm1_a_broadcast_reaches_both_nodes() {
    let broker = MemoryBroker::new();
    let (a, b) = (
        node(Some(broker.clone()), None).await,
        node(Some(broker), None).await,
    );
    let mut one = open(a.address, &[]).await;
    let mut two = open(b.address, &[]).await;
    listed(&a.server, 1).await;
    listed(&b.server, 1).await;
    a.server.broadcast("news", "x").await.unwrap();
    assert_eq!(
        next_json(&mut one).await,
        json!({ "event": "news", "data": "x" })
    );
    assert_eq!(
        next_json(&mut two).await,
        json!({ "event": "news", "data": "x" })
    );
    // A client receives it once: the next frame is the barrier.
    settle(&a, &mut [&mut one, &mut two]).await;
}

/// WM1-b: without a broker only the local client receives it.
#[tokio::test]
async fn wm1_b_without_a_broker_only_local() {
    let (a, b) = (node(None, None).await, node(None, None).await);
    let mut one = open(a.address, &[]).await;
    let mut two = open(b.address, &[]).await;
    listed(&a.server, 1).await;
    listed(&b.server, 1).await;
    a.server.broadcast("news", 1).await.unwrap();
    assert_eq!(next_json(&mut one).await["event"], "news");
    b.server.broadcast("barrier", 0).await.unwrap();
    assert_eq!(next_json(&mut two).await["event"], "barrier");
}

/// WM1-c: `local()` does not reach the other node.
#[tokio::test]
async fn wm1_c_local_stays_local() {
    let broker = MemoryBroker::new();
    let (a, b) = (
        node(Some(broker.clone()), None).await,
        node(Some(broker), None).await,
    );
    let mut one = open(a.address, &[]).await;
    let mut two = open(b.address, &[]).await;
    listed(&a.server, 1).await;
    listed(&b.server, 1).await;
    a.server.emitter().local().emit("private", 1).await.unwrap();
    a.server.broadcast("barrier", 0).await.unwrap();
    assert_eq!(next_json(&mut one).await["event"], "private");
    assert_eq!(next_json(&mut one).await["event"], "barrier");
    assert_eq!(next_json(&mut two).await["event"], "barrier");
}

/// WM2-a, WM2-b, WM2-c and WM2-d: rooms, identities and exceptions resolve on every node, each client once.
#[tokio::test]
async fn wm2_rooms_identities_and_exceptions() {
    let broker = MemoryBroker::new();
    let (a, b) = (
        node(Some(broker.clone()), None).await,
        node(Some(broker), None).await,
    );
    let mut sender = open(a.address, &[("x-room", "r"), ("x-user", "u1")]).await;
    let mut in_r = open(b.address, &[("x-room", "r,s"), ("x-user", "u1")]).await;
    let mut in_r_only = open(b.address, &[("x-room", "r")]).await;
    let mut outside = open(b.address, &[]).await;
    listed(&a.server, 1).await;
    listed(&b.server, 3).await;
    for client in [&mut in_r, &mut in_r_only] {
        ready(client).await;
    }
    let sender_id = sender_id_of(&mut sender).await;
    let other_id = sender_id_of(&mut outside).await;

    // WM2-a and WM2-b: a client in two named rooms receives the event once.
    a.server.to("r").to("s").emit("room", 1).await.unwrap();
    for client in [&mut sender, &mut in_r, &mut in_r_only] {
        assert_eq!(next_json(client).await["event"], "room");
    }
    // WM2-c: except a room, and except the sender.
    a.server.to("r").except("s").emit("minus", 2).await.unwrap();
    a.server
        .to("r")
        .except_client(sender_id)
        .emit("others", 3)
        .await
        .unwrap();
    assert_eq!(next_json(&mut in_r_only).await["event"], "minus");
    assert_eq!(next_json(&mut sender).await["event"], "minus");
    for client in [&mut in_r, &mut in_r_only] {
        assert_eq!(next_json(client).await["event"], "others");
    }
    // WM2-d: one client by id on another node, and every socket of an identity on both nodes.
    a.server
        .to_client(other_id)
        .emit("direct", 4)
        .await
        .unwrap();
    a.server.to_identity("u1").emit("user", 5).await.unwrap();
    assert_eq!(next_json(&mut outside).await["event"], "direct");
    for client in [&mut sender, &mut in_r] {
        assert_eq!(next_json(client).await["event"], "user");
    }
    settle(
        &a,
        &mut [&mut outside, &mut in_r_only, &mut sender, &mut in_r],
    )
    .await;
}

/// Returns the id of the client behind a socket.
async fn sender_id_of(client: &mut Client) -> ClientId {
    let me = ask(client, "me", Value::Null).await;
    ClientId::parse(me["data"]["id"].as_str().unwrap()).unwrap()
}

/// WM2-e: a client that leaves a room, and one that disconnects, are out of the index; an empty room is gone.
#[tokio::test]
async fn wm2_e_leaving_and_disconnecting_empty_the_index() {
    let node = node(None, None).await;
    let mut one = open(node.address, &[("x-room", "r,s")]).await;
    let mut two = open(node.address, &[("x-room", "s")]).await;
    assert_eq!(
        ask(&mut one, "me", Value::Null).await["data"]["rooms"],
        json!(["r", "s"])
    );
    assert_eq!(
        ask(&mut two, "me", Value::Null).await["data"]["rooms"],
        json!(["s"])
    );
    assert_eq!(node.server.local_room("r").len(), 1);
    for client in node.server.clients() {
        client.leave("r").await.unwrap();
    }
    assert!(node.server.local_room("r").is_empty());
    assert_eq!(node.server.local_room("s").len(), 2);
    drop(one);
    drop(two);
    timeout(PATIENCE, async {
        while !node.server.local_room("s").is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(node.server.clients().is_empty());
}

/// A broker that fails every publish.
struct Failing(MemoryBroker);

impl WsBroker for Failing {
    /// Always fails.
    fn publish(&self, _payload: Bytes) -> BoxFuture<'_, Result<(), WsBrokerError>> {
        Box::pin(async { Err(WsBrokerError::new("down")) })
    }

    /// Subscribes to the working broker.
    fn subscribe(&self) -> BoxFuture<'_, Result<BoxStream<'static, Bytes>, WsBrokerError>> {
        self.0.subscribe()
    }
}

/// WM3-a: a broker that fails does not stop local delivery, and `broadcast` is still `Ok`.
#[tokio::test]
async fn wm3_a_a_failing_broker_does_not_stop_local_delivery() {
    let adapter = WsAdapter::new("/ws").broker(Failing(MemoryBroker::new()));
    let a = node_with(Some(adapter), None).await;
    let mut one = open(a.address, &[]).await;
    listed(&a.server, 1).await;
    a.server.broadcast("news", 1).await.unwrap();
    assert_eq!(next_json(&mut one).await["event"], "news");
}

/// A broker whose publishing never ends.
struct Stuck;

impl WsBroker for Stuck {
    /// Never resolves.
    fn publish(&self, _payload: Bytes) -> BoxFuture<'_, Result<(), WsBrokerError>> {
        Box::pin(std::future::pending())
    }

    /// Never delivers anything.
    fn subscribe(&self) -> BoxFuture<'_, Result<BoxStream<'static, Bytes>, WsBrokerError>> {
        Box::pin(async { Ok(futures_util::stream::pending().boxed()) })
    }
}

/// WM3-b: with a stuck broker and a queue of two, five emissions return at once and reach the local clients; the
/// queue keeps two, the one being published included, and drops three.
#[tokio::test]
async fn wm3_b_a_stuck_broker_fills_the_queue_and_drops_the_rest() {
    let adapter = WsAdapter::new("/ws").broker(Stuck).broker_queue(2);
    let a = node_with(Some(adapter), None).await;
    let mut one = open(a.address, &[]).await;
    listed(&a.server, 1).await;
    for number in 0..5 {
        timeout(PATIENCE, a.server.broadcast("n", number))
            .await
            .unwrap()
            .unwrap();
    }
    for number in 0..5 {
        assert_eq!(next_json(&mut one).await["data"], number);
    }
    let (link, mut queue, _waiting) = Link::new(2, 1024);
    for _ in 0..5 {
        link.enqueue(Default::default(), "{}".into(), None);
    }
    let mut kept = 0;
    while queue.try_recv().is_ok() {
        kept += 1;
    }
    assert_eq!(kept, 2);
}

/// A broker whose first subscription ends at once.
struct EndsOnce {
    inner: MemoryBroker,
    ended: AtomicBool,
}

impl WsBroker for EndsOnce {
    /// Publishes on the working broker.
    fn publish(&self, payload: Bytes) -> BoxFuture<'_, Result<(), WsBrokerError>> {
        self.inner.publish(payload)
    }

    /// Returns an empty stream the first time, and the real one after that.
    fn subscribe(&self) -> BoxFuture<'_, Result<BoxStream<'static, Bytes>, WsBrokerError>> {
        if self.ended.swap(true, Ordering::SeqCst) {
            return self.inner.subscribe();
        }
        Box::pin(async { Ok(futures_util::stream::empty().boxed()) })
    }
}

/// WM3-c: a subscription that ends is made again, and what is published afterwards arrives.
#[tokio::test]
async fn wm3_c_a_lost_subscription_is_made_again() {
    let inner = MemoryBroker::new();
    let late = EndsOnce {
        inner: inner.clone(),
        ended: AtomicBool::new(false),
    };
    let b = node_with(Some(WsAdapter::new("/ws").broker(late)), None).await;
    let a = node(Some(inner), None).await;
    let mut client = open(b.address, &[]).await;
    listed(&b.server, 1).await;
    // The new subscription is made after a delay: emit until the client gets one.
    let received = timeout(PATIENCE, async {
        loop {
            a.server.broadcast("again", 1).await.unwrap();
            if let Ok(Some(Ok(Frame::Text(text)))) =
                timeout(Duration::from_millis(100), client.next()).await
            {
                return text;
            }
        }
    })
    .await
    .unwrap();
    assert!(received.as_str().contains("again"));
}

/// WM4-a, WM4-b and WM4-c: an envelope of this node, a repeated or older one and every kind of invalid payload are
/// dropped, and the node goes on serving.
#[tokio::test]
async fn wm4_envelopes_are_checked() {
    let broker = MemoryBroker::new();
    let a = node(Some(broker.clone()), None).await;
    let mut client = open(a.address, &[("x-room", "r")]).await;
    listed(&a.server, 1).await;
    assert_eq!(
        ask(&mut client, "me", Value::Null).await["data"]["rooms"],
        json!(["r"])
    );
    let envelope = |node: &str, seq: u64, frame: Value| {
        let to = json!({ "rooms": [], "clients": [], "identities": [] });
        let except = json!({ "rooms": [], "clients": [] });
        let envelope =
            json!({ "v": 1, "node": node, "seq": seq, "to": to, "except": except, "frame": frame });
        Bytes::from(envelope.to_string())
    };
    let frame = |event: &str| json!(format!(r#"{{"event":"{event}","data":null}}"#));
    let other = "00000000000000ab";
    // WM4-c: invalid payloads first.
    let rooms: Vec<String> = (0..2000).map(|number| number.to_string()).collect();
    let too_many = json!({ "v": 1, "node": other, "seq": 1, "to": { "rooms": rooms }, "except": {}, "frame": "{}" });
    let invalid = [
        Bytes::from_static(b"not json"),
        Bytes::from(
            json!({ "v": 2, "node": other, "seq": 1, "to": {}, "except": {}, "frame": "{}" })
                .to_string(),
        ),
        envelope(other, 1, json!(5)),
        envelope(other, 1, json!("x".repeat(2 * 1024 * 1024))),
        Bytes::from(too_many.to_string()),
        Bytes::from(vec![b' '; 70 * 1024 * 1024]),
    ];
    for payload in invalid {
        broker.publish(payload).await.unwrap();
    }
    // WM4-a: an envelope of this node comes back and is ignored.
    let own = format!("{:016x}", a.server.node());
    broker
        .publish(envelope(&own, 1, frame("own")))
        .await
        .unwrap();
    // WM4-b: sequence numbers of another node: 5 is delivered, 5 again and 3 are dropped, 6 is delivered.
    for (seq, event) in [(5, "five"), (5, "again"), (3, "older"), (6, "six")] {
        broker
            .publish(envelope(other, seq, frame(event)))
            .await
            .unwrap();
    }
    assert_eq!(next_json(&mut client).await["event"], "five");
    assert_eq!(next_json(&mut client).await["event"], "six");
    assert_eq!(
        ask(&mut client, "ident", json!("u")).await,
        json!("identified")
    );
}

/// WM4-d: a node that starts late gets what is emitted after it started, not before.
#[tokio::test]
async fn wm4_d_a_late_node_gets_only_later_emissions() {
    let broker = MemoryBroker::new();
    let a = node(Some(broker.clone()), None).await;
    let _early = open(a.address, &[]).await;
    listed(&a.server, 1).await;
    a.server.broadcast("early", 1).await.unwrap();
    let c = node(Some(broker), None).await;
    let mut client = open(c.address, &[]).await;
    listed(&c.server, 1).await;
    let seen = timeout(PATIENCE, async {
        loop {
            a.server.broadcast("late", 2).await.unwrap();
            if let Ok(Some(Ok(Frame::Text(text)))) =
                timeout(Duration::from_millis(100), client.next()).await
            {
                return text;
            }
        }
    })
    .await
    .unwrap();
    assert!(seen.as_str().contains("late"));
}

/// Many emissions at once from one node all arrive on the other: each is numbered as it is queued, so none looks
/// like a repeat.
#[tokio::test]
async fn concurrent_emissions_are_all_delivered() {
    let broker = MemoryBroker::new();
    let (a, b) = (
        node(Some(broker.clone()), None).await,
        node(Some(broker), None).await,
    );
    let mut client = open(b.address, &[]).await;
    listed(&b.server, 1).await;
    let emissions = (0..200).map(|number| a.server.broadcast("n", number));
    futures_util::future::join_all(emissions).await;
    let mut seen = std::collections::HashSet::new();
    while seen.len() < 200 {
        seen.insert(next_json(&mut client).await["data"].as_u64().unwrap());
    }
}

/// A session store that keeps a copy of everything that is stored, and can be made slow or failing.
#[derive(Clone)]
struct Spy {
    inner: MemorySessionStore,
    inserted: Arc<Mutex<Vec<Bytes>>>,
    fail_append: Arc<AtomicBool>,
    stuck_append: Arc<AtomicBool>,
    fail_take: Arc<AtomicBool>,
    reads: Arc<AtomicUsize>,
    hold_reads: Arc<tokio::sync::Semaphore>,
    gate_reads: Arc<AtomicBool>,
    /// Makes every refresh answer that the store knows no session, as a store that lost its data does.
    wiped: Arc<AtomicBool>,
    /// Makes inserts fail, or hang.
    fail_insert: Arc<AtomicBool>,
    stuck_insert: Arc<AtomicBool>,
    /// Counts the inserts that were tried.
    inserts: Arc<AtomicUsize>,
    /// Makes inserts take a while, and removals fail.
    slow_insert: Arc<AtomicBool>,
    fail_remove: Arc<AtomicBool>,
    /// Counts the removals that were tried, and those that worked.
    removes: Arc<AtomicUsize>,
    removed: Arc<AtomicUsize>,
}

impl Spy {
    /// Creates a spy over a memory store that keeps `entries` log entries.
    fn new(entries: usize) -> Self {
        Self {
            inner: MemorySessionStore::new().max_entries(entries),
            inserted: Arc::default(),
            fail_append: Arc::default(),
            stuck_append: Arc::default(),
            fail_take: Arc::default(),
            reads: Arc::default(),
            hold_reads: Arc::new(tokio::sync::Semaphore::new(0)),
            gate_reads: Arc::default(),
            wiped: Arc::default(),
            fail_insert: Arc::default(),
            stuck_insert: Arc::default(),
            inserts: Arc::default(),
            slow_insert: Arc::default(),
            fail_remove: Arc::default(),
            removes: Arc::default(),
            removed: Arc::default(),
        }
    }
}

impl WsSessionStore for Spy {
    /// Remembers the session and stores it.
    fn insert(
        &self,
        key: &SessionKey,
        session: Bytes,
        ttl: Duration,
    ) -> BoxFuture<'_, Result<(), WsStoreError>> {
        self.inserts.fetch_add(1, Ordering::SeqCst);
        if self.fail_insert.load(Ordering::SeqCst) {
            return Box::pin(async { Err(WsStoreError::new("down")) });
        }
        if self.stuck_insert.load(Ordering::SeqCst) {
            return Box::pin(std::future::pending());
        }
        self.inserted.lock().unwrap().push(session.clone());
        if self.slow_insert.load(Ordering::SeqCst) {
            let (inner, key) = (self.inner.clone(), key.clone());
            return Box::pin(async move {
                tokio::time::sleep(Duration::from_millis(300)).await;
                inner.insert(&key, session, ttl).await
            });
        }
        self.inner.insert(key, session, ttl)
    }

    /// Refreshes in the memory store.
    fn refresh(
        &self,
        sessions: Vec<(SessionKey, Bytes)>,
        ttl: Duration,
    ) -> BoxFuture<'_, Result<Vec<Refreshed>, WsStoreError>> {
        if self.wiped.load(Ordering::SeqCst) {
            let missing = vec![Refreshed::Missing; sessions.len()];
            return Box::pin(async move { Ok(missing) });
        }
        for (_, session) in &sessions {
            self.inserted.lock().unwrap().push(session.clone());
        }
        self.inner.refresh(sessions, ttl)
    }

    /// Takes, unless made to fail.
    fn take(
        &self,
        key: &SessionKey,
        ttl: Duration,
    ) -> BoxFuture<'_, Result<Option<Bytes>, WsStoreError>> {
        if self.fail_take.load(Ordering::SeqCst) {
            return Box::pin(async { Err(WsStoreError::new("down")) });
        }
        self.inner.take(key, ttl)
    }

    /// Removes from the memory store.
    fn remove(&self, key: &SessionKey) -> BoxFuture<'_, Result<(), WsStoreError>> {
        self.removes.fetch_add(1, Ordering::SeqCst);
        if self.fail_remove.load(Ordering::SeqCst) {
            return Box::pin(async { Err(WsStoreError::new("down")) });
        }
        let (done, removal) = (self.removed.clone(), self.inner.remove(key));
        Box::pin(async move {
            let result = removal.await;
            done.fetch_add(1, Ordering::SeqCst);
            result
        })
    }

    /// Appends, unless made to fail or to hang.
    fn append(&self, entry: Bytes) -> BoxFuture<'_, Result<Offset, WsStoreError>> {
        if self.fail_append.load(Ordering::SeqCst) {
            return Box::pin(async { Err(WsStoreError::new("down")) });
        }
        if self.stuck_append.load(Ordering::SeqCst) {
            return Box::pin(std::future::pending());
        }
        self.inner.append(entry)
    }

    /// Reads the position of the log.
    fn position(&self) -> BoxFuture<'_, Result<Offset, WsStoreError>> {
        self.inner.position()
    }

    /// Reads, after a permit when the reads are gated.
    fn read_after(
        &self,
        after: Offset,
        limit: usize,
    ) -> BoxFuture<'_, Result<Replay, WsStoreError>> {
        Box::pin(async move {
            self.reads.fetch_add(1, Ordering::SeqCst);
            if self.gate_reads.load(Ordering::SeqCst) {
                self.hold_reads.acquire().await.unwrap().forget();
            }
            self.inner.read_after(after, limit).await
        })
    }
}

/// Recovery over the spy with short settings.
fn recovery(spy: &Spy) -> Recovery {
    Recovery::new(spy.clone()).hello_timeout(Duration::from_millis(300))
}

/// Starts a node on the shared broker and the spy.
async fn recovering(broker: &MemoryBroker, spy: &Spy) -> Node {
    node(Some(broker.clone()), Some(recovery(spy))).await
}

/// WM5-a: a new session has the shape the client expects.
#[tokio::test]
async fn wm5_a_a_new_session_has_an_id_and_a_token() {
    let spy = Spy::new(100);
    let a = recovering(&MemoryBroker::new(), &spy).await;
    let (mut client, session) = join_session(a.address, &[], None, None).await;
    assert_eq!(session["recovered"], false);
    assert_eq!(token_of(&session).len(), 22);
    assert!(
        token_of(&session)
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    );
    let me = ask(&mut client, "me", Value::Null).await;
    assert_eq!(me["data"]["id"], session["id"]);
}

/// WM5-b: after the connection is lost, the client reconnects to another node with its token and offset, gets its
/// id and rooms, and the events it missed in log order before any live frame.
#[tokio::test]
async fn wm5_b_recovery_on_another_node_replays_what_was_missed() {
    let (broker, spy) = (MemoryBroker::new(), Spy::new(100));
    let (a, b) = (
        recovering(&broker, &spy).await,
        recovering(&broker, &spy).await,
    );
    let (mut client, session) =
        join_session(a.address, &[("x-room", "r"), ("x-user", "u1")], None, None).await;
    // One event arrives while connected: its offset is what the client keeps.
    b.server.to("r").emit("first", 1).await.unwrap();
    let first = next_json(&mut client).await;
    assert_eq!(first["event"], "first");
    let offset = first["offset"].as_str().unwrap().to_owned();
    drop(client);
    b.server.to("r").emit("second", 2).await.unwrap();
    b.server.to("r").emit("third", 3).await.unwrap();
    b.server.broadcast("fourth", 4).await.unwrap();
    b.server.to("nobody").emit("not for it", 5).await.unwrap();
    let headers = [("x-user", "u1")];
    let (mut client, again) = join_session(
        b.address,
        &headers,
        Some(&token_of(&session)),
        Some(&offset),
    )
    .await;
    assert_eq!(again["recovered"], true);
    assert_eq!(again["id"], session["id"]);
    assert_ne!(again["token"], session["token"]);
    for (event, data) in [("second", 2), ("third", 3), ("fourth", 4)] {
        let frame = next_json(&mut client).await;
        assert_eq!(
            (frame["event"].as_str(), &frame["data"]),
            (Some(event), &json!(data))
        );
        assert!(Offset::parse(frame["offset"].as_str().unwrap()).is_some());
    }
    let me = ask(&mut client, "me", Value::Null).await;
    assert_eq!(me["data"]["rooms"], json!(["r"]));
    assert_eq!(me["data"]["recovered"], true);
    assert_eq!(me["data"]["identity"], "u1");
}

/// WM5-c: a reconnection with another identity gets a new session instead of the rooms of the first one.
#[tokio::test]
async fn wm5_c_another_identity_gets_a_new_session() {
    let (broker, spy) = (MemoryBroker::new(), Spy::new(100));
    let (a, b) = (
        recovering(&broker, &spy).await,
        recovering(&broker, &spy).await,
    );
    let (client, session) =
        join_session(a.address, &[("x-room", "r"), ("x-user", "u1")], None, None).await;
    drop(client);
    let (mut other, again) = join_session(
        b.address,
        &[("x-user", "u2")],
        Some(&token_of(&session)),
        Some("0-0"),
    )
    .await;
    assert_eq!(again["recovered"], false);
    assert_ne!(again["id"], session["id"]);
    let me = ask(&mut other, "me", Value::Null).await;
    assert_eq!(me["data"]["rooms"], json!([]));
    assert_eq!(me["data"]["identity"], "u2");
}

/// WM5-d: a connection that the hooks refuse is closed with 1008, and its token is spent all the same.
#[tokio::test]
async fn wm5_d_a_refused_reconnection_spends_the_token() {
    let (broker, spy) = (MemoryBroker::new(), Spy::new(100));
    let a = recovering(&broker, &spy).await;
    let (client, session) = join_session(a.address, &[("x-room", "r")], None, None).await;
    drop(client);
    let mut refused = open(a.address, &[("x-refuse", "1")]).await;
    hello(&mut refused, Some(&token_of(&session)), Some("0-0")).await;
    assert!(
        matches!(next_frame(&mut refused).await, Some(Frame::Text(text)) if text.as_str().contains("exception"))
    );
    assert_eq!(next_close_code(&mut refused).await, 1008);
    let (_client, again) =
        join_session(a.address, &[], Some(&token_of(&session)), Some("0-0")).await;
    assert_eq!(again["recovered"], false);
}

/// WM5-e: a token works once.
#[tokio::test]
async fn wm5_e_a_token_works_once() {
    let (broker, spy) = (MemoryBroker::new(), Spy::new(100));
    let a = recovering(&broker, &spy).await;
    let (client, session) = join_session(a.address, &[], None, None).await;
    drop(client);
    let token = token_of(&session);
    let (_second, first) = join_session(a.address, &[], Some(&token), Some("0-0")).await;
    assert_eq!(first["recovered"], true);
    let (_third, reused) = join_session(a.address, &[], Some(&token), Some("0-0")).await;
    assert_eq!(reused["recovered"], false);
    assert_ne!(reused["id"], session["id"]);
}

/// WM5-f: a session expires `max_disconnection` after it was stored.
#[tokio::test]
async fn wm5_f_an_old_session_is_not_recovered() {
    let (broker, spy) = (MemoryBroker::new(), Spy::new(100));
    let recovery = Recovery::new(spy.clone()).max_disconnection(Duration::from_millis(400));
    let a = node(Some(broker), Some(recovery)).await;
    let (client, session) = join_session(a.address, &[], None, None).await;
    drop(client);
    // Longer than the time to live, which is the setting plus one refresh period of one second.
    tokio::time::sleep(Duration::from_millis(1800)).await;
    let (_client, again) =
        join_session(a.address, &[], Some(&token_of(&session)), Some("0-0")).await;
    assert_eq!(again["recovered"], false);
}

/// WM5-g and WM5-h: a log that lost entries, and more missed events than `max_replay`, are a gap: the rooms are
/// restored and nothing is replayed.
#[tokio::test]
async fn wm5_g_h_a_gap_restores_rooms_only() {
    for (entries, max_replay) in [(3, 1000), (100, 1)] {
        let (broker, spy) = (MemoryBroker::new(), Spy::new(entries));
        let recovery = Recovery::new(spy.clone())
            .max_replay(max_replay)
            .hello_timeout(Duration::from_millis(300));
        let a = node(Some(broker.clone()), Some(recovery)).await;
        let (mut client, session) = join_session(a.address, &[("x-room", "r")], None, None).await;
        a.server.to("r").emit("seen", 0).await.unwrap();
        let offset = next_json(&mut client).await["offset"]
            .as_str()
            .unwrap()
            .to_owned();
        drop(client);
        for number in 1..=5 {
            a.server.to("r").emit("missed", number).await.unwrap();
        }
        let (mut client, again) =
            join_session(a.address, &[], Some(&token_of(&session)), Some(&offset)).await;
        assert_eq!(again["recovered"], false);
        let me = ask(&mut client, "me", Value::Null).await;
        assert_eq!(me["data"]["rooms"], json!(["r"]));
    }
}

/// WM5-i: an event emitted while the replay is read arrives once, after the replayed ones.
#[tokio::test]
async fn wm5_i_live_events_wait_for_the_replay() {
    let (broker, spy) = (MemoryBroker::new(), Spy::new(100));
    let a = recovering(&broker, &spy).await;
    let (mut client, session) = join_session(a.address, &[("x-room", "r")], None, None).await;
    a.server.to("r").emit("seen", 0).await.unwrap();
    let offset = next_json(&mut client).await["offset"]
        .as_str()
        .unwrap()
        .to_owned();
    drop(client);
    a.server.to("r").emit("missed", 1).await.unwrap();
    spy.gate_reads.store(true, Ordering::SeqCst);
    let address = a.address;
    let token = token_of(&session);
    let reconnect =
        tokio::spawn(async move { join_session(address, &[], Some(&token), Some(&offset)).await });
    // The replay is being read: emit now.
    timeout(PATIENCE, async {
        while spy.reads.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    // The client is not listed with its rooms until the hooks ran, which they have; emit to its room.
    a.server.to("r").emit("live", 2).await.unwrap();
    spy.hold_reads.add_permits(1);
    let (mut client, again) = reconnect.await.unwrap();
    assert_eq!(again["recovered"], true);
    assert_eq!(next_json(&mut client).await["event"], "missed");
    assert_eq!(next_json(&mut client).await["event"], "live");
    a.server.broadcast("barrier", 0).await.unwrap();
    assert_eq!(next_json(&mut client).await["event"], "barrier");
}

/// WM5-j and WM5-k: a first frame that is not the hello starts a new session and is handled after the hooks; no
/// first frame in time starts one at the timeout.
#[tokio::test]
async fn wm5_j_k_no_hello_starts_a_new_session() {
    let (broker, spy) = (MemoryBroker::new(), Spy::new(100));
    let a = recovering(&broker, &spy).await;
    let mut client = open(a.address, &[("x-room", "r")]).await;
    emit(&mut client, "me", Value::Null).await;
    assert_eq!(next_json(&mut client).await["event"], "pravel:session");
    let me = next_json(&mut client).await;
    assert_eq!(me["data"]["rooms"], json!(["r"]));
    let mut quiet = open(a.address, &[]).await;
    assert_eq!(next_json(&mut quiet).await["data"]["recovered"], false);
}

/// WM5-l: a client that closes with the normal code loses its session.
#[tokio::test]
async fn wm5_l_a_normal_close_removes_the_session() {
    let (broker, spy) = (MemoryBroker::new(), Spy::new(100));
    let a = recovering(&broker, &spy).await;
    let (mut client, session) = join_session(a.address, &[("x-room", "r")], None, None).await;
    client.close(None).await.unwrap();
    while next_frame(&mut client).await.is_some() {}
    let (_client, again) =
        join_session(a.address, &[], Some(&token_of(&session)), Some("0-0")).await;
    assert_eq!(again["recovered"], false);
}

/// WM6-a and WM6-b: without recovery no frame has an offset and nothing is added; with it, replies, `client.emit`
/// and the `exception` event have none.
#[tokio::test]
async fn wm6_a_b_offsets_are_only_on_emissions_with_recovery() {
    let plain = node(None, None).await;
    let mut client = open(plain.address, &[]).await;
    listed(&plain.server, 1).await;
    plain.server.broadcast("news", 1).await.unwrap();
    let first = next_json(&mut client).await;
    assert_eq!(first, json!({ "event": "news", "data": 1 }));
    let spy = Spy::new(100);
    let a = recovering(&MemoryBroker::new(), &spy).await;
    let (mut client, _) = join_session(a.address, &[], None, None).await;
    let reply = ask(&mut client, "me", Value::Null).await;
    assert!(reply.get("offset").is_none());
    emit(&mut client, "nobody", Value::Null).await;
    emit(&mut client, "join", json!(5)).await;
    let failure = next_json(&mut client).await;
    assert_eq!(failure["event"], "exception");
    assert!(failure.get("offset").is_none());
    a.server.broadcast("news", 1).await.unwrap();
    assert!(next_json(&mut client).await["offset"].is_string());
}

/// WM6-c and the time limit of the log: a store that fails or hangs gives frames without an offset, and a hanging
/// store is skipped for a while instead of delaying every emission.
#[tokio::test]
async fn wm6_c_a_failing_log_gives_frames_without_offset() {
    let spy = Spy::new(100);
    let recovery = Recovery::new(spy.clone()).append_timeout(Duration::from_millis(300));
    let a = node(None, Some(recovery)).await;
    let (mut client, _) = join_session(a.address, &[], None, None).await;
    spy.fail_append.store(true, Ordering::SeqCst);
    a.server.broadcast("failed", 1).await.unwrap();
    let frame = next_json(&mut client).await;
    assert_eq!(frame["event"], "failed");
    assert!(frame.get("offset").is_none());
    // Wait for the pause to be over, then hang the store.
    let a = node(
        None,
        Some(Recovery::new(spy.clone()).append_timeout(Duration::from_millis(300))),
    )
    .await;
    let (mut client, _) = join_session(a.address, &[], None, None).await;
    spy.fail_append.store(false, Ordering::SeqCst);
    spy.stuck_append.store(true, Ordering::SeqCst);
    let started = Instant::now();
    a.server.broadcast("slow", 1).await.unwrap();
    assert!(started.elapsed() >= Duration::from_millis(250));
    assert!(next_json(&mut client).await.get("offset").is_none());
    let started = Instant::now();
    a.server.broadcast("skipped", 2).await.unwrap();
    assert!(
        started.elapsed() < Duration::from_millis(150),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(next_json(&mut client).await["event"], "skipped");
}

/// WM6-d: a store that fails on `take` gives a new session.
#[tokio::test]
async fn wm6_d_a_failing_take_gives_a_new_session() {
    let spy = Spy::new(100);
    let a = recovering(&MemoryBroker::new(), &spy).await;
    let (client, session) = join_session(a.address, &[], None, None).await;
    drop(client);
    spy.fail_take.store(true, Ordering::SeqCst);
    let (_client, again) =
        join_session(a.address, &[], Some(&token_of(&session)), Some("0-0")).await;
    assert_eq!(again["recovered"], false);
    assert_ne!(again["id"], session["id"]);
}

/// WM7-a: a shutdown with recovery closes with 1012, and the client recovers on another node.
#[tokio::test]
async fn wm7_a_shutdown_with_recovery_closes_with_1012() {
    let (broker, spy) = (MemoryBroker::new(), Spy::new(100));
    let (a, b) = (
        recovering(&broker, &spy).await,
        recovering(&broker, &spy).await,
    );
    let (mut client, session) = join_session(a.address, &[("x-room", "r")], None, None).await;
    a.stop.shutdown();
    assert_eq!(next_close_code(&mut client).await, 1012);
    let (_client, again) =
        join_session(b.address, &[], Some(&token_of(&session)), Some("0-0")).await;
    assert_eq!(again["recovered"], true);
    drop(a.done);
}

/// WM8: a session too large to store is not saved, and the client cannot recover it.
#[tokio::test]
async fn wm8_a_session_over_64_kib_is_not_saved() {
    let spy = Spy::new(100);
    let a = recovering(&MemoryBroker::new(), &spy).await;
    let (mut client, session) = join_session(a.address, &[], None, None).await;
    for number in 0..300 {
        let room = format!("{number:0300}");
        assert_eq!(ask(&mut client, "join", json!(room)).await, json!("joined"));
    }
    drop(client);
    listed(&a.server, 0).await;
    let (_client, again) =
        join_session(a.address, &[], Some(&token_of(&session)), Some("0-0")).await;
    assert_eq!(again["recovered"], false);
}

/// A connection whose session another connection took over is closed with 1012 when its
/// next refresh finds the session gone, and its final save does not bring the session back.
#[tokio::test]
async fn a_superseded_connection_is_closed() {
    let (broker, spy) = (MemoryBroker::new(), Spy::new(100));
    let recovery = Recovery::new(spy.clone()).max_disconnection(Duration::from_millis(400));
    let (a, b) = (
        node(Some(broker.clone()), Some(recovery)).await,
        node(Some(broker), Some(Recovery::new(spy.clone()))).await,
    );
    let (mut old, session) = join_session(a.address, &[("x-room", "r")], None, None).await;
    // The old socket is still open, as a half-open one is: another connection presents its token.
    let (mut new, again) =
        join_session(b.address, &[], Some(&token_of(&session)), Some("0-0")).await;
    assert_eq!(again["recovered"], true);
    assert_eq!(next_close_code(&mut old).await, 1012);
    // The new session is the only one: the old connection did not write the spent token back.
    old.close(None).await.ok();
    while next_frame(&mut old).await.is_some() {}
    let (_third, reused) =
        join_session(a.address, &[], Some(&token_of(&session)), Some("0-0")).await;
    assert_eq!(reused["recovered"], false);
    assert_eq!(
        ask(&mut new, "me", Value::Null).await["data"]["recovered"],
        true
    );
}

/// A connection that takes over an id on the node that serves the old one replaces it. The
/// old one does not receive events twice, and its end removes nothing of the new one.
#[tokio::test]
async fn a_takeover_on_one_node_replaces_the_old_connection() {
    let (broker, spy) = (MemoryBroker::new(), Spy::new(100));
    let a = recovering(&broker, &spy).await;
    let (mut old, session) = join_session(a.address, &[("x-room", "r")], None, None).await;
    let (mut new, again) =
        join_session(a.address, &[], Some(&token_of(&session)), Some("0-0")).await;
    assert_eq!(again["recovered"], true);
    // The old connection is dropped by the server.
    assert!(next_frame(&mut old).await.is_none());
    timeout(PATIENCE, async {
        while a.server.clients().len() != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    // The disconnect hook of the old connection runs, and says that the connection was replaced.
    timeout(PATIENCE, async {
        while GONE.with_borrow(Vec::is_empty) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(GONE.with_borrow(Clone::clone), vec![true]);
    a.server.to("r").emit("once", 1).await.unwrap();
    assert_eq!(next_json(&mut new).await["event"], "once");
    let id = ClientId::parse(again["id"].as_str().unwrap()).unwrap();
    a.server.to_client(id).emit("direct", 2).await.unwrap();
    assert_eq!(next_json(&mut new).await["event"], "direct");
    a.server.broadcast("barrier", 0).await.unwrap();
    assert_eq!(next_json(&mut new).await["event"], "barrier");
    assert_eq!(a.server.local_room("r").len(), 1);
}

/// The default identity: the same credentials recover, on another node too.
#[tokio::test]
async fn the_same_credentials_recover_on_another_node() {
    let (broker, spy) = (MemoryBroker::new(), Spy::new(100));
    let (a, b) = (
        recovering(&broker, &spy).await,
        recovering(&broker, &spy).await,
    );
    let headers = [
        ("cookie", "sid=secret-cookie-value"),
        ("authorization", "Bearer secret-token"),
    ];
    let (client, session) = join_session(
        a.address,
        &[("x-room", "r"), headers[0], headers[1]],
        None,
        None,
    )
    .await;
    drop(client);
    let (mut client, again) =
        join_session(b.address, &headers, Some(&token_of(&session)), Some("0-0")).await;
    assert_eq!(again["recovered"], true);
    assert_eq!(
        ask(&mut client, "me", Value::Null).await["data"]["rooms"],
        json!(["r"])
    );
    // What is stored holds no credential.
    let stored = spy.inserted.lock().unwrap().clone();
    assert!(!stored.is_empty());
    for record in stored {
        let text = String::from_utf8(record.to_vec()).unwrap();
        assert!(!text.contains("secret"), "{text}");
    }
}

/// The default identity: another cookie, another `Authorization`, another query, and credentials against none give a
/// new session without rooms; so does none against credentials.
#[tokio::test]
async fn other_credentials_get_a_new_session() {
    let (broker, spy) = (MemoryBroker::new(), Spy::new(100));
    let a = recovering(&broker, &spy).await;
    let cases: [(Headers, Headers); 4] = [
        (&[("cookie", "sid=one")], &[("cookie", "sid=two")]),
        (
            &[("authorization", "Bearer one")],
            &[("authorization", "Bearer two")],
        ),
        (&[("cookie", "sid=one")], &[]),
        (&[], &[("cookie", "sid=two")]),
    ];
    for (before, after) in cases {
        let mut first: Vec<(&str, &str)> = before.to_vec();
        first.push(("x-room", "r"));
        let (client, session) = join_session(a.address, &first, None, None).await;
        drop(client);
        let (mut client, again) =
            join_session(a.address, after, Some(&token_of(&session)), Some("0-0")).await;
        assert_eq!(again["recovered"], false, "{before:?} then {after:?}");
        assert_ne!(again["id"], session["id"]);
        assert_eq!(
            ask(&mut client, "me", Value::Null).await["data"]["rooms"],
            json!([])
        );
    }
    // Anonymous against anonymous: the token alone restores.
    let (client, session) = join_session(a.address, &[("x-room", "r")], None, None).await;
    drop(client);
    let (_client, again) =
        join_session(a.address, &[], Some(&token_of(&session)), Some("0-0")).await;
    assert_eq!(again["recovered"], true);
}

/// The two kinds of identity do not mix: a session with an explicit identity is not restored for a connection whose
/// hooks set none, nor the reverse.
#[tokio::test]
async fn explicit_and_default_identities_do_not_mix() {
    let (broker, spy) = (MemoryBroker::new(), Spy::new(100));
    let a = recovering(&broker, &spy).await;
    let (client, session) =
        join_session(a.address, &[("x-user", "u1"), ("x-room", "r")], None, None).await;
    drop(client);
    let (client, again) =
        join_session(a.address, &[], Some(&token_of(&session)), Some("0-0")).await;
    assert_eq!(again["recovered"], false);
    drop(client);
    let (client, session) = join_session(a.address, &[("x-room", "r")], None, None).await;
    drop(client);
    let (_client, again) = join_session(
        a.address,
        &[("x-user", "u1")],
        Some(&token_of(&session)),
        Some("0-0"),
    )
    .await;
    assert_eq!(again["recovered"], false);
}

/// The default identity is not an identity: `identity()` is `None` and `to_identity` does not address it.
#[tokio::test]
async fn the_default_identity_is_not_addressable() {
    let spy = Spy::new(100);
    let a = recovering(&MemoryBroker::new(), &spy).await;
    let (mut client, _) = join_session(a.address, &[("cookie", "sid=1")], None, None).await;
    assert_eq!(
        ask(&mut client, "me", Value::Null).await["data"]["identity"],
        Value::Null
    );
    a.server
        .to_identity("sid=1")
        .emit("nobody", 1)
        .await
        .unwrap();
    a.server.broadcast("barrier", 0).await.unwrap();
    assert_eq!(next_json(&mut client).await["event"], "barrier");
}

/// Tokens a client sends that are not tokens never reach the store.
#[test]
fn tokens_are_checked() {
    assert!(SessionKey::parse("abcdefghijklmnopqrstuv").is_some());
    for bad in [
        "",
        "short",
        "abcdefghijklmnopqrstu!",
        "abcdefghijklmnopqrstuvw",
        "../../etc/passwd/x/xxxx",
    ] {
        assert!(SessionKey::parse(bad).is_none(), "{bad}");
    }
    assert_eq!(SessionKey::generate().unwrap().as_str().len(), 22);
}

/// Offsets are read as `<major>-<minor>` and nothing else.
#[test]
fn offsets_are_parsed_strictly() {
    assert_eq!(
        Offset::parse("12-3"),
        Some(Offset {
            major: 12,
            minor: 3
        })
    );
    for bad in ["", "1", "1-", "-1", "+1-2", "1-2-3", "a-b", "1 -2"] {
        assert_eq!(Offset::parse(bad), None, "{bad}");
    }
    assert!(Offset { major: 1, minor: 9 } < Offset { major: 2, minor: 0 });
}

/// Ids are read back from their text, and only from it.
#[test]
fn client_ids_round_trip() {
    let server = WsServer::new();
    let id = server.next_id();
    assert_eq!(ClientId::parse(&id.to_string()), Some(id));
    for bad in ["", "zz", &"g".repeat(32), &"+".repeat(32)] {
        assert_eq!(ClientId::parse(bad), None);
    }
}

/// Removing a connection that took an id after it does not remove the new one.
#[test]
fn removing_an_old_connection_keeps_the_new_one() {
    let server = WsServer::new();
    let registry = server.registry.clone();
    let parts = || tungstenite::http::Request::new(()).into_parts().0;
    let id = server.next_id();
    let (old, _o, _q) = WsClient::new(id, parts(), 1024, registry.clone(), None);
    let (new, _n, _q2) = WsClient::new(server.next_id(), parts(), 1024, registry.clone(), None);
    registry.add(&old);
    old.join("r");
    registry.add(&new);
    // The new connection takes the id of the session, but holds it only once it claims it.
    registry.retarget(&new, id);
    new.join("r");
    assert!(registry.claim(&new).is_some());
    assert_eq!(server.local_room("r").len(), 1);
    registry.remove(&old);
    assert_eq!(server.local_room("r").len(), 1);
    assert_eq!(server.clients().len(), 1);
    registry.remove(&new);
    assert!(server.local_room("r").is_empty());
}

/// A broker that holds publishes back while `hold` is set.
#[derive(Clone)]
struct Late {
    broker: MemoryBroker,
    hold: Arc<AtomicBool>,
}

impl WsBroker for Late {
    /// Waits until the hold is lifted, then publishes.
    fn publish(&self, payload: Bytes) -> BoxFuture<'_, Result<(), WsBrokerError>> {
        Box::pin(async move {
            while self.hold.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            self.broker.publish(payload).await
        })
    }

    /// Subscribes on the inner broker.
    fn subscribe(&self) -> BoxFuture<'_, Result<BoxStream<'static, Bytes>, WsBrokerError>> {
        self.broker.subscribe()
    }
}

/// `close()` stops the connection from reading, ends it with 1000, and forgets its session.
#[tokio::test]
async fn close_stops_reading_and_forgets_the_session() {
    let (broker, spy) = (MemoryBroker::new(), Spy::new(100));
    let a = recovering(&broker, &spy).await;
    let (mut client, session) = join_session(a.address, &[], None, None).await;
    for event in ["kick", "work", "work", "work"] {
        emit(&mut client, event, Value::Null).await;
    }
    assert_eq!(next_close_code(&mut client).await, 1000);
    while next_frame(&mut client).await.is_some() {}
    assert_eq!(WORKS.get(), 0);
    let (_client, again) =
        join_session(a.address, &[], Some(&token_of(&session)), Some("0-0")).await;
    assert_eq!(again["recovered"], false);
}

/// Nothing is sent to a client before its connect hooks have accepted it, with recovery on or off.
#[tokio::test]
async fn nothing_is_emitted_before_the_hooks_accept() {
    let spy = Spy::new(100);
    let plain = node(None, None).await;
    let with = recovering(&MemoryBroker::new(), &spy).await;
    for (node, recovery) in [(&plain, false), (&with, true)] {
        let mut client = open(node.address, &[("x-slow", "1")]).await;
        if recovery {
            hello(&mut client, None, None).await;
        }
        listed(&node.server, 1).await;
        node.server
            .broadcast("internal", "members only")
            .await
            .unwrap();
        let first = next_json(&mut client).await;
        assert_eq!(first["event"], "exception", "recovery {recovery}: {first}");
        assert_eq!(next_close_code(&mut client).await, 1008);
    }
}

/// An event that reaches a client in the replay does not reach it again from a late envelope.
#[tokio::test]
async fn a_replayed_event_is_not_repeated_by_a_late_envelope() {
    let (hold, spy) = (Arc::new(AtomicBool::new(false)), Spy::new(100));
    let late = Late {
        broker: MemoryBroker::new(),
        hold: hold.clone(),
    };
    let make = || WsAdapter::new("/ws").broker(late.clone());
    let a = node_with(Some(make()), Some(recovery(&spy))).await;
    let b = node_with(Some(make()), Some(recovery(&spy))).await;
    let (client, session) = join_session(b.address, &[], None, None).await;
    drop(client);
    listed(&b.server, 0).await;
    hold.store(true, Ordering::SeqCst);
    a.server.broadcast("order", 1).await.unwrap();
    let (mut client, again) =
        join_session(b.address, &[], Some(&token_of(&session)), Some("0-0")).await;
    assert_eq!(again["recovered"], true);
    assert_eq!(next_json(&mut client).await["event"], "order");
    hold.store(false, Ordering::SeqCst);
    settle(&a, &mut [&mut client]).await;
}

/// A replay that does not fit the send queue is a gap, and the connection stays open.
#[tokio::test]
async fn a_replay_larger_than_the_queue_is_a_gap() {
    let spy = Spy::new(1000);
    let adapter = WsAdapter::new("/ws").max_send_queue(100_000);
    let n = node_with(Some(adapter), Some(recovery(&spy))).await;
    let (client, session) = join_session(n.address, &[], None, None).await;
    drop(client);
    listed(&n.server, 0).await;
    for _ in 0..50 {
        n.server.broadcast("e", "x".repeat(5000)).await.unwrap();
    }
    let (mut client, again) =
        join_session(n.address, &[], Some(&token_of(&session)), Some("0-0")).await;
    assert_eq!(again["recovered"], false);
    assert_eq!(ask(&mut client, "me", Value::Null).await["event"], "me");
}

/// An emission under `max_payload` that grows when it is escaped reaches the other node, and is replayed.
#[tokio::test]
async fn an_emission_that_grows_when_escaped_crosses_nodes() {
    let (broker, spy) = (MemoryBroker::new(), Spy::new(100));
    let (a, b) = (
        recovering(&broker, &spy).await,
        recovering(&broker, &spy).await,
    );
    let (mut on_a, _) = join_session(a.address, &[], None, None).await;
    let (mut on_b, session) = join_session(b.address, &[], None, None).await;
    a.server.broadcast("big", vec!["a"; 220_000]).await.unwrap();
    for client in [&mut on_a, &mut on_b] {
        assert_eq!(next_json(client).await["event"], "big");
    }
    drop(on_b);
    listed(&b.server, 0).await;
    let (mut again, back) =
        join_session(b.address, &[], Some(&token_of(&session)), Some("0-0")).await;
    assert_eq!(back["recovered"], true);
    assert_eq!(next_json(&mut again).await["event"], "big");
}

/// A ping before the hello does not end the wait for it.
#[tokio::test]
async fn a_ping_before_the_hello_is_not_the_hello() {
    let (broker, spy) = (MemoryBroker::new(), Spy::new(100));
    let a = recovering(&broker, &spy).await;
    let (client, session) = join_session(a.address, &[("x-room", "r")], None, None).await;
    drop(client);
    let mut again = open(a.address, &[]).await;
    again.send(Frame::Ping(Bytes::new())).await.unwrap();
    hello(&mut again, Some(&token_of(&session)), Some("0-0")).await;
    assert_eq!(next_json(&mut again).await["data"]["recovered"], true);
}

/// A shutdown does not wait for a client that has not sent its hello.
#[tokio::test]
async fn shutdown_does_not_wait_for_the_hello() {
    let spy = Spy::new(100);
    let a = node(None, Some(Recovery::new(spy))).await;
    let mut client = open(a.address, &[]).await;
    listed(&a.server, 1).await;
    let began = Instant::now();
    a.stop.shutdown();
    assert_eq!(next_close_code(&mut client).await, 1012);
    while next_frame(&mut client).await.is_some() {}
    timeout(PATIENCE, a.done).await.unwrap().unwrap().unwrap();
    assert!(
        began.elapsed() < Duration::from_secs(3),
        "{:?}",
        began.elapsed()
    );
}

/// A room that a client left is not given back by a recovery of its session, even when the session was recovered
/// by another connection while the first one lived.
#[tokio::test]
async fn a_room_that_was_left_does_not_come_back() {
    let spy = Spy::new(100);
    let a = recovering(&MemoryBroker::new(), &spy).await;
    let (first, session) = join_session(a.address, &[("x-room", "secret")], None, None).await;
    drop(first);
    listed(&a.server, 0).await;
    let (mut second, again) =
        join_session(a.address, &[], Some(&token_of(&session)), Some("0-0")).await;
    assert_eq!(again["recovered"], true);
    assert_eq!(
        ask(&mut second, "leave", json!("secret")).await,
        json!("left")
    );
    let (mut third, back) =
        join_session(a.address, &[], Some(&token_of(&again)), Some("0-0")).await;
    assert_eq!(back["recovered"], true);
    assert_eq!(
        ask(&mut third, "me", Value::Null).await["data"]["rooms"],
        json!([])
    );
}

/// A client that recovers is not replayed what was emitted before it joined the room, even when it sends the
/// offset `0-0`.
#[tokio::test]
async fn a_recovered_client_is_not_replayed_history_from_before_its_join() {
    let (broker, spy) = (MemoryBroker::new(), Spy::new(100));
    let a = recovering(&broker, &spy).await;
    a.server
        .to("team")
        .emit("private", "before the join")
        .await
        .unwrap();
    let (mut client, session) = join_session(a.address, &[], None, None).await;
    // Emitted after the session started, but before the client joined the room.
    a.server
        .to("team")
        .emit("private too", "before the join")
        .await
        .unwrap();
    assert_eq!(
        ask(&mut client, "join", json!("team")).await,
        json!("joined")
    );
    a.server
        .to("team")
        .emit("shared", "after the join")
        .await
        .unwrap();
    assert_eq!(next_json(&mut client).await["event"], "shared");
    drop(client);
    listed(&a.server, 0).await;
    let (mut client, again) =
        join_session(a.address, &[], Some(&token_of(&session)), Some("0-0")).await;
    assert_eq!(again["recovered"], true);
    assert_eq!(next_json(&mut client).await["event"], "shared");
    settle(&a, &mut [&mut client]).await;
}

/// `pravel:session` carries an offset, so that a client that saw no numbered frame can recover.
#[tokio::test]
async fn the_session_frame_carries_the_offset() {
    let spy = Spy::new(100);
    let a = recovering(&MemoryBroker::new(), &spy).await;
    a.server.broadcast("old", 1).await.unwrap();
    let (_client, session) = join_session(a.address, &[], None, None).await;
    assert_eq!(session["offset"], "1-0");
}

/// A store that lost its sessions disconnects nobody: the sessions are stored again.
#[tokio::test]
async fn a_store_that_lost_its_data_gets_the_sessions_again() {
    let spy = Spy::new(100);
    let recovery = Recovery::new(spy.clone()).max_disconnection(Duration::from_secs(1));
    let a = node(Some(MemoryBroker::new()), Some(recovery)).await;
    let (mut client, _) = join_session(a.address, &[], None, None).await;
    let before = spy.inserts.load(Ordering::SeqCst);
    spy.wiped.store(true, Ordering::SeqCst);
    timeout(PATIENCE, async {
        while spy.inserts.load(Ordering::SeqCst) == before {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    ready(&mut client).await;
    assert_eq!(a.server.clients().len(), 1);
}

/// A session that could not be stored once is not stored again: the client gets no token.
#[tokio::test]
async fn a_failing_insert_gives_no_token_and_is_not_repeated() {
    let spy = Spy::new(100);
    let recovery = Recovery::new(spy.clone()).max_disconnection(Duration::from_secs(1));
    let a = node(Some(MemoryBroker::new()), Some(recovery)).await;
    spy.fail_insert.store(true, Ordering::SeqCst);
    let (mut client, session) = join_session(a.address, &[], None, None).await;
    assert_eq!(session["token"], Value::Null);
    ready(&mut client).await;
    // Two rounds of the refresh loop pass without another insert.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    ready(&mut client).await;
    assert_eq!(spy.inserts.load(Ordering::SeqCst), 1);
}

/// What a disconnect hook emits while the node shuts down reaches the other nodes.
#[tokio::test]
async fn a_disconnect_hook_at_shutdown_reaches_the_other_nodes() {
    let broker = MemoryBroker::new();
    let (a, b) = (
        node(Some(broker.clone()), None).await,
        node(Some(broker), None).await,
    );
    let mut watcher = open(b.address, &[("x-room", "lobby")]).await;
    ready(&mut watcher).await;
    let mut leaving = open(a.address, &[("x-announce", "1")]).await;
    ready(&mut leaving).await;
    a.stop.shutdown();
    assert_eq!(next_close_code(&mut leaving).await, 1001);
    while next_frame(&mut leaving).await.is_some() {}
    timeout(PATIENCE, a.done).await.unwrap().unwrap().unwrap();
    assert_eq!(next_json(&mut watcher).await["event"], "left");
}

/// A replay that crosses emissions the log did not get is a gap, and one that does not is not.
#[tokio::test]
async fn a_replay_across_a_pause_of_the_log_is_a_gap() {
    let spy = Spy::new(100);
    let pause = Duration::from_millis(50);
    let runtime = Arc::new(Runtime::new(Recovery::new(spy.clone()).log_pause(pause)));
    let registry = Arc::new(crate::rooms::Registry::new());
    let parts = tungstenite::http::Request::new(()).into_parts().0;
    let (client, _outbox, _queued) = WsClient::new(
        ClientId::parse(&"0".repeat(32)).unwrap(),
        parts,
        1 << 20,
        registry,
        Some(runtime.clone()),
    );
    client.begin_session(Offset::ZERO);
    let entry = || encode_entry(&Audience::default(), r#"{"event":"a","data":1}"#).unwrap();
    let replay = || runtime.missed(&client, Offset::ZERO, Some(Offset::ZERO), 1 << 20, 1 << 20);
    assert!(runtime.append(entry()).await.is_some());
    assert!(matches!(replay().await, Missed::Frames { .. }));
    spy.fail_append.store(true, Ordering::SeqCst);
    assert!(runtime.append(entry()).await.is_none());
    spy.fail_append.store(false, Ordering::SeqCst);
    // Still paused: skipped without trying.
    assert!(runtime.append(entry()).await.is_none());
    tokio::time::sleep(pause * 2).await;
    assert!(runtime.append(entry()).await.is_some());
    assert!(matches!(replay().await, Missed::Lost));
}

/// A frame that is too large ends the connection with 1009, in the place of the hello and after it. The client reads
/// while it still sends: the server does not read the rest of the frame, so the send itself can fail.
#[tokio::test]
async fn an_oversized_first_frame_closes_with_1009() {
    for recovery in [Some(Recovery::new(Spy::new(100))), None] {
        let a = node(None, recovery).await;
        let (mut sink, mut stream) = open(a.address, &[]).await.split();
        let sending = tokio::spawn(async move {
            let _ = sink.send(Frame::text("x".repeat(2 * 1024 * 1024))).await;
            sink
        });
        let code = loop {
            match timeout(PATIENCE, stream.next()).await.unwrap() {
                Some(Ok(Frame::Ping(_) | Frame::Pong(_))) => {}
                Some(Ok(Frame::Close(Some(frame)))) => break u16::from(frame.code),
                other => panic!("expected a close frame, got {other:?}"),
            }
        };
        assert_eq!(code, 1009);
        sending.abort();
    }
}

/// An emission that leaves the node and names more than 1,024 targets, or has a frame over the limit between nodes,
/// fails before anything is delivered; a local one is not limited.
#[tokio::test]
async fn emissions_over_the_limits_between_nodes_fail_at_the_sender() {
    let a = node(Some(MemoryBroker::new()), None).await;
    let mut client = open(a.address, &[("x-room", "r")]).await;
    ready(&mut client).await;
    let mut emission = a.server.emitter();
    for number in 0..1025 {
        emission = emission.to(number.to_string());
    }
    assert!(emission.emit("many", 1).await.is_err());
    assert!(
        a.server
            .broadcast("big", "x".repeat(2 << 20))
            .await
            .is_err()
    );
    a.server
        .emitter()
        .local()
        .emit("big", "x".repeat(2 << 20))
        .await
        .unwrap();
    assert_eq!(next_json(&mut client).await["event"], "big");
}

/// The queue in front of the broker holds a number of bytes, and drops what does not fit.
#[test]
fn the_broker_queue_is_limited_in_bytes() {
    let (link, _receiver, waiting) = Link::new(10, 1000);
    for _ in 0..3 {
        link.enqueue(
            Audience::default(),
            axum::extract::ws::Utf8Bytes::from("x".repeat(100)),
            None,
        );
    }
    assert_eq!(waiting.count(), 2);
}

/// The memory log drops its oldest entries beyond its bytes, and a client behind them gets a gap.
#[tokio::test]
async fn the_memory_log_is_limited_in_bytes() {
    let store = MemorySessionStore::new().max_bytes(500);
    let first = store.append(Bytes::from(vec![0; 100])).await.unwrap();
    for _ in 0..10 {
        store.append(Bytes::from(vec![0; 100])).await.unwrap();
    }
    assert_eq!(store.read_after(first, 10).await.unwrap(), Replay::Gap);
}

/// Makes a client of the tests that has no socket, over `runtime`.
fn bare_client(runtime: &Arc<Runtime>) -> WsClient {
    let registry = Arc::new(crate::rooms::Registry::new());
    let parts = tungstenite::http::Request::new(()).into_parts().0;
    let id = ClientId::parse(&"0".repeat(32)).unwrap();
    WsClient::new(id, parts, 1 << 20, registry, Some(runtime.clone())).0
}

/// Second review, 1: an emission that failed to be logged makes a replay a gap at once, and a task writes the mark
/// as soon as the store answers again, without waiting for another emission.
#[tokio::test]
async fn an_unlogged_emission_is_a_gap_at_once_and_marked_in_the_background() {
    let spy = Spy::new(100);
    let pause = Duration::from_millis(50);
    let runtime = Arc::new(Runtime::new(Recovery::new(spy.clone()).log_pause(pause)));
    let client = bare_client(&runtime);
    client.begin_session(Offset::ZERO);
    let entry = || encode_entry(&Audience::default(), r#"{"event":"a","data":1}"#).unwrap();
    let replay = |from: Offset| runtime.missed(&client, Offset::ZERO, Some(from), 1 << 20, 1 << 20);
    assert!(runtime.append(entry()).await.is_some());
    spy.fail_append.store(true, Ordering::SeqCst);
    assert!(runtime.append(entry()).await.is_none());
    // Skipped during the pause: counted as well.
    assert!(runtime.append(entry()).await.is_none());
    assert_eq!(runtime.unlogged(), 2);
    assert!(matches!(replay(Offset::ZERO).await, Missed::Lost));
    spy.fail_append.store(false, Ordering::SeqCst);
    timeout(PATIENCE, async {
        while runtime.unlogged() > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    // The mark is in the log: a replay across it is a gap, and one that starts after it is not.
    assert!(matches!(replay(Offset::ZERO).await, Missed::Lost));
    let after = spy.position().await.unwrap();
    assert!(matches!(replay(after).await, Missed::Frames { .. }));
}

/// Second review, 2: a room that a hook joins during a recovery, and that the session did not have, starts at the
/// current position of the log, not at the start of the old session.
#[tokio::test]
async fn a_room_joined_by_a_hook_on_recovery_does_not_replay_the_past() {
    let spy = Spy::new(100);
    let a = recovering(&MemoryBroker::new(), &spy).await;
    let (first, session) = join_session(a.address, &[], None, None).await;
    drop(first);
    listed(&a.server, 0).await;
    a.server.to("r").emit("while-out", 1).await.unwrap();
    let (mut second, again) = join_session(
        a.address,
        &[("x-room", "r")],
        Some(&token_of(&session)),
        Some("0-0"),
    )
    .await;
    assert_eq!(again["recovered"], true);
    settle(&a, &mut [&mut second]).await;
}

/// Second review, 3: `leave` on a connection whose session another connection holds is an error of its own kind,
/// not a success.
#[tokio::test]
async fn leave_on_a_superseded_connection_is_not_ok() {
    let (broker, spy) = (MemoryBroker::new(), Spy::new(100));
    let (a, b) = (
        recovering(&broker, &spy).await,
        recovering(&broker, &spy).await,
    );
    let (mut old, session) = join_session(a.address, &[("x-room", "r")], None, None).await;
    let (_new, again) = join_session(b.address, &[], Some(&token_of(&session)), Some("0-0")).await;
    assert_eq!(again["recovered"], true);
    assert_eq!(
        ask(&mut old, "leave", json!("r")).await,
        json!("superseded")
    );
}

/// Second review, 3: a `leave` made while the first session is being stored waits for it, and then writes.
#[tokio::test]
async fn leave_during_the_first_insert_is_written() {
    let spy = Spy::new(100);
    spy.slow_insert.store(true, Ordering::SeqCst);
    let a = recovering(&MemoryBroker::new(), &spy).await;
    let mut client = open(a.address, &[("x-room", "r")]).await;
    hello(&mut client, None, None).await;
    timeout(PATIENCE, async {
        while spy.inserts.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let server_side = a.server.clients().pop().unwrap();
    server_side.leave("r").await.unwrap();
    let session = next_json(&mut client).await["data"].clone();
    // What the store holds last is the record without the room, written after the first insert.
    let last = spy.inserted.lock().unwrap().last().cloned().unwrap();
    let record: Value = serde_json::from_slice(&last).unwrap();
    assert_eq!(record["rooms"], json!([]));
    assert_eq!(session["recovered"], false);
}

/// Second review, 6: a session that lapsed is not stored again when the store says it does not know it.
#[tokio::test]
async fn a_lapsed_session_is_not_stored_again() {
    let spy = Spy::new(100);
    let config = Recovery::new(spy.clone()).max_disconnection(Duration::from_millis(100));
    let runtime = Arc::new(Runtime::new(config));
    let client = bare_client(&runtime);
    client.begin_session(Offset::ZERO);
    let key = SessionKey::generate().unwrap();
    assert!(runtime.insert(&client, &key).await);
    client.set_session(key);
    // Longer than the lifetime: the refresh period is at least a second.
    tokio::time::sleep(Duration::from_millis(1300)).await;
    spy.wiped.store(true, Ordering::SeqCst);
    let before = spy.inserts.load(Ordering::SeqCst);
    runtime
        .save(std::slice::from_ref(&client), Duration::from_secs(1))
        .await;
    assert_eq!(spy.inserts.load(Ordering::SeqCst), before);
    assert!(client.session().is_none());
}

/// Second review, 7 and 12: what an emission sends to a room the hook joined, while the hook still runs, arrives
/// with recovery on, and what the hook sends to the client itself comes after `pravel:session`.
#[tokio::test]
async fn emissions_during_a_hook_arrive_after_the_session_frame() {
    let (broker, spy) = (MemoryBroker::new(), Spy::new(100));
    let (a, b) = (
        recovering(&broker, &spy).await,
        recovering(&broker, &spy).await,
    );
    let headers = [("x-room", "r"), ("x-hold", "1"), ("x-early", "1")];
    let mut client = open(a.address, &headers).await;
    hello(&mut client, None, None).await;
    timeout(PATIENCE, async {
        while a.server.local_room("r").is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    b.server.to("r").emit("held", 1).await.unwrap();
    a.server.to("r").emit("held-local", 2).await.unwrap();
    assert_eq!(next_json(&mut client).await["event"], "pravel:session");
    assert_eq!(next_json(&mut client).await["event"], "early");
    let mut events = vec![
        next_json(&mut client).await["event"].to_string(),
        next_json(&mut client).await["event"].to_string(),
    ];
    events.sort();
    assert_eq!(events, vec![r#""held""#, r#""held-local""#]);
}

/// Second review, 8: a connection whose old socket dies before the next refresh still knows it was replaced.
#[tokio::test]
async fn a_replaced_connection_knows_it_at_its_last_save() {
    let (broker, spy) = (MemoryBroker::new(), Spy::new(100));
    let (a, b) = (
        recovering(&broker, &spy).await,
        recovering(&broker, &spy).await,
    );
    let (old, session) = join_session(a.address, &[], None, None).await;
    let (_new, again) = join_session(b.address, &[], Some(&token_of(&session)), Some("0-0")).await;
    assert_eq!(again["recovered"], true);
    drop(old);
    timeout(PATIENCE, async {
        while GONE.with_borrow(Vec::is_empty) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(GONE.with_borrow(Clone::clone), vec![true]);
}

/// Second review, 9: the size check at the sender counts the `offset` field that the log adds.
#[tokio::test]
async fn the_size_check_counts_the_offset_field() {
    let (broker, spy) = (MemoryBroker::new(), Spy::new(100));
    let adapter = |broker: &MemoryBroker| {
        WsAdapter::new("/ws")
            .broker(broker.clone())
            .max_node_payload(2000)
    };
    let a = node_with(Some(adapter(&broker)), Some(recovery(&spy))).await;
    let b = node_with(Some(adapter(&broker)), Some(recovery(&spy))).await;
    let (mut on_b, _) = join_session(b.address, &[], None, None).await;
    let error = a
        .server
        .broadcast("big", "a".repeat(1940))
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<WsSendError>(),
        Some(&WsSendError::TooLarge)
    );
    a.server.broadcast("fits", "a".repeat(1880)).await.unwrap();
    assert_eq!(next_json(&mut on_b).await["event"], "fits");
}

/// Second review, 18: a session that could not be removed when the client closed is removed in the background once
/// the store answers.
#[tokio::test]
async fn a_removal_that_failed_is_tried_again() {
    let spy = Spy::new(100);
    let config = recovery(&spy).log_pause(Duration::from_millis(50));
    let a = node(None, Some(config)).await;
    let (mut client, session) = join_session(a.address, &[], None, None).await;
    spy.fail_remove.store(true, Ordering::SeqCst);
    emit(&mut client, "kick", Value::Null).await;
    while next_frame(&mut client).await.is_some() {}
    timeout(PATIENCE, async {
        while spy.removes.load(Ordering::SeqCst) < 3 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    spy.fail_remove.store(false, Ordering::SeqCst);
    timeout(PATIENCE, async {
        while spy.removed.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let (_again, back) = join_session(a.address, &[], Some(&token_of(&session)), Some("0-0")).await;
    assert_eq!(back["recovered"], false);
}

/// The `offset` of `pravel:session` is where the client stands before the frames that follow: a connection that is
/// cut in the middle of a replay gets the rest on the next one, and what it had already, no more than once.
#[tokio::test]
async fn a_replay_that_is_cut_is_continued() {
    let spy = Spy::new(100);
    let a = recovering(&MemoryBroker::new(), &spy).await;
    let (first, session) = join_session(a.address, &[], None, None).await;
    drop(first);
    listed(&a.server, 0).await;
    for number in 1..=3 {
        a.server.broadcast("e", number).await.unwrap();
    }
    // Cut after `pravel:session`, before any replayed frame was read.
    let (cut, second) = join_session(a.address, &[], Some(&token_of(&session)), Some("0-0")).await;
    assert_eq!(second["recovered"], true);
    assert_eq!(second["offset"], "0-0");
    drop(cut);
    listed(&a.server, 0).await;
    let (mut third, again) = join_session(
        a.address,
        &[],
        Some(&token_of(&second)),
        second["offset"].as_str(),
    )
    .await;
    assert_eq!(again["recovered"], true);
    let mut seen = Vec::new();
    for _ in 0..3 {
        seen.push(next_json(&mut third).await);
    }
    assert_eq!(
        seen.iter().map(|f| f["data"].clone()).collect::<Vec<_>>(),
        [1, 2, 3].map(Value::from)
    );
    // Cut after the second frame: the next connection gets the third only.
    let kept = seen.get(1).unwrap()["offset"].as_str().unwrap().to_owned();
    drop(third);
    listed(&a.server, 0).await;
    let (mut fourth, last) =
        join_session(a.address, &[], Some(&token_of(&again)), Some(&kept)).await;
    assert_eq!(last["offset"], kept.as_str());
    assert_eq!(next_json(&mut fourth).await["data"], 3);
    settle(&a, &mut [&mut fourth]).await;
}

/// Third review, 1: what a hook emits to its own client counts against the whole send queue, not a quarter of it.
#[tokio::test]
async fn what_a_hook_emits_may_fill_the_whole_send_queue() {
    let make = |limit: usize| {
        let registry = Arc::new(crate::rooms::Registry::new());
        let parts = tungstenite::http::Request::new(()).into_parts().0;
        let id = ClientId::parse(&"0".repeat(32)).unwrap();
        WsClient::new(id, parts, limit, registry, None)
    };
    let (client, mut outbox, _queued) = make(1000);
    for _ in 0..2 {
        client.emit("snapshot", "x".repeat(300)).await.unwrap();
    }
    client.release(std::collections::HashSet::new(), None);
    assert!(outbox.try_recv().is_ok());
    assert!(outbox.try_recv().is_ok());
    // Over the whole queue, the client is too slow.
    let (client, _outbox, _queued) = make(1000);
    for _ in 0..2 {
        client.emit("snapshot", "x".repeat(300)).await.unwrap();
    }
    let error = client.emit("snapshot", "x".repeat(600)).await.unwrap_err();
    assert_eq!(
        error.downcast_ref::<WsSendError>(),
        Some(&WsSendError::QueueFull)
    );
}

/// Third review, 2: a room that a connect hook leaves is not brought back by the stored session; a join after the
/// leave wins.
#[tokio::test]
async fn a_room_left_in_a_hook_stays_left() {
    let spy = Spy::new(100);
    let a = recovering(&MemoryBroker::new(), &spy).await;
    let (first, session) = join_session(a.address, &[("x-room", "secret")], None, None).await;
    drop(first);
    listed(&a.server, 0).await;
    let headers = [("x-leave", "secret")];
    let (mut second, again) =
        join_session(a.address, &headers, Some(&token_of(&session)), Some("0-0")).await;
    assert_eq!(again["recovered"], true);
    assert_eq!(
        ask(&mut second, "me", Value::Null).await["data"]["rooms"],
        json!([])
    );
    a.server.to("secret").emit("private", 1).await.unwrap();
    settle(&a, &mut [&mut second]).await;
    drop(second);
    listed(&a.server, 0).await;
    let headers = [("x-leave", "secret"), ("x-rejoin", "secret")];
    let (mut third, back) =
        join_session(a.address, &headers, Some(&token_of(&again)), Some("0-0")).await;
    assert_eq!(back["recovered"], true);
    // The barrier of `settle` is replayed first.
    assert_eq!(next_json(&mut third).await["event"], "barrier");
    assert_eq!(
        ask(&mut third, "me", Value::Null).await["data"]["rooms"],
        json!(["secret"])
    );
}

/// Third review, 4: the task that writes the mark does not clear an emission that failed a moment ago.
#[tokio::test]
async fn a_recent_failure_is_not_cleared_by_the_mark_task() {
    let spy = Spy::new(100);
    let config = Recovery::new(spy.clone())
        .max_disconnection(Duration::from_millis(100))
        .log_pause(Duration::from_millis(50));
    let runtime = Arc::new(Runtime::new(config));
    let entry = || encode_entry(&Audience::default(), r#"{"event":"a","data":1}"#).unwrap();
    spy.fail_append.store(true, Ordering::SeqCst);
    assert!(runtime.append(entry()).await.is_none());
    // Almost the lifetime (a second and a tenth) later, with the store still down, another emission fails.
    tokio::time::sleep(Duration::from_millis(1060)).await;
    assert!(runtime.append(entry()).await.is_none());
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(runtime.unlogged() > 0);
    // Once the store answers, the mark is written and the count goes to zero.
    spy.fail_append.store(false, Ordering::SeqCst);
    timeout(PATIENCE, async {
        while runtime.unlogged() > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

/// Third review, smaller: a frame at or below the offset the page named in its hello is not sent again when the
/// broker delivers it late.
#[tokio::test]
async fn a_late_envelope_below_the_hello_offset_is_dropped() {
    let (hold, spy) = (Arc::new(AtomicBool::new(false)), Spy::new(100));
    let late = Late {
        broker: MemoryBroker::new(),
        hold: hold.clone(),
    };
    let make = || WsAdapter::new("/ws").broker(late.clone());
    let a = node_with(Some(make()), Some(recovery(&spy))).await;
    let b = node_with(Some(make()), Some(recovery(&spy))).await;
    let (client, session) = join_session(b.address, &[], None, None).await;
    drop(client);
    listed(&b.server, 0).await;
    hold.store(true, Ordering::SeqCst);
    a.server.broadcast("order", 1).await.unwrap();
    // The page already has the emission: it names its offset.
    let seen = spy.position().await.unwrap().to_string();
    let (mut client, again) =
        join_session(b.address, &[], Some(&token_of(&session)), Some(&seen)).await;
    assert_eq!(again["recovered"], true);
    hold.store(false, Ordering::SeqCst);
    settle(&a, &mut [&mut client]).await;
}

/// Fourth review, 2: the room set aside for the replay lowers what the hook's frames may fill, and a replay that no
/// longer fits gets less budget, so that both together never pass `max_send_queue`.
#[tokio::test]
async fn held_frames_and_the_replay_share_the_send_queue() {
    let make = || {
        let registry = Arc::new(crate::rooms::Registry::new());
        let parts = tungstenite::http::Request::new(()).into_parts().0;
        let id = ClientId::parse(&"0".repeat(32)).unwrap();
        WsClient::new(id, parts, 10_000, registry, None)
    };
    let (client, _outbox, _queued) = make();
    for _ in 0..5 {
        client.emit("snapshot", "x".repeat(900)).await.unwrap();
    }
    assert_eq!(client.reserve_replay(), 2500);
    // What is set aside for the replay is no longer free for the hook: without it, six more frames would fit.
    let mut fitted = 0;
    let error = loop {
        match client.emit("snapshot", "x".repeat(900)).await {
            Ok(()) => fitted += 1,
            Err(error) => break error,
        }
    };
    assert!(fitted <= 3, "{fitted}");
    assert_eq!(
        error.downcast_ref::<WsSendError>(),
        Some(&WsSendError::QueueFull)
    );
    // With more already held, the replay gets less.
    let (client, _outbox, _queued) = make();
    for _ in 0..8 {
        client.emit("snapshot", "x".repeat(900)).await.unwrap();
    }
    assert!(client.reserve_replay() < 2000);
}

/// Fourth review: a restored room is not joined again when the client has left it.
#[tokio::test]
async fn a_restored_room_that_was_left_is_not_joined() {
    let spy = Spy::new(100);
    let a = recovering(&MemoryBroker::new(), &spy).await;
    let (_client, _) = join_session(a.address, &[], None, None).await;
    let server_side = a.server.clients().pop().unwrap();
    crate::client::locked(&server_side.inner.state)
        .left
        .insert("r".into());
    server_side.rejoin("r".into(), None);
    assert!(server_side.rooms().is_empty());
    server_side.join("r");
    assert_eq!(server_side.rooms().len(), 1);
}
