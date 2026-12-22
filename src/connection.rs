//! One open socket: reading frames, running handlers, writing replies, and the limits around all of it.
//!
//! A connection is two tasks. The writer owns the sending half of the socket and writes what the queue of the
//! [`WsClient`] holds. The connection task reads frames and runs the handlers, each in a task of its own, so that a
//! client that leaves does not cancel a handler and a handler that panics does not end the connection.
//!
//! The connection stops reading while as many handlers run as `max_concurrent_messages` allows, so a client cannot
//! have more of its messages in memory than that. What the client is sent waits in the queue of the writer, which
//! holds a limited number of bytes: a client that reads too slowly is disconnected.

use std::{
    collections::HashSet,
    sync::{Arc, atomic::AtomicUsize},
    time::Duration,
};

use axum::{
    body::Bytes,
    extract::ws::{CloseFrame, Message, Utf8Bytes, WebSocket, close_code},
    http::request::Parts,
};
use futures_util::{
    SinkExt, StreamExt,
    stream::{FuturesUnordered, SplitSink, SplitStream},
};
use pravel::{
    ArgumentsHost, BadRequestException, Exception, ExceptionBody, GuardRejection, Handshake,
    Pipeline, Value,
};
use serde::Deserialize;
use serde_json::json;
use tokio::{
    sync::{mpsc, watch},
    task::{JoinError, JoinHandle},
    time::{Instant, Interval, interval_at, sleep, timeout},
};

use crate::{
    ClientId, WsClient,
    adapter::{Phase, Routes, Shared},
    client::{encode, frame_cost},
    gateway::{WsArgs, WsException, forbidden, reply_value},
    recovery::{
        Hello, Missed, Offset, Runtime, Saved, SessionKey, Stored, recover_event, session_event,
    },
};

/// How long the closing handshake may take, for the writer to flush and for the client to answer.
const CLOSE_WAIT: Duration = Duration::from_secs(5);

/// What clients get for a handler that panicked, and when the exception itself cannot be encoded.
const INTERNAL_ERROR_FRAME: &str =
    r#"{"event":"exception","data":{"status":"error","message":"Internal server error"}}"#;

/// What a pipeline made of a message: the text to send if any, or the text of the `exception` event.
type Handled = Result<Option<Utf8Bytes>, Utf8Bytes>;

/// A text frame as a client sends it. A missing `data` is `null`, as `undefined` is in NestJS.
#[derive(Deserialize)]
struct Incoming {
    event: String,
    #[serde(default)]
    data: Value,
}

/// How the connection ended, which decides what is left to do with the socket and with the session.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Ending {
    /// The client closed or vanished: only what is queued is left to write. `on_purpose` is set when it closed with
    /// the normal code or none, as `socket.close()` does, and clear when it vanished or went away (a page reload
    /// closes with 1001).
    Peer { on_purpose: bool },
    /// This side sends a close frame with this code and reason: the client is given time to answer.
    Ours(u16, &'static str),
    /// The socket is dropped at once: a slow or silent client, or the end of the grace period.
    Abort,
}

impl Ending {
    /// Tells whether the session is removed instead of kept: the client or the server closed the connection on
    /// purpose, for a normal end or a policy reason (MN-K9).
    fn forgets_session(self) -> bool {
        match self {
            Self::Peer { on_purpose } => on_purpose,
            Self::Ours(code, _) => {
                code == close_code::POLICY || code == close_code::SIZE || code == close_code::NORMAL
            }
            Self::Abort => false,
        }
    }
}

/// What the first frame and the store decided before the hooks ran, when recovery is on.
struct Resume {
    /// A first frame that was not the hello, to handle as a message once the hooks have run.
    first: Option<Utf8Bytes>,
    /// The session the client presented, taken from the store.
    stored: Option<Stored>,
    /// The highest offset the client saw.
    offset: Option<Offset>,
}

/// Returns the code and reason of a close that tells the client the server goes away: with recovery the client is
/// told to reconnect.
fn going(shared: &Shared) -> (u16, &'static str) {
    match shared.server.recovery() {
        Some(_) => (close_code::RESTART, "Service Restart"),
        None => (close_code::AWAY, "Going Away"),
    }
}

/// Resolves when the grace period is over: the socket must be dropped.
async fn dead(phase: &mut watch::Receiver<Phase>) {
    // A closed channel means the adapter is gone, which is the same thing.
    let _ = phase
        .wait_for(|phase| matches!(phase, Phase::Dead | Phase::Done))
        .await;
}

/// Serves one client from the upgrade until the socket is gone. `alive` is dropped last, which tells a shutdown
/// that this connection has ended.
pub(crate) async fn run(
    socket: WebSocket,
    shared: Arc<Shared>,
    handshake: Parts,
    alive: mpsc::Sender<()>,
) {
    let Some(routes) = shared.routes.get() else {
        return;
    };
    let (sink, mut stream) = socket.split();
    let recovery = shared.server.recovery().cloned();
    let fresh = shared.server.next_id();
    let registry = shared.server.registry.clone();
    let (client, outbox, queued) = WsClient::new(
        fresh,
        handshake,
        shared.config.send_queue,
        registry.clone(),
        recovery.clone(),
    );
    let writer = tokio::spawn(write_loop(sink, outbox, queued));
    registry.add(&client);
    let mut watcher = shared.phase.subscribe();
    let mut accepted = false;
    let ending = tokio::select! {
        ending = lifecycle(&shared, routes, &client, &mut stream, fresh, &mut accepted) => ending,
        () = dead(&mut watcher) => Ending::Abort,
    };
    // The session is saved before the close frame goes out, so that a client that reconnects at once finds it.
    if let Some(recovery) = recovery.as_ref().filter(|_| accepted) {
        if ending.forgets_session() {
            recovery.forget(&client).await;
        } else if recovery.keep(&client).await == Saved::Superseded {
            // The connection that took the session over came before this one noticed: its disconnect hook knows.
            client.mark_replaced();
        }
    }
    if let Ending::Ours(code, reason) = ending {
        send_close(&client, code, reason);
    }
    finish(&client, writer, &mut stream, ending).await;
    registry.remove(&client);
    if accepted {
        tokio::select! {
            _ = run_hooks(&shared, &routes.disconnection, &client, "disconnect") => {}
            () = dead(&mut watcher) => {}
        }
    }
    drop(alive);
}

/// Runs a connection from its first frame to its end: the hello when recovery is on, the connect hooks, the start
/// of the session, and the messages. `accepted` is set once the hooks have accepted the client.
async fn lifecycle(
    shared: &Shared,
    routes: &Routes,
    client: &WsClient,
    stream: &mut SplitStream<WebSocket>,
    fresh: ClientId,
    accepted: &mut bool,
) -> Ending {
    let recovery = shared.server.recovery();
    let resume = match recovery {
        Some(recovery) => match begin(shared, recovery, client, stream).await {
            Ok(resume) => resume,
            Err(ending) => return ending,
        },
        None => Resume {
            first: None,
            stored: None,
            offset: None,
        },
    };
    if !run_hooks(shared, &routes.connection, client, "connection").await {
        return Ending::Ours(close_code::POLICY, "Forbidden resource");
    }
    *accepted = true;
    match recovery {
        Some(recovery) => {
            start_session(
                shared,
                recovery,
                client,
                resume.stored,
                fresh,
                resume.offset,
            )
            .await;
        }
        None => client.release(HashSet::new(), None),
    }
    serve(shared, routes, client, stream, resume.first).await
}

/// Waits for the first frame of a connection with recovery on, and takes the session it names from the store
/// (MN-K1, MN-K2). Pings and pongs do not count. Fails with how the connection ends when the client is gone, sends
/// too much, or the server shuts down before the hello came.
async fn begin(
    shared: &Shared,
    recovery: &Runtime,
    client: &WsClient,
    stream: &mut SplitStream<WebSocket>,
) -> Result<Resume, Ending> {
    let mut phase = shared.phase.subscribe();
    let first = async {
        loop {
            match stream.next().await {
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                Some(Ok(Message::Text(text))) => return Ok(read_hello(text)),
                Some(Ok(Message::Binary(_))) => return Ok(Hello::Other(None)),
                Some(Ok(Message::Close(_))) | None => {
                    return Err(Ending::Peer { on_purpose: false });
                }
                Some(Err(error)) => return Err(failed(&error)),
            }
        }
    };
    let hello = tokio::select! {
        hello = timeout(recovery.config.hello_timeout, first) => hello.unwrap_or(Ok(Hello::Other(None)))?,
        _ = phase.wait_for(|phase| *phase != Phase::Open) => {
            let (code, reason) = going(shared);
            return Err(Ending::Ours(code, reason));
        }
    };
    let (key, offset, first) = match hello {
        Hello::Recover { token, offset } => (token, offset, None),
        Hello::Other(first) => (None, None, first),
    };
    let stored = match key {
        Some(key) => recovery.take(&key, client.handshake()).await,
        None => None,
    };
    if let Some(stored) = &stored {
        // The connection takes the id of the session, but does not hold it before the hooks have accepted it.
        client.inner.registry.retarget(client, stored.id);
    }
    Ok(Resume {
        first,
        stored,
        offset,
    })
}

/// Tells how a connection ends after a socket error: with 1009 for a frame that is too large, and as vanished
/// otherwise.
fn failed(error: &axum::Error) -> Ending {
    if error.to_string().contains("Space limit exceeded") {
        return Ending::Ours(close_code::SIZE, "Message too big");
    }
    tracing::debug!("a socket failed: {error}");
    Ending::Peer { on_purpose: false }
}

/// Reads a first frame: the `pravel:recover` hello, or anything else.
fn read_hello(text: Utf8Bytes) -> Hello {
    /// The data of a hello.
    #[derive(Deserialize, Default)]
    struct Data {
        #[serde(default)]
        token: Option<String>,
        #[serde(default)]
        offset: Option<String>,
    }
    match serde_json::from_str::<Incoming>(text.as_str()) {
        Ok(Incoming { event, data }) if event == recover_event() => {
            let data: Data = serde_json::from_value(data).unwrap_or_default();
            Hello::Recover {
                token: data.token.as_deref().and_then(SessionKey::parse),
                offset: data.offset.as_deref().and_then(Offset::parse),
            }
        }
        _ => Hello::Other(Some(text)),
    }
}

/// Decides, once the hooks have accepted the connection, whether the session the client presented is restored, and
/// starts the new one: stores it, tells the client its token, replays what it missed and lets the held frames
/// through (MN-K4 to MN-K9).
///
/// A client that recovers is replayed from its offset, never from before its session started or before it joined a
/// room. One that does not is brought to the current position of the log, which `pravel:session` tells it. The
/// session is stored once; when that fails the client gets no token.
async fn start_session(
    shared: &Shared,
    recovery: &Runtime,
    client: &WsClient,
    stored: Option<Stored>,
    fresh: ClientId,
    offset: Option<Offset>,
) {
    let registry = &client.inner.registry;
    let mut replay = None;
    let mut position = None;
    match stored {
        Some(stored) if stored.identity == client.identity() => {
            // The connection this one replaces, on this node, stops: it must not receive the same events twice.
            if let Some(old) = registry.claim(client) {
                old.mark_replaced();
                old.abort();
            }
            // Rooms the hooks joined that the session did not have count from now.
            position = recovery.position().await;
            client.resume_session(&stored, position.unwrap_or_else(|| recovery.latest()));
            let budget = client.reserve_replay();
            let frame_limit = shared.config.frame_limit();
            let missed = recovery
                .missed(client, stored.start, offset, budget, frame_limit)
                .await;
            if let Missed::Frames { frames, from } = missed {
                replay = Some((frames, from));
            }
        }
        Some(_) => {
            // Another identity: a session of somebody else, or the hooks did not set the identity it was saved with.
            registry.retarget(client, fresh);
            registry.claim(client);
        }
        None => {}
    }
    let recovered = replay.is_some();
    let replay_from = replay.as_ref().map(|(_, from)| *from);
    // Where the client stands before the frames that follow: the offset the replay started from, or, for a client
    // that is not replayed, the current position of the log.
    let (frames, stands) = match replay {
        Some((frames, from)) => (frames, Some(from)),
        None if position.is_some() => (Vec::new(), position),
        None => (Vec::new(), recovery.position().await),
    };
    if let Some(position) = stands.filter(|_| !recovered) {
        client.begin_session(position);
    }
    let token = store_session(recovery, client).await;
    client.set_recovered(recovered);
    let hello = json!({
        "id": client.id(),
        "token": token.as_ref().map(SessionKey::as_str),
        "recovered": recovered,
        "offset": stands.map(|stands| stands.to_string()),
    });
    // These go out at once; whatever the hooks or other emissions sent waits behind them.
    if let Ok(frame) = encode(&session_event(), &hello) {
        let _ = client.push_text(frame);
    }
    client.settle_replay(&frames);
    let replayed = frames.iter().map(|(offset, _)| *offset).collect();
    for (_, text) in frames {
        let _ = client.push_text(text);
    }
    client.release(replayed, replay_from);
}

/// Stores the session of a connection, once, and returns its token. A change of the session that waits meanwhile
/// (`leave`, `set_identity`) is written after it. Returns `None` when the session cannot be stored or the log has no
/// position: the client then gets no token.
async fn store_session(recovery: &Runtime, client: &WsClient) -> Option<SessionKey> {
    let _saving = client.inner.saving.clone().lock_owned().await;
    let Ok(key) = SessionKey::generate() else {
        tracing::warn!("no random bytes for a recovery token: this client cannot recover");
        return None;
    };
    if !client.started() || !recovery.insert(client, &key).await {
        return None;
    }
    client.set_session(key.clone());
    Some(key)
}

/// Writes the queue of the client to the socket until a close frame, or an error.
async fn write_loop(
    mut sink: SplitSink<WebSocket, Message>,
    mut outbox: mpsc::UnboundedReceiver<Message>,
    queued: Arc<AtomicUsize>,
) {
    while let Some(message) = outbox.recv().await {
        if let Message::Text(text) = &message {
            queued.fetch_sub(frame_cost(text), std::sync::atomic::Ordering::Relaxed);
        }
        let closing = matches!(message, Message::Close(_));
        let sent = sink.send(message).await;
        if closing {
            // Also sends the answer to a close frame of the client, which `send` may not have reached.
            let _ = sink.flush().await;
            return;
        }
        if sent.is_err() {
            return;
        }
    }
}

/// Reads and handles frames until the connection must end, and tells how.
async fn serve(
    shared: &Shared,
    routes: &Routes,
    client: &WsClient,
    stream: &mut SplitStream<WebSocket>,
    first: Option<Utf8Bytes>,
) -> Ending {
    let config = &shared.config;
    // The code that tells a client to reconnect, when it can recover.
    let going = going(shared);
    let mut phase = shared.phase.subscribe();
    let mut running = FuturesUnordered::new();
    let mut heartbeat = config
        .heartbeat
        .map(|period| interval_at(Instant::now() + period, period));
    let mut closing = *phase.borrow() != Phase::Open;
    // Whether anything came from the client since the last beat, and how many beats in a row had nothing.
    let (mut seen, mut silent) = (false, 0_u8);
    if let Some(text) = first {
        running.extend(start(shared, routes, client, &text));
    }
    loop {
        if closing && running.is_empty() {
            return Ending::Ours(going.0, going.1);
        }
        let can_read = !closing && running.len() < config.max_concurrent;
        tokio::select! {
            biased;
            Some(joined) = running.next(), if !running.is_empty() => {
                seen = true;
                deliver(client, settle(joined));
            }
            () = client.aborted() => return Ending::Abort,
            (code, reason) = client.ended() => return Ending::Ours(code, reason),
            changed = phase.changed() => match changed.map(|()| *phase.borrow_and_update()) {
                Ok(Phase::Closing) => closing = true,
                Ok(Phase::Open) => {}
                Ok(Phase::Dead | Phase::Done) | Err(_) => return Ending::Abort,
            },
            () = beat(&mut heartbeat) => {
                silent = if std::mem::take(&mut seen) || !running.is_empty() { 0 } else { silent + 1 };
                if silent >= 2 {
                    tracing::debug!("a client answered no ping and is disconnected");
                    return Ending::Abort;
                }
                // A client that is gone shows in the next read or beat.
                let _ = client.send_control(Message::Ping(Bytes::new()));
            }
            frame = stream.next(), if can_read => match frame {
                Some(Ok(Message::Text(text))) => {
                    seen = true;
                    running.extend(start(shared, routes, client, &text));
                }
                Some(Ok(Message::Close(frame))) => {
                    let on_purpose = frame.is_none_or(|frame| frame.code == close_code::NORMAL);
                    return Ending::Peer { on_purpose };
                }
                None => return Ending::Peer { on_purpose: false },
                // Pings are answered by the socket; binary frames have no meaning for a gateway.
                Some(Ok(_)) => seen = true,
                Some(Err(error)) => return failed(&error),
            },
        }
    }
}

/// Resolves at the next beat of the heartbeat, never when there is none.
async fn beat(heartbeat: &mut Option<Interval>) {
    match heartbeat {
        Some(interval) => {
            interval.tick().await;
        }
        None => std::future::pending().await,
    }
}

/// Starts the handler of a text frame. Returns `None`, with a debug message, for a frame that is not
/// `{ "event": string, "data": any }` or names an event nothing handles.
fn start(
    shared: &Shared,
    routes: &Routes,
    client: &WsClient,
    text: &Utf8Bytes,
) -> Option<JoinHandle<Handled>> {
    let Ok(Incoming { event, data }) = serde_json::from_str(text.as_str()) else {
        tracing::debug!("a text frame that is not an event was ignored");
        return None;
    };
    let Some(pipeline) = routes.messages.get(event.as_str()) else {
        tracing::debug!("a message for an event nothing handles was ignored");
        return None;
    };
    let args = WsArgs::new(client.clone(), event, data);
    Some(spawn(pipeline, args, shared.config.include_cause, false))
}

/// Runs a pipeline in a task of its own, which a panic or a departed client cannot cancel.
/// Guards of the task read the handshake; `left` tells them that the connection has ended.
fn spawn(
    pipeline: &Arc<Pipeline>,
    args: WsArgs,
    include_cause: bool,
    left: bool,
) -> JoinHandle<Handled> {
    let head = args.get_client().handshake_head();
    let host = ArgumentsHost::custom("ws", args);
    host.set_extension(GuardRejection(forbidden));
    host.set_extension(if left {
        Handshake::left(head)
    } else {
        Handshake::new(head)
    });
    tokio::spawn(handle(pipeline.clone(), host, include_cause))
}

/// Runs the pipeline and turns what comes out into text for the client.
async fn handle(pipeline: Arc<Pipeline>, host: ArgumentsHost, include_cause: bool) -> Handled {
    let outcome = match pipeline.dispatch(host.clone()).await {
        Ok(reply) => reply_value(reply),
        Err(error) => Err(error),
    };
    match outcome {
        Ok(value) => Ok(value.map(|value| Utf8Bytes::from(value.to_string()))),
        Err(error) => Err(exception_frame(&error, &host, include_cause)),
    }
}

/// Builds the `exception` event for an error no filter handled.
///
/// A `WsException` with JSON of an object or array is sent as it is. A message is sent as
/// `{ "status": "error", "message": .. }`, with the event and data that caused it as `cause` unless the adapter
/// turned that off. A `BadRequestException`, which is what pipes and decoders raise, is sent the same way with its
/// text. Anything else is logged and hidden behind "Internal server error".
fn exception_frame(error: &Exception, host: &ArgumentsHost, include_cause: bool) -> Utf8Bytes {
    let message = match error
        .downcast_ref::<WsException>()
        .map(WsException::get_error)
    {
        Some(ExceptionBody::Json(body @ (Value::Object(_) | Value::Array(_)))) => {
            return event_frame(body.clone());
        }
        Some(ExceptionBody::Json(other)) => other.clone(),
        Some(ExceptionBody::Message(text)) => Value::String(text.clone()),
        None => match error.downcast_ref::<BadRequestException>() {
            Some(bad) => Value::String(bad.to_string()),
            None => {
                tracing::error!("unhandled exception in a gateway: {error:?}");
                Value::String("Internal server error".to_owned())
            }
        },
    };
    let data = match (include_cause, host.switch_to_custom::<WsArgs>()) {
        (true, Ok(args)) => {
            let cause = json!({ "pattern": args.get_pattern(), "data": args.get_data() });
            json!({ "status": "error", "message": message, "cause": cause })
        }
        _ => json!({ "status": "error", "message": message }),
    };
    event_frame(data)
}

/// Encodes the `exception` event.
fn event_frame(data: Value) -> Utf8Bytes {
    encode("exception", &data).unwrap_or_else(|_| Utf8Bytes::from_static(INTERNAL_ERROR_FRAME))
}

/// Replaces the result of a task that panicked or was cancelled by the internal error.
fn settle(joined: Result<Handled, JoinError>) -> Handled {
    joined.unwrap_or_else(|error| {
        let what = if error.is_panic() {
            "panicked"
        } else {
            "was cancelled"
        };
        tracing::error!("a gateway handler {what}");
        Err(Utf8Bytes::from_static(INTERNAL_ERROR_FRAME))
    })
}

/// Queues what a handler produced. A client that is gone or too slow shows elsewhere.
fn deliver(client: &WsClient, handled: Handled) {
    if let Ok(Some(text)) | Err(text) = handled {
        let _ = client.push_text(text);
    }
}

/// Runs the handlers of a connection event, one after the other. Returns `false` at the first `connection` handler
/// that fails, after sending the client its `exception` event. A `disconnect` handler that fails is logged, and the
/// others still run: each has its own cleanup to do, and the client is gone.
async fn run_hooks(
    shared: &Shared,
    pipelines: &[Arc<Pipeline>],
    client: &WsClient,
    event: &'static str,
) -> bool {
    for pipeline in pipelines {
        let args = WsArgs::new(client.clone(), event, Value::Null);
        // What the hook returns is not sent, as with `handleConnection`.
        if let Err(text) = settle(
            spawn(
                pipeline,
                args,
                shared.config.include_cause,
                event == "disconnect",
            )
            .await,
        ) {
            if event == "disconnect" {
                tracing::warn!("a disconnect hook failed: {text}");
                continue;
            }
            deliver(client, Err(text));
            return false;
        }
    }
    true
}

/// Queues a close frame.
fn send_close(client: &WsClient, code: u16, reason: &'static str) {
    let frame = CloseFrame {
        code,
        reason: Utf8Bytes::from_static(reason),
    };
    // A client that is gone needs no close frame.
    let _ = client.send_control(Message::Close(Some(frame)));
}

/// Lets the writer flush and, after a close frame of ours, gives the client time to answer, before the socket goes.
async fn finish(
    client: &WsClient,
    mut writer: JoinHandle<()>,
    stream: &mut SplitStream<WebSocket>,
    ending: Ending,
) {
    if ending == Ending::Abort {
        writer.abort();
        return;
    }
    // Ends the writer when it has not met a close frame yet; does nothing when it has.
    let _ = client.send_control(Message::Close(None));
    if timeout(CLOSE_WAIT, &mut writer).await.is_err() {
        writer.abort();
        return;
    }
    if matches!(ending, Ending::Ours(close_code::SIZE, _)) {
        // The rest of a frame that is too large cannot be read: the socket library ends the stream at the error.
        // Dropping the socket with bytes unread resets the connection, and a reset that arrives before the client
        // has read the close frame takes it away. So the socket is held for a while.
        sleep(CLOSE_WAIT).await;
    } else if matches!(ending, Ending::Ours(..)) {
        let drained = async { while stream.next().await.is_some_and(|frame| frame.is_ok()) {} };
        let _ = timeout(CLOSE_WAIT, drained).await;
    }
}
