//! Connected clients, and the server that knows all of them.

use std::{
    collections::{HashMap, HashSet, hash_map::RandomState},
    error::Error,
    fmt,
    hash::{BuildHasher, Hasher},
    sync::{
        Arc, Mutex, MutexGuard, OnceLock, PoisonError,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

use tokio::time::Instant;

use axum::{
    extract::ws::{Message, Utf8Bytes, close_code},
    http::request::Parts,
};
use pravel::Result;
use serde::Serialize;
use tokio::sync::{Notify, mpsc};

use crate::{
    broker::Cluster,
    recovery::{Offset, Runtime, SessionKey, Stored},
    rooms::Registry,
};

/// What a queued text frame costs besides its text: the entry in the queue.
pub(crate) const FRAME_OVERHEAD: usize = 64;

/// Why a frame was not queued for a client, or an emission was not made.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum WsSendError {
    /// The client is gone.
    ClientGone,
    /// The client reads slower than frames are sent. It is disconnected, because waiting for it would hold up the
    /// sender, and queueing more would use memory without end.
    QueueFull,
    /// The emission names more rooms, clients or identities than the nodes accept (1,024 of each, with names of at
    /// most 1,024 bytes). Nothing was delivered.
    InvalidTargets,
    /// The frame of an emission to other nodes or to the log is larger than they take (see
    /// `WsAdapter::max_node_payload`). Nothing was delivered.
    TooLarge,
}

impl fmt::Display for WsSendError {
    /// Describes the reason.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::ClientGone => "the client is gone",
            Self::QueueFull => "the client reads too slowly and is disconnected",
            Self::InvalidTargets => "the emission names too many or too long targets",
            Self::TooLarge => "the frame is larger than other nodes and the log take",
        })
    }
}

impl Error for WsSendError {}

/// The id of a client: unique across servers and restarts, so that several nodes can name the same clients. It is
/// not a secret: do not use it to authenticate. Displayed and serialized as 32 hexadecimal digits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ClientId {
    /// Tells the server that gave the id.
    node: u64,
    /// Counts the clients of that server.
    sequence: u64,
}

impl fmt::Display for ClientId {
    /// Writes the node and the sequence as hexadecimal.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:016x}{:016x}", self.node, self.sequence)
    }
}

impl ClientId {
    /// Reads the 32 hexadecimal digits of `Display`. Returns `None` for anything else.
    pub(crate) fn parse(text: &str) -> Option<Self> {
        /// Reads 16 hexadecimal digits; `from_str_radix` alone also takes a sign.
        fn half(text: &str) -> Option<u64> {
            let plain = text.len() == 16 && text.bytes().all(|byte| byte.is_ascii_hexdigit());
            plain.then(|| u64::from_str_radix(text, 16).ok()).flatten()
        }
        Some(Self {
            node: half(text.get(..16)?)?,
            sequence: half(text.get(16..)?)?,
        })
    }
}

impl Serialize for ClientId {
    /// Serializes the text of `Display`.
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

/// Returns a number that differs between servers and between runs: the standard hasher is seeded randomly for each
/// one, and the process and the time add to it.
fn random_node() -> u64 {
    let mut hasher = RandomState::new().build_hasher();
    hasher.write_u32(std::process::id());
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    hasher.write_u128(now.map_or(0, |elapsed| elapsed.as_nanos()));
    hasher.finish()
}

/// Returns a random number, for delays that spread clients out. Not for secrets.
pub(crate) fn random_u64() -> u64 {
    RandomState::new().build_hasher().finish()
}

/// Locks a mutex and ignores poison: what the crate keeps under a lock is consistent after every step.
pub(crate) fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What a client has joined and who it is, which the index of its server mirrors. Each room has the position of
/// the log at which the client joined it, once that is known: nothing before it is replayed.
#[derive(Default)]
pub(crate) struct State {
    pub(crate) rooms: HashMap<Arc<str>, Option<Offset>>,
    pub(crate) identity: Option<Arc<str>>,
    /// The position of the log at which the identity was set, once it is known.
    pub(crate) identity_from: Option<Offset>,
    /// The position of the log at the start of the session; nothing before it is replayed to the client.
    pub(crate) start: Option<Offset>,
    /// Rooms the client left before its session started, with recovery on: a session that is restored does not
    /// bring them back. A join afterwards removes the room from here.
    pub(crate) left: HashSet<Arc<str>>,
}

/// Frames that wait while the connection is accepted and its session starts, and what they weigh.
#[derive(Default)]
struct Held {
    frames: Vec<(Option<Offset>, Utf8Bytes)>,
    bytes: usize,
    /// What is set aside for the replay and `pravel:session`, which go out in front of the held frames.
    reserved: usize,
}

/// What `pravel:session` may weigh in the queue, set aside with the replay.
const SESSION_FRAME: usize = 1024;

/// Whether frames reach the client yet.
enum Gate {
    /// The connect hooks, and the start of the session, are not done: what is sent to the client waits, in order, so
    /// that `pravel:session` is the first frame it gets.
    Holding(Held),
    /// Frames are sent, except emissions that the page has already: those the replay sent, and those at or below
    /// the offset the page named in its hello (a late envelope of the broker brings them again). The offsets of the
    /// replay stay for the life of the connection: at most `max_replay` of them, 16 bytes each.
    Open {
        replayed: HashSet<Offset>,
        floor: Option<Offset>,
    },
}

/// The session of a connection with recovery on: its token, and when the store last confirmed it.
struct Live {
    key: SessionKey,
    confirmed: Instant,
}

/// What every handle of one client shares.
pub(crate) struct ClientInner {
    /// Changes once at most: a connection that took over a session takes its id.
    id: Mutex<ClientId>,
    /// Tells this connection from every other on this node, also from one that had the same id before it.
    pub(crate) key: u64,
    pub(crate) registry: Arc<Registry>,
    /// Recovery of the adapter, for the changes that are written to the session at once.
    pub(crate) recovery: Option<Arc<Runtime>>,
    pub(crate) state: Mutex<State>,
    handshake: Arc<Parts>,
    /// Frames for the writer of the connection.
    sender: mpsc::UnboundedSender<Message>,
    /// Bytes of text frames queued and not yet written.
    queued: Arc<AtomicUsize>,
    queue_limit: usize,
    /// Wakes the connection to drop the socket without a closing handshake.
    abort: Notify,
    /// Wakes the connection to end it with the code in `ending`.
    ended: Notify,
    ending: Mutex<Option<(u16, &'static str)>>,
    /// Held while the session of the client is written to the store, so that an older record never overwrites a
    /// newer one.
    pub(crate) saving: Arc<tokio::sync::Mutex<()>>,
    gate: Mutex<Gate>,
    session: Mutex<Option<Live>>,
    pub(crate) recovered: AtomicBool,
    replaced: AtomicBool,
    warned: AtomicBool,
}

/// One connected client (the `WebSocket` of `ws`). Cloning copies one `Arc`.
#[derive(Clone)]
pub struct WsClient {
    pub(crate) inner: Arc<ClientInner>,
}

/// Returns what a text frame counts for in the queue.
pub(crate) fn frame_cost(text: &Utf8Bytes) -> usize {
    FRAME_OVERHEAD + text.as_str().len()
}

/// Encodes `{ "event": event, "data": data }` as text. Fails when `data` cannot be serialized.
pub(crate) fn encode_text<T: Serialize + ?Sized>(
    event: &str,
    data: &T,
) -> serde_json::Result<String> {
    /// The frame as it goes over the wire.
    #[derive(Serialize)]
    struct Frame<'a, T: ?Sized> {
        event: &'a str,
        data: &'a T,
    }
    serde_json::to_string(&Frame { event, data })
}

/// Encodes `{ "event": event, "data": data }` for the queue of a client.
pub(crate) fn encode<T: Serialize + ?Sized>(
    event: &str,
    data: &T,
) -> serde_json::Result<Utf8Bytes> {
    encode_text(event, data).map(Utf8Bytes::from)
}

impl WsClient {
    /// Creates a client with the receiving end of its queue, and the counter its writer lowers.
    pub(crate) fn new(
        id: ClientId,
        handshake: Parts,
        queue_limit: usize,
        registry: Arc<Registry>,
        recovery: Option<Arc<Runtime>>,
    ) -> (Self, mpsc::UnboundedReceiver<Message>, Arc<AtomicUsize>) {
        let (sender, receiver) = mpsc::unbounded_channel();
        let queued = Arc::new(AtomicUsize::new(0));
        let inner = ClientInner {
            id: Mutex::new(id),
            key: registry.next_key(),
            registry,
            recovery,
            state: Mutex::default(),
            handshake: Arc::new(handshake),
            sender,
            queued: queued.clone(),
            queue_limit,
            abort: Notify::new(),
            ended: Notify::new(),
            ending: Mutex::new(None),
            saving: Arc::default(),
            gate: Mutex::new(Gate::Holding(Held::default())),
            session: Mutex::new(None),
            recovered: AtomicBool::new(false),
            replaced: AtomicBool::new(false),
            warned: AtomicBool::new(false),
        };
        (
            Self {
                inner: Arc::new(inner),
            },
            receiver,
            queued,
        )
    }

    /// Returns the id of the client, unique across servers and restarts (`client.id` of socket.io). It names the
    /// client; it is not a secret.
    ///
    /// With recovery on, the id of a connection that presented a session is that session's id while the
    /// `handle_connection` hooks run, and a new one if the session turns out not to be restorable once they have
    /// run (`recovered()` is `false` then). Do not keep it from inside the hooks beyond them without checking.
    pub fn id(&self) -> ClientId {
        *locked(&self.inner.id)
    }

    /// Sets the id. Only the index of the server does it, while it holds its lock.
    pub(crate) fn set_id(&self, id: ClientId) {
        *locked(&self.inner.id) = id;
    }

    /// Returns the HTTP request head of the upgrade, for headers and the peer address (`request` of `connection`
    /// in `ws`). The peer address is in its extensions as a `SocketAddr`.
    pub fn handshake(&self) -> &Parts {
        &self.inner.handshake
    }

    /// Returns the head of the upgrade for the [`pravel::Handshake`] of a message.
    pub(crate) fn handshake_head(&self) -> Arc<Parts> {
        self.inner.handshake.clone()
    }

    /// Sends `{ "event": event, "data": data }` (`client.send`). Fails when the data cannot be serialized, when the
    /// client is gone, and with [`WsSendError::QueueFull`] when it has too many bytes waiting: it is then
    /// disconnected.
    ///
    /// In a connect hook the frame waits until the hooks have accepted the client and, with recovery, its
    /// `pravel:session` has gone out, so that it comes after it. It counts against the whole `max_send_queue`.
    /// When a hook then refuses the client, the frame is dropped, although `emit` returned `Ok`: the client gets the
    /// `exception` event and the close, nothing else.
    pub async fn emit<T: Serialize>(&self, event: &str, data: T) -> Result<()> {
        Ok(self.send_text(encode(event, &data)?)?)
    }

    /// Ends the connection with a normal close (`client.close`): the connection stops reading at once, sends a close
    /// frame, waits a few seconds for the client's answer and drops the socket. Messages the client sends meanwhile
    /// are not handled. With recovery on the session is removed: a client the server closed does not come back to
    /// its rooms. Does nothing when the client is gone.
    pub async fn close(&self) {
        self.end_with(close_code::NORMAL, "");
    }

    /// Tells the connection to end with a close frame of this code.
    pub(crate) fn end_with(&self, code: u16, reason: &'static str) {
        *locked(&self.inner.ending) = Some((code, reason));
        self.inner.ended.notify_one();
    }

    /// Resolves with the code and reason of the end the connection was told to take, also if that was before the
    /// call.
    pub(crate) async fn ended(&self) -> (u16, &'static str) {
        loop {
            if let Some(ending) = *locked(&self.inner.ending) {
                return ending;
            }
            self.inner.ended.notified().await;
        }
    }

    /// Tells whether another connection took over the id of this one, here or on another node. Its disconnect hook
    /// still runs, because the node has to clean up what it kept for the connection; an application that tracks who
    /// is online must not mark the id as gone when this is `true`, because the new connection holds it:
    ///
    /// ```ignore
    /// async fn disconnected(self: Arc<Self>, client: WsClient) -> Result<()> {
    ///     // Frees what this connection held, but leaves the id online: the connection that replaced it has it.
    ///     self.buffers.remove(&client.id());
    ///     if !client.is_replaced() {
    ///         self.online.remove(&client.id());
    ///     }
    ///     Ok(())
    /// }
    /// ```
    pub fn is_replaced(&self) -> bool {
        self.inner.replaced.load(Ordering::Relaxed)
    }

    /// Notes that another connection took over the id.
    pub(crate) fn mark_replaced(&self) {
        self.inner.replaced.store(true, Ordering::Relaxed);
    }

    /// Sends a text frame to the client, unless it has too many bytes waiting. Until the client is accepted and its
    /// session has started, the frame waits and goes out after `pravel:session`, in the order it was sent.
    pub(crate) fn send_text(&self, text: Utf8Bytes) -> Result<(), WsSendError> {
        let mut gate = locked(&self.inner.gate);
        match &mut *gate {
            Gate::Open { .. } => {
                drop(gate);
                self.push_text(text)
            }
            Gate::Holding(held) => self.hold(held, None, text),
        }
    }

    /// Queues a text frame at once, whatever the gate says, unless the client has too many bytes waiting.
    pub(crate) fn push_text(&self, text: Utf8Bytes) -> Result<(), WsSendError> {
        let inner = &self.inner;
        let cost = frame_cost(&text);
        let queued = inner.queued.fetch_add(cost, Ordering::Relaxed) + cost;
        if queued > inner.queue_limit {
            inner.queued.fetch_sub(cost, Ordering::Relaxed);
            self.abort();
            return Err(WsSendError::QueueFull);
        }
        inner.sender.send(Message::Text(text)).map_err(|_| {
            inner.queued.fetch_sub(cost, Ordering::Relaxed);
            WsSendError::ClientGone
        })
    }

    /// Keeps a frame until the gate opens, unless that would put more bytes than the whole send queue waiting for
    /// the client (`max_send_queue`). The replay has a quarter of the queue of its own.
    fn hold(
        &self,
        held: &mut Held,
        offset: Option<Offset>,
        text: Utf8Bytes,
    ) -> Result<(), WsSendError> {
        let cost = frame_cost(&text);
        let waiting = self.inner.queued.load(Ordering::Relaxed);
        if held.bytes + held.reserved + cost + waiting > self.inner.queue_limit {
            self.abort();
            return Err(WsSendError::QueueFull);
        }
        held.bytes += cost;
        held.frames.push((offset, text));
        Ok(())
    }

    /// Sets aside the room for a replay and returns how many bytes it may weigh: a quarter of the send queue at
    /// most, and no more than what the frames held already leave. Frames held after this count against what is left.
    pub(crate) fn reserve_replay(&self) -> usize {
        let limit = self.inner.queue_limit;
        let mut gate = locked(&self.inner.gate);
        let Gate::Holding(held) = &mut *gate else {
            return limit / 4;
        };
        let used = held.bytes + self.inner.queued.load(Ordering::Relaxed) + SESSION_FRAME;
        let budget = (limit / 4).min(limit.saturating_sub(used));
        held.reserved = budget + SESSION_FRAME;
        budget
    }

    /// Lowers what was set aside to what the replay weighs, which is known now.
    pub(crate) fn settle_replay(&self, frames: &[(Offset, Utf8Bytes)]) {
        if let Gate::Holding(held) = &mut *locked(&self.inner.gate) {
            let bytes: usize = frames.iter().map(|(_, text)| frame_cost(text)).sum();
            held.reserved = bytes + SESSION_FRAME;
        }
    }

    /// Queues a frame of an emission, or holds it while the client is not accepted yet. `offset` is the position of
    /// the frame in the log, when it has one; a frame the replay sent already is dropped.
    pub(crate) fn send_frame(
        &self,
        text: &Utf8Bytes,
        offset: Option<Offset>,
    ) -> Result<(), WsSendError> {
        let mut gate = locked(&self.inner.gate);
        match &mut *gate {
            Gate::Open { replayed, floor } => {
                if offset.is_some_and(|offset| replayed.contains(&offset) || *floor >= Some(offset))
                {
                    return Ok(());
                }
                drop(gate);
                self.push_text(text.clone())
            }
            Gate::Holding(held) => self.hold(held, offset, text.clone()),
        }
    }

    /// Opens the gate: sends what was held, except emissions the page has already (`replayed`, and what is at or
    /// below `floor`, the offset the replay started from; MN-K5), and drops the later copies of those.
    pub(crate) fn release(&self, replayed: HashSet<Offset>, floor: Option<Offset>) {
        let mut gate = locked(&self.inner.gate);
        let Gate::Holding(held) = std::mem::replace(
            &mut *gate,
            Gate::Open {
                replayed: replayed.clone(),
                floor,
            },
        ) else {
            return;
        };
        for (offset, text) in held.frames {
            if offset.is_some_and(|offset| replayed.contains(&offset) || floor >= Some(offset)) {
                continue;
            }
            // A client that is gone or too slow shows elsewhere.
            let _ = self.push_text(text);
        }
    }

    /// Takes over the start of the session that was stored: its rooms with the positions they were joined at, and
    /// the position the identity counts from.
    ///
    /// A room that the hooks joined this time and the record does not have counts from `position`, the current
    /// position of the log, and not from the start of the old session: what was emitted to it before is not for
    /// this client.
    pub(crate) fn resume_session(&self, stored: &Stored, position: Offset) {
        {
            let mut state = locked(&self.inner.state);
            for (room, from) in &mut state.rooms {
                if from.is_none() && !stored.rooms.iter().any(|(stored, _)| stored == room) {
                    *from = Some(position);
                }
            }
        }
        for (room, from) in &stored.rooms {
            self.rejoin(room.clone(), *from);
        }
        locked(&self.inner.state).identity_from = stored.identity_from;
        self.begin_session(stored.start);
    }

    /// Starts the session at `position` of the log, unless it started already: what was joined or set before has
    /// counted from the start until now.
    pub(crate) fn begin_session(&self, position: Offset) {
        let mut state = locked(&self.inner.state);
        state.left.clear();
        let start = *state.start.get_or_insert(position);
        for from in state.rooms.values_mut() {
            from.get_or_insert(start);
        }
        if state.identity.is_some() {
            state.identity_from.get_or_insert(start);
        }
    }

    /// Tells whether the session has a start, which it has not when the log could not be read.
    pub(crate) fn started(&self) -> bool {
        locked(&self.inner.state).start.is_some()
    }

    /// Returns the token of the session of this connection.
    pub(crate) fn session(&self) -> Option<SessionKey> {
        locked(&self.inner.session)
            .as_ref()
            .map(|live| live.key.clone())
    }

    /// Gives the connection its session, which the store has just confirmed.
    pub(crate) fn set_session(&self, key: SessionKey) {
        *locked(&self.inner.session) = Some(Live {
            key,
            confirmed: Instant::now(),
        });
    }

    /// Notes that the store has confirmed the session now.
    pub(crate) fn confirm_session(&self) {
        if let Some(live) = locked(&self.inner.session).as_mut() {
            live.confirmed = Instant::now();
        }
    }

    /// Tells whether the store has not confirmed the session for longer than `lifetime`.
    pub(crate) fn session_lapsed(&self, lifetime: std::time::Duration) -> bool {
        locked(&self.inner.session)
            .as_ref()
            .is_some_and(|live| live.confirmed.elapsed() > lifetime)
    }

    /// Drops the session: the connection goes on without recovery.
    pub(crate) fn clear_session(&self) {
        *locked(&self.inner.session) = None;
    }

    /// Sets what `recovered` returns.
    pub(crate) fn set_recovered(&self, recovered: bool) {
        self.inner.recovered.store(recovered, Ordering::Relaxed);
    }

    /// Returns `true` the first time it is called, for a warning that one client needs once.
    pub(crate) fn warn_once(&self) -> bool {
        !self.inner.warned.swap(true, Ordering::Relaxed)
    }

    /// Queues a control frame, which never counts against the limit.
    pub(crate) fn send_control(&self, message: Message) -> Result<(), WsSendError> {
        self.inner
            .sender
            .send(message)
            .map_err(|_| WsSendError::ClientGone)
    }

    /// Ends a connection whose session another connection has taken over (MN-K9). The code tells the client to
    /// reconnect.
    pub(crate) fn supersede(&self) {
        self.mark_replaced();
        self.end_with(close_code::RESTART, "Session superseded");
    }

    /// Tells the connection to drop the socket now.
    pub(crate) fn abort(&self) {
        self.inner.abort.notify_one();
    }

    /// Resolves when [`abort`](Self::abort) was called, also if it was before the call.
    pub(crate) async fn aborted(&self) {
        self.inner.abort.notified().await;
    }
}

impl Default for WsServer {
    /// Creates a server without clients.
    fn default() -> Self {
        Self::new()
    }
}

/// The server, for broadcasting (`@WebSocketServer() server`). A provider: `WebSocketModule` exports it.
pub struct WsServer {
    /// Every client of this node, with its rooms and identity: sending to clients goes through this index.
    pub(crate) registry: Arc<Registry>,
    /// Tells this server from every other one, and from itself before a restart.
    node: u64,
    next_id: AtomicU64,
    /// Set when an adapter is attached, so that a second one is refused.
    attached: AtomicBool,
    /// The broker and recovery of the adapter, set when it is attached.
    pub(crate) cluster: OnceLock<Cluster>,
}

impl WsServer {
    /// Creates a server without clients. Normally `WebSocketModule` does it.
    pub fn new() -> Self {
        Self {
            registry: Arc::new(Registry::new()),
            node: random_node(),
            next_id: AtomicU64::new(0),
            attached: AtomicBool::new(false),
            cluster: OnceLock::new(),
        }
    }

    /// Returns the connected clients of this node (`server.clients`).
    pub fn clients(&self) -> Vec<WsClient> {
        self.registry.all()
    }

    /// Returns the recovery of the adapter, when it is on.
    pub(crate) fn recovery(&self) -> Option<&Arc<Runtime>> {
        self.cluster.get()?.recovery.as_ref()
    }

    /// Returns the part of the client ids that tells this server.
    pub(crate) fn node(&self) -> u64 {
        self.node
    }

    /// Marks the server as served by an adapter. Returns `false` when it was already.
    pub(crate) fn claim(&self) -> bool {
        !self.attached.swap(true, Ordering::Relaxed)
    }

    /// Returns the next client id.
    pub(crate) fn next_id(&self) -> ClientId {
        ClientId {
            node: self.node,
            sequence: self.next_id.fetch_add(1, Ordering::Relaxed),
        }
    }
}
