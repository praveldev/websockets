//! Connection recovery: sessions, the log of emissions, and the stores that keep them (`connectionStateRecovery`
//! of socket.io).
//!
//! A client that loses its connection reconnects, maybe to another node, with the token of its last session and the
//! highest offset it saw. The server takes the session out of the store, lets the `handle_connection` hooks
//! authenticate the new connection again, and gives the client its id and rooms back when it is the same user.

use std::{
    collections::{HashMap, VecDeque},
    fmt,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{
    body::Bytes,
    http::{
        header::{AUTHORIZATION, COOKIE, SEC_WEBSOCKET_PROTOCOL},
        request::Parts,
    },
};
use futures_util::future::join_all;
use pravel::BoxFuture;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::{
    sync::{Semaphore, watch},
    time::{Instant, sleep, timeout},
};

use crate::{
    ClientId, WsClient, WsServer, WsStoreError,
    adapter::Phase,
    broker::{GAP_MARK, Limiter, MAX_NAME_LEN, MAX_NAMES, decode_entry, with_offset},
};

/// The largest session a store is given, in bytes. A client with more rooms than fit cannot recover.
const MAX_SESSION: usize = 64 * 1024;

/// How long a call to the store may take before a connection goes on without its answer.
const STORE_WAIT: Duration = Duration::from_secs(5);

/// Returns the name of the event a page sends first, `<namespace>:recover`.
pub(crate) fn recover_event() -> String {
    format!("{}:recover", pravel::NAMESPACE)
}

/// Returns the name of the event the answer to the hello carries, `<namespace>:session`.
pub(crate) fn session_event() -> String {
    format!("{}:session", pravel::NAMESPACE)
}

/// How long emissions skip the log after it failed or was too slow, so that a store that is down does not slow
/// every emission down by its time limit.
const LOG_PAUSE: Duration = Duration::from_secs(5);

/// How many replays run at the same time; the others wait.
const REPLAYS: usize = 16;

/// How many entries a replay asks the store for at once.
const PAGE: usize = 100;

/// The position of an entry in the log: ordered by `major`, then `minor`. Written `"<major>-<minor>"` on the wire,
/// which is also the form of a Redis stream id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Offset {
    /// The first part, such as the milliseconds of a Redis stream id.
    pub major: u64,
    /// The second part, which tells entries of the same `major` apart.
    pub minor: u64,
}

impl Offset {
    /// The position before every entry: an empty log is at it, and a client that saw nothing.
    pub const ZERO: Self = Self { major: 0, minor: 0 };

    /// Reads `"<major>-<minor>"`. Returns `None` for anything else.
    pub fn parse(text: &str) -> Option<Self> {
        /// Reads decimal digits only: `u64::from_str` also takes a sign.
        fn digits(text: &str) -> Option<u64> {
            let plain = !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit());
            plain.then(|| text.parse().ok()).flatten()
        }
        let (major, minor) = text.split_once('-')?;
        Some(Self {
            major: digits(major)?,
            minor: digits(minor)?,
        })
    }
}

impl Serialize for Offset {
    /// Serializes the text of `Display`.
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for Offset {
    /// Reads the text of `Display`.
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        Self::parse(&text).ok_or_else(|| serde::de::Error::custom("not an offset"))
    }
}

impl fmt::Display for Offset {
    /// Writes `"<major>-<minor>"`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}", self.major, self.minor)
    }
}

/// What `read_after` found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Replay {
    /// The entries after the offset, oldest first; fewer than asked means there are no more.
    Entries(Vec<(Offset, Bytes)>),
    /// Entries after the offset were dropped: the client cannot be brought up to date.
    Gap,
}

/// The key of a session in the store: the recovery token itself, 22 characters of URL-safe base64. It is a secret
/// of the client: keep it out of logs.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct SessionKey(String);

impl SessionKey {
    /// Draws a token: 16 random bytes. Fails when the system has no random source.
    pub(crate) fn generate() -> Result<Self, getrandom::Error> {
        let mut bytes = [0_u8; 16];
        getrandom::fill(&mut bytes)?;
        Ok(Self(base64url(&bytes)))
    }

    /// Reads a token a client sent. Returns `None` unless it is 22 URL-safe characters, so that nothing else
    /// reaches a store as a key.
    pub(crate) fn parse(text: &str) -> Option<Self> {
        let plain = text.len() == 22
            && text
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_');
        plain.then(|| Self(text.to_owned()))
    }

    /// Returns the text of the key, for a store's key name.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for SessionKey {
    /// Hides the token.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SessionKey(..)")
    }
}

/// Encodes bytes as URL-safe base64 without padding.
fn base64url(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut text = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let bits = chunk
            .iter()
            .fold(0_u32, |bits, byte| bits << 8 | u32::from(*byte))
            << (8 * (3 - chunk.len()));
        for index in 0..=chunk.len() {
            let sextet = (bits >> (18 - 6 * index)) & 63;
            if let Some(byte) = ALPHABET.get(sextet as usize) {
                text.push(char::from(*byte));
            }
        }
    }
    text
}

/// What `refresh` found for one session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refreshed {
    /// The session exists: it was replaced by the new record and its expiry was set.
    Kept,
    /// The session was taken by [`take`](WsSessionStore::take): another connection has it now.
    Taken,
    /// The store has no record of the session: it expired, or the store lost its data. Nothing was written.
    Missing,
}

/// Keeps sessions and the log of emissions for connection recovery. Implement it for any shared store with
/// expiring keys and an ordered log. Records are opaque bytes; the crate encodes and checks them.
///
/// A session is single-use: the token that names it is spent by [`take`](Self::take), which leaves a tombstone in
/// its place. A connection keeps its session alive with [`refresh`](Self::refresh), which tells a session that was
/// taken from one the store does not know: the first ends the connection, because another one holds the session
/// now; the second is saved again, because a store that lost its data must not disconnect anybody.
pub trait WsSessionStore: Send + Sync + 'static {
    /// Stores a new session under `key`, which expires `ttl` after this call. Writes nothing when the store has a
    /// record under `key` already, a tombstone included. The server calls it once for each token it hands out; when
    /// it fails or is late, the client gets no token.
    fn insert(
        &self,
        key: &SessionKey,
        session: Bytes,
        ttl: Duration,
    ) -> BoxFuture<'_, Result<(), WsStoreError>>;
    /// Replaces the sessions that exist and sets their expiry to `ttl` after this call, in one step for the whole
    /// batch so that a store can pipeline it. Returns one answer for each session, in the order given. A session
    /// that does not exist is not created (`SET .. XX` in Redis); a tombstone is left as it is.
    fn refresh(
        &self,
        sessions: Vec<(SessionKey, Bytes)>,
        ttl: Duration,
    ) -> BoxFuture<'_, Result<Vec<Refreshed>, WsStoreError>>;
    /// Reads a session and replaces it by a tombstone that expires after `ttl`, in one step, so that a token works
    /// once and its old holder learns that it was taken. Returns `None` for a token the store does not know, that
    /// has expired, or that was taken already; it leaves a tombstone only where a session was.
    fn take(
        &self,
        key: &SessionKey,
        ttl: Duration,
    ) -> BoxFuture<'_, Result<Option<Bytes>, WsStoreError>>;
    /// Deletes a session or a tombstone; an unknown key is not an error.
    fn remove(&self, key: &SessionKey) -> BoxFuture<'_, Result<(), WsStoreError>>;
    /// Appends an emission to the log and returns its offset, greater than every offset returned before by this
    /// store to any node. The store may drop the oldest entries beyond its own limits, and entries that are old.
    fn append(&self, entry: Bytes) -> BoxFuture<'_, Result<Offset, WsStoreError>>;
    /// Returns the offset of the newest entry, or [`Offset::ZERO`] when the log is empty.
    fn position(&self) -> BoxFuture<'_, Result<Offset, WsStoreError>>;
    /// Returns at most `limit` entries with an offset greater than `after`, oldest first. Returns
    /// [`Replay::Gap`] when the store cannot show that no entry after `after` was lost: some were dropped or
    /// expired, the log is empty, or `after` is greater than the newest offset. [`Offset::ZERO`] is the start of
    /// the log and never a gap.
    fn read_after(
        &self,
        after: Offset,
        limit: usize,
    ) -> BoxFuture<'_, Result<Replay, WsStoreError>>;
}

/// Connection recovery settings (`connectionStateRecovery`).
///
/// # Identity
///
/// A token alone must not give one user's rooms to another, so a session is bound to the identity of the client:
/// the one the application sets with [`WsClient::set_identity`] in its `handle_connection` hooks. When the hooks
/// set none, the session is bound to a digest of the credentials of the handshake (`Authorization`, `Cookie`,
/// `Sec-WebSocket-Protocol` and the query string, salted with the token; the credentials themselves are never
/// stored). A reconnection whose identity or credentials differ from the session's gets a new session: a new id, no
/// rooms, `recovered: false`.
///
/// The one case the server cannot see: a handshake without any credentials is anonymous, and the token alone
/// restores it. An application that **authenticates in a message after connecting and never calls `set_identity`**
/// gives the rooms of one user to the next user of the same page, if the page keeps the token. Call
/// `set_identity` when the user authenticates.
///
/// A cookie that keeps its value from one login to the next gives the same default identity to both: the second
/// user of a page that kept the token would get the rooms of the first. The page must drop its token when the
/// user logs out, or the application must call `set_identity` with the user.
///
/// # The protocol of a page
///
/// Every frame is JSON text, `{ "event": .., "data": .. }`. With recovery on, a page speaks as follows.
///
/// 1. **The first frame.** Right after the socket opens, the page sends `pravel:recover` with
///    `{ "token": <string or null>, "offset": <string or null> }`. The first time, both are `null`. Later they are
///    the `token` the server gave in its last `pravel:session` and the highest `offset` the page has seen. The
///    server waits `hello_timeout` (5 seconds) for it; a page that sends anything else first, or nothing, starts a
///    new session, and its first frame is handled as an ordinary message. Pings before it do not count.
/// 2. **The answer.** The server sends `pravel:session` with
///    `{ "id": <string>, "token": <string or null>, "recovered": <bool>, "offset": <string or null> }`. It is
///    always the first frame the page receives, recovered or not, except when a connect hook refuses the client:
///    it then gets the `exception` event, and the close 1008 (`pravel:session` is not sent). `id` is the client id (the same as before when
///    `recovered` is `true`, or when the session was found but its replay was a gap). `token` is the one for the
///    **next** reconnection: it replaces the old one, because a token works once. It is `null` when the server
///    could not store the session or read the log; the connection then works, but cannot be recovered, and the page
///    starts again from `null` on its next connection. `recovered` is `true` when everything the page missed was
///    replayed, which follows this frame; `false` when the page has to reload its state (new session, another
///    identity, an expired or spent token, a gap). `offset` is where the page stands **before the frames that
///    follow**: when `recovered` is `true`, the offset the replay started from (the one the page sent, or the start
///    of its session when that is later); otherwise, the current position of the log. The page **replaces** its
///    offset with it, also by a lower one (a store that was emptied, or a new session, restarts the numbers), and
///    after that takes the highest offset of the frames it receives. A connection that is cut in the middle of a
///    replay then comes back with an offset from before the frames it did not get, and gets them.
/// 3. **Offsets on frames.** A frame of an emission through `WsServer` or `WsEmitter` carries an extra field,
///    `"offset": "<major>-<minor>"`, when recovery is on and the log took the emission. Replies, `client.emit`
///    frames and the `exception` event have none. To compare two offsets, split each at the `-`, compare the first
///    parts as numbers, then the second parts as numbers (not as text: `"9-0"` comes before `"10-0"`). The page
///    keeps the highest one it saw, and sends it in its next hello. A frame without `offset` must not lower it.
/// 4. **Tokens and identity.** A token works once: using it again, or after `max_disconnection`, gives a new
///    session. It is restored only for the same identity: the one the application set with
///    [`WsClient::set_identity`], or, when it set none, the same `Authorization`, `Cookie`,
///    `Sec-WebSocket-Protocol` and query string as the first handshake. Anything else gets a new session
///    (`recovered: false`, a new id, no rooms), not an error. The page drops its token when its user logs out.
/// 5. **Close codes.** Reconnect, after the backoff below, on 1012 (the server restarts, or another connection took
///    the session: it is not an error) and 1001 (the server goes away without recovery, or the page reloads). Do
///    not reconnect on 1000 (a deliberate close, by either side: the session is gone, so open a new one only if
///    the user asks). On 1008 (a connect hook refused the client, after an `exception` frame that tells why) fix the
///    cause, such as the credentials, before trying again; a handshake refused by `verify_client` or the origin check
///    never opens: it is an HTTP 403. On 1009 the
///    page sent a frame larger than `max_payload`: do not send it again. When the socket ends without any code,
///    reconnect.
/// 6. **Backoff.** Wait a random time between zero and a limit that starts at 0.5 seconds and doubles up to 30
///    seconds (full jitter), and go back to the start after a connection that lasted. After 1012 the first wait is
///    between zero and 2 seconds. Without jitter, every client of a node that went away comes back at once.
///
/// ```text
/// page -> {"event":"pravel:recover","data":{"token":null,"offset":null}}
/// server -> {"event":"pravel:session","data":{"id":"..","token":"Zk3..","recovered":false,"offset":"17-0"}}
/// server -> {"event":"news","data":"x","offset":"18-0"}
/// ... the socket drops ...
/// page -> {"event":"pravel:recover","data":{"token":"Zk3..","offset":"18-0"}}
/// server -> {"event":"pravel:session","data":{"id":"..","token":"Qp9..","recovered":true,"offset":"18-0"}}
/// server -> {"event":"news","data":"y","offset":"19-0"}
/// server -> {"event":"news","data":"z","offset":"20-0"}
/// ```
///
/// # What can be lost
///
/// An emission that could not be written to the log (the store is down, or too slow) is delivered live, but a
/// client that is away then has no way to get it. The server counts such emissions and, as soon as the store
/// answers again, writes a mark to the log; a replay that reaches the mark, or that is asked for while an
/// emission is unmarked, is a gap (`recovered: false`). Two cases cannot be known: a client that returns on
/// another node before the mark is written, and a node that stops with the count of unlogged emissions still in
/// memory. Both can miss an event with `recovered: true`; an application that cannot accept that should not rely
/// on replay alone.
///
/// A connection closed on purpose removes its session from the store; when the store cannot be reached, the
/// removal is tried again in the background until the session would have expired anyway.
///
/// # Status
///
/// This trait, the protocol above and the store trait may still change before 1.0.
///
/// # What a client can be replayed
///
/// A session starts at a position of the log, and a room is joined at one: a client is never replayed an event
/// that was emitted before the session began, or before it joined the room the event was for. Restored rooms keep
/// the position they were joined at. A room left with [`WsClient::leave`], and an identity set with
/// [`WsClient::set_identity`], are written to the store before the call returns; a room joined is written within
/// a quarter of `max_disconnection`, so a connection that is lost in between may come back without it.
///
/// Restored rooms are not authorised again: the application's `handle_connection` hooks run, but a room joined
/// earlier is joined again as it was. Revoke access to a room by leaving it, not only by refusing the join.
pub struct Recovery {
    pub(crate) store: Arc<dyn WsSessionStore>,
    pub(crate) max_disconnection: Duration,
    pub(crate) hello_timeout: Duration,
    pub(crate) max_replay: usize,
    pub(crate) max_replay_bytes: usize,
    pub(crate) append_timeout: Duration,
    pub(crate) log_pause: Duration,
}

impl Recovery {
    /// Turns recovery on with `store`. Defaults: `max_disconnection` 2 minutes, `hello_timeout` 5 seconds,
    /// `max_replay` 1,000 events, `max_replay_bytes` 4 MiB, `append_timeout` 250 milliseconds.
    pub fn new(store: impl WsSessionStore) -> Self {
        Self {
            store: Arc::new(store),
            max_disconnection: Duration::from_secs(120),
            hello_timeout: Duration::from_secs(5),
            max_replay: 1000,
            max_replay_bytes: 4 * 1024 * 1024,
            append_timeout: Duration::from_millis(250),
            log_pause: LOG_PAUSE,
        }
    }

    /// Sets how long emissions skip the log after it failed, for tests.
    #[cfg(test)]
    pub(crate) fn log_pause(mut self, period: Duration) -> Self {
        self.log_pause = period;
        self
    }

    /// Sets how long a session outlives its connection (`maxDisconnectionDuration`).
    pub fn max_disconnection(mut self, period: Duration) -> Self {
        self.max_disconnection = period;
        self
    }

    /// Sets how long a new connection waits for the client's `pravel:recover` frame before it starts as a new
    /// session.
    pub fn hello_timeout(mut self, period: Duration) -> Self {
        self.hello_timeout = period;
        self
    }

    /// Sets the most events replayed to one client; more missed events count as a gap. Keep it below the number of
    /// events the store keeps: a session that began on an empty log is not told when its first events were trimmed.
    pub fn max_replay(mut self, events: usize) -> Self {
        self.max_replay = events;
        self
    }

    /// Sets the most bytes replayed to one client, a quarter of the send queue at most; a replay that weighs more
    /// counts as a gap. The log is read in pages of 100 entries, so a replay holds up to one page more than this.
    pub fn max_replay_bytes(mut self, bytes: usize) -> Self {
        self.max_replay_bytes = bytes;
        self
    }

    /// Sets how long an emission waits for the log before it goes out without an offset. A store that is slow or
    /// down is then skipped for a few seconds instead of slowing down every emission, and the next replay that
    /// reaches the skipped emissions is a gap.
    pub fn append_timeout(mut self, period: Duration) -> Self {
        self.append_timeout = period;
        self
    }
}

/// What a session record holds, as the store keeps it: nothing from the handshake but a digest.
#[derive(Serialize)]
struct SessionOut<'a> {
    v: u8,
    id: String,
    identity: Option<&'a str>,
    identity_from: Option<Offset>,
    fingerprint: &'a str,
    start: Offset,
    rooms: Vec<(&'a str, Option<Offset>)>,
}

/// A session record as the store returns it, before its checks.
#[derive(Deserialize)]
struct SessionIn {
    v: u64,
    id: String,
    identity: Option<String>,
    #[serde(default)]
    identity_from: Option<Offset>,
    fingerprint: String,
    start: Offset,
    rooms: Vec<(String, Option<Offset>)>,
}

/// A session taken from the store and checked.
pub(crate) struct Stored {
    pub(crate) id: ClientId,
    pub(crate) identity: Option<Arc<str>>,
    pub(crate) identity_from: Option<Offset>,
    pub(crate) start: Offset,
    pub(crate) rooms: Vec<(Arc<str>, Option<Offset>)>,
}

/// What a client sent as its first frame.
pub(crate) enum Hello {
    /// A `pravel:recover` frame: the token and the highest offset the client saw.
    Recover {
        token: Option<SessionKey>,
        offset: Option<Offset>,
    },
    /// Anything else, or nothing in time. The text is handled as a message after the hooks.
    Other(Option<axum::extract::ws::Utf8Bytes>),
}

/// What a replay found: the frames to send, or that the client cannot be brought up to date.
pub(crate) enum Missed {
    /// The frames of what the client missed, each with its offset, and the offset the replay started from, which is
    /// where the client stands before them.
    Frames {
        frames: Vec<(Offset, axum::extract::ws::Utf8Bytes)>,
        from: Offset,
    },
    /// No replay: a gap, too much, no offset or a failing store.
    Lost,
}

/// What `save` did for one connection.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Saved {
    /// The store has the current session, or the connection has none to save.
    Kept,
    /// Another connection took the session over.
    Superseded,
    /// The store did not answer in time or failed.
    Failed,
}

/// A session being saved: its connection, where the outcome goes, the token and the record.
struct Job<'a> {
    client: &'a WsClient,
    out: &'a mut Saved,
    key: SessionKey,
    record: Bytes,
}

/// Recovery as a running part of a server: the store, the settings, and the state of the log's time limit.
pub(crate) struct Runtime {
    pub(crate) config: Recovery,
    /// Appends are skipped until this moment, after one failed.
    paused_until: Mutex<Option<Instant>>,
    /// How many emissions were not logged and are not covered by a mark in the log yet. A replay is a gap while it is
    /// not zero. It is a count and not a flag, so that a failure noted while a mark is being written is not lost.
    unlogged: AtomicUsize,
    /// Set while a task is writing the mark.
    marking: AtomicBool,
    /// When the last emission was not logged.
    last_unlogged: Mutex<Instant>,
    /// The highest offset this node has seen, which is where a room joined now begins.
    latest: Mutex<Offset>,
    replays: Semaphore,
    limiter: Limiter,
}

/// Returns a digest of the credentials of a handshake, salted with `key`: the same on every node, and no way back
/// to the credentials. Lengths are written before the values so that no two sets of credentials give one input.
pub(crate) fn fingerprint(handshake: &Parts, key: &SessionKey) -> String {
    /// Feeds one value with its kind and length.
    fn feed(hash: &mut Sha256, kind: u8, value: &[u8]) {
        hash.update([kind]);
        hash.update((value.len() as u64).to_be_bytes());
        hash.update(value);
    }
    let mut hash = Sha256::new();
    feed(&mut hash, 0, key.as_str().as_bytes());
    for (kind, name) in [(1, AUTHORIZATION), (2, COOKIE), (3, SEC_WEBSOCKET_PROTOCOL)] {
        for value in handshake.headers.get_all(name) {
            feed(&mut hash, kind, value.as_bytes());
        }
    }
    let query = handshake.uri.query().unwrap_or_default();
    feed(&mut hash, 4, query.as_bytes());
    hash.finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

impl Runtime {
    /// Creates the runtime of `recovery`.
    pub(crate) fn new(recovery: Recovery) -> Self {
        Self {
            config: recovery,
            paused_until: Mutex::new(None),
            unlogged: AtomicUsize::new(0),
            marking: AtomicBool::new(false),
            last_unlogged: Mutex::new(Instant::now()),
            latest: Mutex::new(Offset::ZERO),
            replays: Semaphore::new(REPLAYS),
            limiter: Limiter::default(),
        }
    }

    /// Logs a store failure, at most once in a while.
    fn failed(&self, what: &str, error: &dyn fmt::Display) {
        if let Some(more) = self.limiter.permit() {
            tracing::warn!(
                "the session store failed to {what}: {error} ({more} more failures since the last message)"
            );
        }
    }

    /// Runs a store call for at most [`STORE_WAIT`]. Returns `None`, after logging, when it fails or takes longer.
    async fn call<T>(&self, what: &str, call: BoxFuture<'_, Result<T, WsStoreError>>) -> Option<T> {
        match timeout(STORE_WAIT, call).await {
            Ok(Ok(value)) => Some(value),
            Ok(Err(error)) => {
                self.failed(what, &error);
                None
            }
            Err(_) => {
                self.failed(what, &"it took too long");
                None
            }
        }
    }

    /// Returns how often live sessions are saved again.
    pub(crate) fn refresh_period(&self) -> Duration {
        (self.config.max_disconnection / 4).max(Duration::from_secs(1))
    }

    /// Returns how long the store keeps a session that is not saved again: the time a client may stay away, and a
    /// period more for a connection that saves it late.
    pub(crate) fn lifetime(&self) -> Duration {
        self.config.max_disconnection + self.refresh_period()
    }

    /// Notes an offset this node has seen.
    pub(crate) fn observe(&self, offset: Offset) {
        let mut latest = self.latest.lock().unwrap_or_else(PoisonError::into_inner);
        *latest = (*latest).max(offset);
    }

    /// Returns the highest offset this node has seen.
    pub(crate) fn latest(&self) -> Offset {
        *self.latest.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Appends an entry to the log with the time limit of the settings. Returns `None` when it failed or took too
    /// long, and also, without trying, for a few seconds after that (MN-F6). An emission that was not logged is
    /// counted, and a task writes a mark to the log as soon as the store answers again: a replay that reaches the
    /// mark, or that is asked for before it is written, is a gap.
    pub(crate) async fn append(self: &Arc<Self>, entry: Bytes) -> Option<Offset> {
        let paused = self
            .paused_until
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some_and(|until| until > Instant::now());
        if paused {
            self.note_unlogged();
            return None;
        }
        let write = self.config.store.append(entry);
        let failure = match timeout(self.config.append_timeout, write).await {
            Ok(Ok(offset)) => {
                self.observe(offset);
                return Some(offset);
            }
            Ok(Err(error)) => error.to_string(),
            Err(_) => "it took too long".to_owned(),
        };
        *self
            .paused_until
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(Instant::now() + self.config.log_pause);
        self.note_unlogged();
        self.failed("append to the log", &failure);
        None
    }

    /// Returns how many emissions are not in the log and not covered by a mark yet.
    #[cfg(test)]
    pub(crate) fn unlogged(&self) -> usize {
        self.unlogged.load(Ordering::Acquire)
    }

    /// Counts an emission that is not in the log, and makes sure a task is writing the mark for it.
    fn note_unlogged(self: &Arc<Self>) {
        *self
            .last_unlogged
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Instant::now();
        self.unlogged.fetch_add(1, Ordering::AcqRel);
        if !self.marking.swap(true, Ordering::AcqRel) {
            tokio::spawn(self.clone().write_mark());
        }
    }

    /// Writes the mark that tells replays what the log missed, trying again every pause until the store takes it,
    /// and for as long as a session that could have missed the last of the emissions can still be restored (its
    /// lifetime, counted from the last failure); after that nobody can be affected and what was counted is cleared.
    /// Emissions that fail meanwhile stay counted and get a mark of their own.
    async fn write_mark(self: Arc<Self>) {
        loop {
            sleep(self.config.log_pause).await;
            let seen = self.unlogged.load(Ordering::Acquire);
            if seen > 0 {
                let mark = self.config.store.append(Bytes::from_static(GAP_MARK));
                match timeout(STORE_WAIT, mark).await {
                    Ok(Ok(offset)) => {
                        self.observe(offset);
                        self.unlogged.fetch_sub(seen, Ordering::AcqRel);
                    }
                    _ if self.last_failure_is_old() => {
                        self.unlogged.fetch_sub(seen, Ordering::AcqRel);
                    }
                    _ => continue,
                }
            }
            self.marking.store(false, Ordering::Release);
            // A failure noted between the last look and the release has no task yet: take it over.
            if self.unlogged.load(Ordering::Acquire) == 0
                || self.marking.swap(true, Ordering::AcqRel)
            {
                return;
            }
        }
    }

    /// Tells whether the last emission that was not logged is older than a session can live.
    fn last_failure_is_old(&self) -> bool {
        let last = *self
            .last_unlogged
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        last.elapsed() > self.lifetime()
    }

    /// Reads the position of the log, where a session that starts now begins.
    pub(crate) async fn position(&self) -> Option<Offset> {
        let position = self
            .call("read the log", self.config.store.position())
            .await?;
        self.observe(position);
        Some(position)
    }

    /// Takes the session of `key`, for a handshake that presents it. Returns `None` for an unknown, expired, spent or
    /// invalid session and for a store that fails, and also for a session bound to credentials that are not those
    /// of `handshake` (MN-K4).
    pub(crate) async fn take(&self, key: &SessionKey, handshake: &Parts) -> Option<Stored> {
        let bytes = self
            .call(
                "take a session",
                self.config.store.take(key, self.lifetime()),
            )
            .await??;
        let record = serde_json::from_slice::<SessionIn>(&bytes).ok()?;
        let names = record.rooms.len() <= MAX_NAMES
            && record
                .rooms
                .iter()
                .all(|(room, _)| room.len() <= MAX_NAME_LEN)
            && record
                .identity
                .as_ref()
                .is_none_or(|name| name.len() <= MAX_NAME_LEN);
        if record.v != 2 || !names {
            tracing::debug!("a session record that is not valid was ignored");
            return None;
        }
        if record.identity.is_none() && record.fingerprint != fingerprint(handshake, key) {
            tracing::debug!("a session was refused: the credentials of the handshake differ");
            return None;
        }
        Some(Stored {
            id: ClientId::parse(&record.id)?,
            identity: record.identity.map(Arc::from),
            identity_from: record.identity_from,
            start: record.start,
            rooms: record
                .rooms
                .into_iter()
                .map(|(room, from)| (Arc::from(room), from))
                .collect(),
        })
    }

    /// Encodes the session of `client` under the token `key`. Returns `None`, after a warning, when it has more
    /// rooms or longer names than a node accepts, or is larger than a store is given.
    pub(crate) fn record(&self, client: &WsClient, key: &SessionKey) -> Option<Bytes> {
        let fingerprint = fingerprint(client.handshake(), key);
        let state = crate::client::locked(&client.inner.state);
        let fits = state.rooms.len() <= MAX_NAMES
            && state.rooms.keys().all(|room| room.len() <= MAX_NAME_LEN)
            && state
                .identity
                .as_ref()
                .is_none_or(|identity| identity.len() <= MAX_NAME_LEN);
        let session = SessionOut {
            v: 2,
            id: client.id().to_string(),
            identity: state.identity.as_deref(),
            identity_from: state.identity_from,
            fingerprint: &fingerprint,
            start: state.start.unwrap_or(Offset::ZERO),
            rooms: state
                .rooms
                .iter()
                .map(|(room, from)| (&**room, *from))
                .collect(),
        };
        let bytes = fits
            .then(|| serde_json::to_vec(&session).ok().map(Bytes::from))
            .flatten()
            .filter(|bytes| bytes.len() <= MAX_SESSION);
        if bytes.is_none() && client.warn_once() {
            tracing::warn!(
                "a client has more rooms or longer names than a session can hold ({MAX_NAMES} rooms of {MAX_NAME_LEN} bytes, {MAX_SESSION} bytes in all): it cannot be recovered"
            );
        }
        bytes
    }

    /// Stores the first session of a connection, once. Returns whether it is there: when it is not, the client gets
    /// no token.
    pub(crate) async fn insert(&self, client: &WsClient, key: &SessionKey) -> bool {
        let Some(record) = self.record(client, key) else {
            return false;
        };
        let stored = self.call(
            "save a session",
            self.config.store.insert(key, record, self.lifetime()),
        );
        stored.await.is_some()
    }

    /// Saves the sessions of `clients` that have one, with the expiry `ttl`, in one call to the store, and tells
    /// what became of each. A session the store does not know is stored again. A connection whose session the store
    /// has not confirmed for longer than `ttl` gives up recovery and stays connected.
    pub(crate) async fn save(&self, clients: &[WsClient], ttl: Duration) -> Vec<Saved> {
        // Saves of one client run one after the other, so that an older record never overwrites a newer one.
        let mut guards = Vec::with_capacity(clients.len());
        for client in clients {
            guards.push(client.inner.saving.clone().lock_owned().await);
        }
        let mut saved = vec![Saved::Kept; clients.len()];
        let mut jobs = Vec::new();
        let mut oversize = Vec::new();
        for (client, out) in clients.iter().zip(saved.iter_mut()) {
            let Some(key) = client.session() else {
                continue;
            };
            match self.record(client, &key) {
                Some(record) => jobs.push(Job {
                    client,
                    out,
                    key,
                    record,
                }),
                None => {
                    // What the store has is out of date, so it must not be restored.
                    client.clear_session();
                    oversize.push(key);
                }
            }
        }
        let removals = oversize
            .iter()
            .map(|key| self.call("remove a session", self.config.store.remove(key)));
        join_all(removals).await;
        if !jobs.is_empty() {
            let batch: Vec<(SessionKey, Bytes)> = jobs
                .iter()
                .map(|job| (job.key.clone(), job.record.clone()))
                .collect();
            let wanted = batch.len();
            let answers = self
                .call("refresh sessions", self.config.store.refresh(batch, ttl))
                .await
                .filter(|answers| answers.len() == wanted);
            match answers {
                None => {
                    for job in &mut jobs {
                        *job.out = Saved::Failed;
                        if job.client.session_lapsed(self.lifetime()) {
                            tracing::warn!(
                                "a session could not be saved for too long: the client gives up recovery"
                            );
                            job.client.clear_session();
                        }
                    }
                }
                Some(answers) => {
                    let mut again = Vec::new();
                    for (job, answer) in jobs.iter_mut().zip(answers) {
                        match answer {
                            Refreshed::Kept => job.client.confirm_session(),
                            Refreshed::Taken => *job.out = Saved::Superseded,
                            // The store may have lost its data, but a session that nobody confirmed for as long as
                            // it lives has expired, and its token may have been used since: it is not stored again.
                            Refreshed::Missing if job.client.session_lapsed(self.lifetime()) => {
                                tracing::warn!(
                                    "a session expired before it could be saved: the client gives up recovery"
                                );
                                job.client.clear_session();
                            }
                            Refreshed::Missing => again.push(job),
                        }
                    }
                    // A store that lost its data is given the sessions again, all at once.
                    let stores = again.into_iter().map(|job| async move {
                        let insert = self.config.store.insert(&job.key, job.record.clone(), ttl);
                        let stored = self.call("save a session", insert).await.is_some();
                        (job, stored)
                    });
                    for (job, stored) in join_all(stores).await {
                        if stored {
                            job.client.confirm_session();
                        } else {
                            *job.out = Saved::Failed;
                        }
                    }
                }
            }
        }
        drop(guards);
        saved
    }

    /// Saves the session of a connection that has ended, for the client to come back to. Returns
    /// [`Saved::Superseded`] when another connection took the session over, which is then not saved.
    pub(crate) async fn keep(&self, client: &WsClient) -> Saved {
        let saved = self
            .save(std::slice::from_ref(client), self.config.max_disconnection)
            .await;
        saved.first().copied().unwrap_or(Saved::Kept)
    }

    /// Deletes the session of a connection that the client or the server closed on purpose, and ends its recovery.
    /// When the store cannot be reached, the removal is tried again in the background, as often as the log is retried (a few seconds), until the
    /// session would have expired anyway.
    pub(crate) async fn forget(self: &Arc<Self>, client: &WsClient) {
        let _saving = client.inner.saving.clone().lock_owned().await;
        let Some(key) = client.session() else {
            return;
        };
        client.clear_session();
        if self
            .call("remove a session", self.config.store.remove(&key))
            .await
            .is_none()
        {
            tokio::spawn(self.clone().remove_later(key));
        }
    }

    /// Tries to remove a session until the store does it or the session would have expired.
    async fn remove_later(self: Arc<Self>, key: SessionKey) {
        let give_up = Instant::now() + self.lifetime();
        while Instant::now() < give_up {
            sleep(self.config.log_pause).await;
            let removed = self.config.store.remove(&key);
            if matches!(timeout(STORE_WAIT, removed).await, Ok(Ok(()))) {
                return;
            }
        }
    }

    /// Reads what a client missed after `offset`, for a recovered session (MN-K5): the frames of the entries that
    /// are for the client as it was then, in pages, and the offset the replay reaches. The client is not replayed
    /// what came before `start`, the start of its session. Every other case is a [`Missed::Lost`]: no offset, a log
    /// with a gap, an entry that cannot be read, more entries than `max_replay`, more bytes than `budget`, a store
    /// that fails, or too many replays at once.
    pub(crate) async fn missed(
        &self,
        client: &WsClient,
        start: Offset,
        offset: Option<Offset>,
        budget: usize,
        frame_limit: usize,
    ) -> Missed {
        let Some(offset) = offset else {
            return Missed::Lost;
        };
        if self.unlogged.load(Ordering::Acquire) > 0 {
            return Missed::Lost;
        }
        let Ok(Ok(_permit)) = timeout(STORE_WAIT, self.replays.acquire()).await else {
            return Missed::Lost;
        };
        let budget = budget.min(self.config.max_replay_bytes);
        let limit = self.config.max_replay;
        let from = offset.max(start);
        let (mut cursor, mut scanned, mut bytes) = (from, 0_usize, 0_usize);
        let mut frames = Vec::new();
        loop {
            let want = (limit - scanned.min(limit) + 1).min(PAGE);
            let read = self.config.store.read_after(cursor, want);
            let Some(Replay::Entries(page)) = self.call("read the log", read).await else {
                return Missed::Lost;
            };
            let full = page.len() >= want;
            for (position, entry) in page {
                scanned += 1;
                if scanned > limit {
                    return Missed::Lost;
                }
                cursor = position;
                let Some((audience, frame)) = decode_entry(&entry, frame_limit) else {
                    return Missed::Lost;
                };
                if !audience.matches_at(client, position) {
                    continue;
                }
                let Some(text) = with_offset(&frame, position) else {
                    return Missed::Lost;
                };
                bytes += crate::client::FRAME_OVERHEAD + text.len();
                if bytes > budget {
                    return Missed::Lost;
                }
                frames.push((position, axum::extract::ws::Utf8Bytes::from(text)));
            }
            if !full {
                return Missed::Frames { frames, from };
            }
        }
    }
}

/// Saves the sessions of the live connections again and again, until shutdown begins: a node that dies without
/// warning leaves sessions that stay valid for about `max_disconnection`. A connection whose session another one
/// took is closed (MN-K9). Batches are saved at the same time, so that a slow store does not stretch a round.
pub(crate) async fn refresh_loop(server: Arc<WsServer>, mut phase: watch::Receiver<Phase>) {
    let Some(runtime) = server.recovery() else {
        return;
    };
    let period = runtime.refresh_period();
    let ttl = runtime.lifetime();
    loop {
        tokio::select! {
            () = sleep(period) => {}
            _ = phase.wait_for(|phase| *phase != Phase::Open) => return,
        }
        let live: Vec<WsClient> = server
            .clients()
            .into_iter()
            .filter(|client| client.session().is_some())
            .collect();
        // Eight batches at a time, so that a slow store does not stretch a round by the number of batches.
        let mut superseded = Vec::new();
        for group in live.chunks(256 * 8) {
            let rounds = group
                .chunks(256)
                .map(|batch| save_batch(runtime, batch, ttl));
            superseded.extend(join_all(rounds).await);
        }
        for client in superseded.into_iter().flatten() {
            client.supersede();
        }
    }
}

/// Saves a batch of sessions and returns the connections whose session another one took.
async fn save_batch(runtime: &Runtime, batch: &[WsClient], ttl: Duration) -> Vec<WsClient> {
    let saved = runtime.save(batch, ttl).await;
    batch
        .iter()
        .zip(saved)
        .filter(|(_, saved)| *saved == Saved::Superseded)
        .map(|(client, _)| client.clone())
        .collect()
}

/// What a [`MemorySessionStore`] keeps under a token.
enum Slot {
    Live(Bytes),
    Taken,
}

/// A session store for one process. Clones share the sessions and the log.
#[derive(Clone)]
pub struct MemorySessionStore {
    state: Arc<Mutex<StoreState>>,
}

/// What the clones of a [`MemorySessionStore`] share.
struct StoreState {
    sessions: HashMap<String, (Slot, Instant)>,
    /// The size at which expired sessions are looked for next.
    sweep_at: usize,
    log: VecDeque<(Offset, Bytes)>,
    log_bytes: usize,
    last: u64,
    /// The highest offset dropped from the log.
    dropped: Option<Offset>,
    max_entries: usize,
    max_bytes: usize,
}

impl Default for MemorySessionStore {
    /// Creates an empty store, as [`new`](Self::new) does.
    fn default() -> Self {
        Self::new()
    }
}

impl MemorySessionStore {
    /// Creates a store whose log keeps the last 10,000 entries, 64 MiB at most.
    pub fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(StoreState {
                sessions: HashMap::new(),
                sweep_at: 1024,
                log: VecDeque::new(),
                log_bytes: 0,
                last: 0,
                dropped: None,
                max_entries: 10_000,
                max_bytes: 64 * 1024 * 1024,
            })),
        }
    }

    /// Sets how many log entries are kept.
    pub fn max_entries(self, entries: usize) -> Self {
        self.lock().max_entries = entries;
        self
    }

    /// Sets how many bytes the log keeps, the entries themselves counted.
    pub fn max_bytes(self, bytes: usize) -> Self {
        self.lock().max_bytes = bytes;
        self
    }

    /// Locks the state. Poison is ignored: the state stays consistent after every step.
    fn lock(&self) -> std::sync::MutexGuard<'_, StoreState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl WsSessionStore for MemorySessionStore {
    /// Stores the session unless there is a record; sessions that expired are swept when the map has doubled.
    fn insert(
        &self,
        key: &SessionKey,
        session: Bytes,
        ttl: Duration,
    ) -> BoxFuture<'_, Result<(), WsStoreError>> {
        let key = key.as_str().to_owned();
        Box::pin(async move {
            let now = Instant::now();
            let mut state = self.lock();
            if state.sessions.len() >= state.sweep_at {
                state.sessions.retain(|_, (_, expiry)| *expiry > now);
                state.sweep_at = (state.sessions.len() * 2).max(1024);
            }
            let known = state
                .sessions
                .get(&key)
                .is_some_and(|(_, expiry)| *expiry > now);
            if !known {
                state.sessions.insert(key, (Slot::Live(session), now + ttl));
            }
            Ok(())
        })
    }

    /// Replaces the sessions that are alive, and tells the others apart.
    fn refresh(
        &self,
        sessions: Vec<(SessionKey, Bytes)>,
        ttl: Duration,
    ) -> BoxFuture<'_, Result<Vec<Refreshed>, WsStoreError>> {
        Box::pin(async move {
            let now = Instant::now();
            let mut state = self.lock();
            let mut answers = Vec::with_capacity(sessions.len());
            for (key, session) in sessions {
                answers.push(match state.sessions.get_mut(key.as_str()) {
                    Some((slot @ Slot::Live(_), expiry)) if *expiry > now => {
                        *slot = Slot::Live(session);
                        *expiry = now + ttl;
                        Refreshed::Kept
                    }
                    Some((Slot::Taken, expiry)) if *expiry > now => Refreshed::Taken,
                    _ => Refreshed::Missing,
                });
            }
            Ok(answers)
        })
    }

    /// Replaces the session by a tombstone and returns it when it has not expired.
    fn take(
        &self,
        key: &SessionKey,
        ttl: Duration,
    ) -> BoxFuture<'_, Result<Option<Bytes>, WsStoreError>> {
        let key = key.as_str().to_owned();
        Box::pin(async move {
            let now = Instant::now();
            let mut state = self.lock();
            let Some((slot, expiry)) = state.sessions.get_mut(&key) else {
                return Ok(None);
            };
            if *expiry <= now {
                return Ok(None);
            }
            match std::mem::replace(slot, Slot::Taken) {
                Slot::Live(session) => {
                    *expiry = now + ttl;
                    Ok(Some(session))
                }
                Slot::Taken => Ok(None),
            }
        })
    }

    /// Removes the session or the tombstone.
    fn remove(&self, key: &SessionKey) -> BoxFuture<'_, Result<(), WsStoreError>> {
        let key = key.as_str().to_owned();
        Box::pin(async move {
            self.lock().sessions.remove(&key);
            Ok(())
        })
    }

    /// Appends to the log and drops the oldest entries beyond the limits.
    fn append(&self, entry: Bytes) -> BoxFuture<'_, Result<Offset, WsStoreError>> {
        Box::pin(async move {
            let mut state = self.lock();
            state.last += 1;
            let offset = Offset {
                major: state.last,
                minor: 0,
            };
            state.log_bytes += entry.len() + 32;
            state.log.push_back((offset, entry));
            while state.log.len() > state.max_entries || state.log_bytes > state.max_bytes {
                let Some((gone, entry)) = state.log.pop_front() else {
                    break;
                };
                state.log_bytes -= entry.len() + 32;
                state.dropped = Some(gone);
            }
            Ok(offset)
        })
    }

    /// Returns the newest offset given.
    fn position(&self) -> BoxFuture<'_, Result<Offset, WsStoreError>> {
        Box::pin(async move {
            Ok(Offset {
                major: self.lock().last,
                minor: 0,
            })
        })
    }

    /// Reads the entries after `after`, or reports that some of them were lost.
    fn read_after(
        &self,
        after: Offset,
        limit: usize,
    ) -> BoxFuture<'_, Result<Replay, WsStoreError>> {
        Box::pin(async move {
            let state = self.lock();
            let newest = Offset {
                major: state.last,
                minor: 0,
            };
            let lost = state.dropped.is_some_and(|dropped| dropped > after) || after > newest;
            if lost && after > Offset::ZERO {
                return Ok(Replay::Gap);
            }
            let entries = state
                .log
                .iter()
                .filter(|(offset, _)| *offset > after)
                .take(limit)
                .cloned()
                .collect();
            Ok(Replay::Entries(entries))
        })
    }
}
