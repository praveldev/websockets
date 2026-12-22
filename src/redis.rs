//! Redis brokers and stores (feature `redis`; `rediss://` URLs need `redis-tls`).
//!
//! The broker is the Pub/Sub adapter of socket.io (`@socket.io/redis-adapter`) and the store is its streams adapter
//! (`@socket.io/redis-streams-adapter`): sessions are keys with an expiry, and the log is a stream. Redis, like
//! every broker and store here, is trusted infrastructure: nothing in it is signed.
//!
//! **Status:** the traits and the protocol they serve may still change before 1.0. The tests that
//! need a server are ignored (`REDIS_URL`); they pass with Redis 8.

use std::{
    collections::HashMap,
    ops::{Deref, DerefMut},
    sync::{
        Arc, Mutex, PoisonError, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use axum::body::Bytes;
use futures_util::{StreamExt, stream::BoxStream};
use pravel::BoxFuture;
use redis::{
    Client, ConnectionInfo, IntoConnectionInfo, ProtocolVersion, PushInfo, PushKind, RedisResult,
    Value,
    aio::{ConnectionManager, ConnectionManagerConfig},
    io::tcp::{TcpSettings, socket2::TcpKeepalive},
    streams::StreamRangeReply,
};
use tokio::{
    sync::{broadcast, oneshot, watch},
    time::{sleep, timeout},
};

use crate::{
    Offset, Refreshed, Replay, SessionKey, WsBroker, WsBrokerError, WsError, WsSessionStore,
    WsStoreError,
};

/// Locks a mutex; a panic elsewhere does not poison what it guards here.
fn locked<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// How long a command may wait for its answer, which is how long the server waits for a broker or a store
/// (`PUBLISH_WAIT` and `STORE_WAIT`): a connection that was cut without notice shows within it.
const RESPONSE_WAIT: Duration = Duration::from_secs(5);

/// How often the subscribing connection is pinged, so that one that was cut without notice is noticed and replaced.
const PING_EVERY: Duration = Duration::from_secs(15);

/// What a connection that was taken over leaves in a session's key. A record is JSON, which starts with `{`.
const TOMBSTONE: &str = "!";

/// Returns the connection info of `url` with RESP3 and the TCP settings of this module, which every connection of
/// it uses.
fn connection_info(url: &str) -> Result<ConnectionInfo, redis::RedisError> {
    let info = url.into_connection_info()?;
    let settings = info
        .redis_settings()
        .clone()
        .set_protocol(ProtocolVersion::RESP3);
    Ok(info.set_redis_settings(settings).set_tcp_settings(tcp()))
}

/// Returns the TCP settings: keepalive probes after 15 idle seconds, and on Linux a connection that has sent data
/// that nobody acknowledges for 10 seconds is dropped.
fn tcp() -> TcpSettings {
    let settings = TcpSettings::default()
        .set_keepalive(TcpKeepalive::new().with_time(Duration::from_secs(15)));
    #[cfg(target_os = "linux")]
    let settings = settings.set_user_timeout(Duration::from_secs(10));
    settings
}

/// Returns the settings of a connection manager: answers and connects within [`RESPONSE_WAIT`].
fn settings() -> ConnectionManagerConfig {
    ConnectionManagerConfig::new()
        .set_response_timeout(Some(RESPONSE_WAIT))
        .set_connection_timeout(Some(RESPONSE_WAIT))
}

/// The least time between two replacements of one connection.
const REPLACE_EVERY: Duration = Duration::from_secs(1);

/// A connection manager that is replaced when a command is not answered. The manager reconnects by itself when the
/// connection is closed or fails, but a command that is not answered is, in the version of the client in use, not
/// taken for a sign of a dead connection, so a connection that was cut silently would stay in use for ever.
///
/// A call takes a [`Lease`]. When the lease is dropped before the call finished, because an outer time limit ended
/// it, or when the call ends with a timeout, the connection is replaced, in a task of its own that no time limit
/// reaches, one at a time, and not more than once a second. Calls that were started on a connection that has been
/// replaced since do not replace it again.
#[derive(Clone)]
struct Conn(Arc<ConnInner>);

/// What the handles of a [`Conn`] share.
struct ConnInner {
    info: ConnectionInfo,
    config: ConnectionManagerConfig,
    /// The current manager and its number, which grows with each replacement.
    current: Mutex<(ConnectionManager, u64)>,
    /// Set while a replacement runs.
    replacing: AtomicBool,
    /// When the last replacement ended.
    replaced_at: Mutex<Option<Instant>>,
    /// The number of the current manager, for the subscriptions that belong to one: they end when it changes.
    generation: watch::Sender<u64>,
}

impl Conn {
    /// Connects a manager with `config` to `info`.
    async fn open(info: ConnectionInfo, config: ConnectionManagerConfig) -> RedisResult<Self> {
        let current = Self::connect(&info, &config).await?;
        Ok(Self(Arc::new(ConnInner {
            info,
            config,
            current: Mutex::new((current, 0)),
            replacing: AtomicBool::new(false),
            replaced_at: Mutex::new(None),
            generation: watch::channel(0).0,
        })))
    }

    /// Makes a manager.
    async fn connect(
        info: &ConnectionInfo,
        config: &ConnectionManagerConfig,
    ) -> RedisResult<ConnectionManager> {
        Client::open(info.clone())?
            .get_connection_manager_with_config(config.clone())
            .await
    }

    /// Follows the number of the current manager.
    fn watch(&self) -> watch::Receiver<u64> {
        self.0.generation.subscribe()
    }

    /// Takes the current manager for one call.
    fn lease(&self) -> Lease {
        let (connection, generation) = self
            .0
            .current
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        Lease {
            connection,
            conn: self.clone(),
            generation,
            armed: true,
        }
    }

    /// Starts the replacement of the manager of `generation` in a task of its own, unless that manager was replaced
    /// already, a replacement runs, or one ended less than a second ago.
    fn suspect(&self, generation: u64) {
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let conn = self.clone();
            runtime.spawn(async move { conn.replace(generation).await });
        }
    }

    /// Replaces the manager of `generation` by a new one, and keeps the old one when the new one cannot connect.
    /// Returns when the replacement is done, or at once when there is nothing to do.
    async fn replace(&self, generation: u64) {
        let inner = &self.0;
        let current = inner
            .current
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .1;
        let recent = inner
            .replaced_at
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some_and(|at| at.elapsed() < REPLACE_EVERY);
        if current != generation || recent || inner.replacing.swap(true, Ordering::AcqRel) {
            return;
        }
        match Self::connect(&inner.info, &inner.config).await {
            Ok(fresh) => {
                *inner.current.lock().unwrap_or_else(PoisonError::into_inner) =
                    (fresh, generation + 1);
                inner.generation.send_replace(generation + 1);
                tracing::info!("a Redis connection that did not answer was replaced");
            }
            Err(error) => tracing::warn!("a Redis connection could not be replaced: {error}"),
        }
        *inner
            .replaced_at
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(Instant::now());
        inner.replacing.store(false, Ordering::Release);
    }
}

/// A manager taken for one call. Dropping it before [`Lease::finish`] means the call was cut short, which counts as
/// a connection that did not answer.
struct Lease {
    connection: ConnectionManager,
    conn: Conn,
    generation: u64,
    armed: bool,
}

impl Lease {
    /// Turns the result of the call into the error of this crate. A timeout starts the replacement of the connection.
    async fn finish<T>(mut self, result: RedisResult<T>) -> Result<T, WsError> {
        self.armed = false;
        match result {
            Ok(value) => Ok(value),
            Err(error) => {
                if error.is_timeout() {
                    self.conn.suspect(self.generation);
                }
                Err(WsError::new(error))
            }
        }
    }
}

impl Drop for Lease {
    /// Starts the replacement when the call did not finish.
    fn drop(&mut self) {
        if self.armed {
            self.conn.suspect(self.generation);
        }
    }
}

impl Deref for Lease {
    type Target = ConnectionManager;

    /// Gives the manager.
    fn deref(&self) -> &ConnectionManager {
        &self.connection
    }
}

impl DerefMut for Lease {
    /// Gives the manager, for a command.
    fn deref_mut(&mut self) -> &mut ConnectionManager {
        &mut self.connection
    }
}

/// What the subscribing connection tells the streams of its subscribers.
#[derive(Clone)]
enum Event {
    /// A payload published on the channel.
    Payload(Bytes),
    /// The connection was lost: the streams end, and the next `subscribe` takes up again.
    Lost,
}

/// The `subscribe` calls that wait for Redis to confirm them, by the channel that marks each. Each is given a
/// receiver that begins where its confirmation stands among the pushes.
type Waiting = Arc<Mutex<HashMap<Vec<u8>, oneshot::Sender<broadcast::Receiver<Event>>>>>;

/// What the broker and its keepalive task share.
struct Shared {
    publisher: Conn,
    subscriber: Conn,
    channel: String,
    events: broadcast::Sender<Event>,
    waiting: Waiting,
    /// Numbers the marking channels.
    marks: AtomicU64,
}

/// Pub/Sub broker on one channel (`@socket.io/redis-adapter`). Needs Redis 6 or later, for RESP3, or Valkey.
pub struct RedisBroker {
    shared: Arc<Shared>,
}

impl RedisBroker {
    /// Connects twice to `url`, one connection to publish and one to subscribe, and uses the channel
    /// `"pravel:ws:<name>"`. Both speak RESP3 with TCP keepalive, wait five seconds for an answer at most, and are
    /// replaced when a command is not answered; the subscribing one is also pinged every 15 seconds, so that a cut
    /// connection is replaced and subscribed again. Fails when the URL is invalid or the first connection fails;
    /// later failures are retried by the connection manager.
    pub async fn connect(url: &str, name: &str) -> Result<Self, WsBrokerError> {
        let info = connection_info(url).map_err(WsBrokerError::new)?;
        let publisher = Conn::open(info.clone(), settings())
            .await
            .map_err(WsBrokerError::new)?;
        let (events, _) = broadcast::channel(1024);
        let forward = events.clone();
        let waiting = Waiting::default();
        let confirm = waiting.clone();
        let config =
            settings()
                .set_automatic_resubscription()
                .set_push_sender(move |push: PushInfo| {
                    if push.kind == PushKind::Subscribe {
                        // The receiver is made here, between two pushes, and not by the caller that waits.
                        if let Some(Value::BulkString(channel)) = push.data.first()
                            && let Some(caller) = locked(&confirm).remove(channel)
                        {
                            let _ = caller.send(forward.subscribe());
                        }
                        return Ok(());
                    }
                    // Nobody listening is not an error: nodes subscribe when they start serving.
                    let _ = forward.send(event_of(push)?);
                    Ok::<(), redis::aio::SendError>(())
                });
        let subscriber = Conn::open(info, config).await.map_err(WsBrokerError::new)?;
        let shared = Arc::new(Shared {
            publisher,
            subscriber,
            channel: format!("{}:ws:{name}", pravel::NAMESPACE),
            events,
            waiting,
            marks: AtomicU64::new(0),
        });
        tokio::spawn(keep_alive(Arc::downgrade(&shared)));
        Ok(Self { shared })
    }
}

/// Pings the subscribing connection until the broker is dropped. A ping that fails or is not answered replaces the
/// connection and tells the subscribers, which subscribe again.
async fn keep_alive(shared: Weak<Shared>) {
    loop {
        sleep(PING_EVERY).await;
        let Some(shared) = shared.upgrade() else {
            return;
        };
        let mut connection = shared.subscriber.lease();
        let command = redis::cmd("PING");
        let ping = command.query_async::<String>(&mut *connection);
        let answered = matches!(timeout(RESPONSE_WAIT * 2, ping).await, Ok(Ok(_)));
        connection.armed = false;
        if !answered {
            shared.subscriber.replace(connection.generation).await;
            // Nobody listening is not an error.
            let _ = shared.events.send(Event::Lost);
        }
    }
}

/// Turns a push of the subscribing connection into an event. Returns an error for pushes that are not about the
/// channel, which the manager ignores.
fn event_of(push: PushInfo) -> Result<Event, redis::aio::SendError> {
    match push.kind {
        PushKind::Disconnection => Ok(Event::Lost),
        PushKind::Message => match push.data.into_iter().nth(1) {
            Some(Value::BulkString(payload)) => Ok(Event::Payload(Bytes::from(payload))),
            _ => Err(redis::aio::SendError),
        },
        _ => Err(redis::aio::SendError),
    }
}

impl WsBroker for RedisBroker {
    /// `PUBLISH`es the payload.
    fn publish(&self, payload: Bytes) -> BoxFuture<'_, Result<(), WsBrokerError>> {
        Box::pin(async move {
            let shared = &self.shared;
            let mut connection = shared.publisher.lease();
            let published = redis::cmd("PUBLISH")
                .arg(&shared.channel)
                .arg(&payload[..])
                .query_async::<i64>(&mut *connection)
                .await;
            connection.finish(published).await.map(|_| ())
        })
    }

    /// `SUBSCRIBE`s on the pushing connection and yields the payloads. The stream ends when that connection is lost.
    fn subscribe(&self) -> BoxFuture<'_, Result<BoxStream<'static, Bytes>, WsBrokerError>> {
        Box::pin(async move {
            let shared = &self.shared;
            // Redis answers a publisher before this connection has read the payload, so that one published before
            // this call can still be on its way. The stream therefore begins at the confirmation of this
            // `SUBSCRIBE`. A channel of its own, subscribed by the same command, tells that confirmation from
            // those of other calls.
            let number = shared.marks.fetch_add(1, Ordering::Relaxed);
            let mark = format!("{}:sync:{number}", shared.channel);
            let (caller, confirmed) = oneshot::channel();
            {
                let mut waiting = locked(&shared.waiting);
                // Calls that were given up are forgotten here.
                waiting.retain(|_, caller| !caller.is_closed());
                waiting.insert(mark.clone().into_bytes(), caller);
            }
            let mut connection = shared.subscriber.lease();
            let (generation, mut manager) = (connection.generation, shared.subscriber.watch());
            let subscribed = connection.subscribe(&[&shared.channel, &mark]).await;
            connection.finish(subscribed).await?;
            let receiver = tokio::select! {
                biased;
                // The manager was replaced: the stream is over, whatever it listens to.
                () = replaced(&mut manager, generation) => shared.events.subscribe(),
                confirmed = timeout(RESPONSE_WAIT, confirmed) => match confirmed {
                    Ok(Ok(receiver)) => receiver,
                    _ => return Err(WsBrokerError::new("Redis did not confirm the subscription")),
                },
            };
            let mut connection = shared.subscriber.lease();
            let unsubscribed = connection.unsubscribe(&mark).await;
            // A mark that stays subscribed does no harm: nothing is published on it.
            let _ = connection.finish(unsubscribed).await;
            tracing::debug!("subscribed to the Redis channel `{}`", shared.channel);
            // The subscription belongs to the manager it was made on: when that one is replaced, by whoever, the
            // stream ends, also when that happened before it began, and the next `subscribe` is made on the new one.
            let payloads = futures_util::stream::unfold(
                (receiver, manager),
                move |(mut receiver, mut manager)| async move {
                    loop {
                        if *manager.borrow() != generation {
                            return None;
                        }
                        tokio::select! {
                            event = receiver.recv() => match event {
                                Ok(Event::Payload(payload)) => return Some((payload, (receiver, manager))),
                                Ok(Event::Lost) | Err(broadcast::error::RecvError::Closed) => return None,
                                Err(broadcast::error::RecvError::Lagged(lost)) => {
                                    tracing::warn!("a Redis subscriber lost {lost} payloads");
                                }
                            },
                            changed = manager.changed() => {
                                if changed.is_err() {
                                    return None;
                                }
                            }
                        }
                    }
                },
            );
            Ok(payloads.boxed())
        })
    }
}

/// Resolves when the manager of `generation` has been replaced.
async fn replaced(manager: &mut watch::Receiver<u64>, generation: u64) {
    // The channel cannot close while the broker, which holds the sender, is borrowed.
    let _ = manager.wait_for(|current| *current != generation).await;
}

/// Takes a session: replaces it by a tombstone and returns it. `KEYS[1]` is the session, `ARGV[1]` the time to
/// live in milliseconds and `ARGV[2]` the tombstone. A missing key stays missing.
const TAKE: &str = "local v = redis.call('GET', KEYS[1])
if not v or v == ARGV[2] then return false end
redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[1])
return v";

/// Refreshes sessions: for each key, 0 when it is missing, 1 when it is a tombstone and 2 when it was replaced by
/// its record, which is `ARGV[i + 2]`. `ARGV[1]` is the time to live in milliseconds and `ARGV[2]` the tombstone.
const REFRESH: &str = "local out = {}
for i, key in ipairs(KEYS) do
  local v = redis.call('GET', key)
  if not v then out[i] = 0
  elseif v == ARGV[2] then out[i] = 1
  else
    redis.call('SET', key, ARGV[i + 2], 'PX', ARGV[1])
    out[i] = 2
  end
end
return out";

/// Sessions as keys and the log as a stream (`@socket.io/redis-streams-adapter`). Needs Redis 6.2 or later. The
/// session commands that must be atomic are Lua scripts sent with `EVAL`, which every Redis has.
///
/// Two connections: one for sessions and appends, one for reading the log, so that replays do not queue behind the
/// sessions of the clients that are connected. Both speak RESP3 and wait five seconds for an answer at most.
pub struct RedisSessionStore {
    writes: Conn,
    reads: Conn,
    prefix: String,
    log: String,
    max_entries: usize,
    log_expiry: Duration,
}

impl RedisSessionStore {
    /// Connects to `url`. Keys are `"pravel:ws:<name>:session:<token>"` and the log is `"pravel:ws:<name>:log"`.
    /// Fails when the URL is invalid or the first connection fails.
    pub async fn connect(url: &str, name: &str) -> Result<Self, WsStoreError> {
        let info = connection_info(url).map_err(WsStoreError::new)?;
        let writes = Conn::open(info.clone(), settings())
            .await
            .map_err(WsStoreError::new)?;
        let reads = Conn::open(info, settings())
            .await
            .map_err(WsStoreError::new)?;
        Ok(Self {
            writes,
            reads,
            prefix: format!("{}:ws:{name}:session:", pravel::NAMESPACE),
            log: format!("{}:ws:{name}:log", pravel::NAMESPACE),
            max_entries: 10_000,
            log_expiry: Duration::from_secs(3600),
        })
    }

    /// Sets about how many log entries are kept (`MAXLEN ~`). Default 10,000.
    pub fn max_entries(mut self, entries: usize) -> Self {
        self.max_entries = entries;
        self
    }

    /// Sets how long the log lives after its last entry. A client that was away longer than that gets a gap. Default
    /// one hour.
    pub fn log_expiry(mut self, period: Duration) -> Self {
        self.log_expiry = period;
        self
    }

    /// Returns the Redis key of a session.
    fn key(&self, key: &SessionKey) -> String {
        format!("{}{}", self.prefix, key.as_str())
    }
}

/// Returns the milliseconds of a time to live, at least one: Redis refuses zero.
fn millis(ttl: Duration) -> u64 {
    u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX).max(1)
}

impl WsSessionStore for RedisSessionStore {
    /// `SET key session NX PX ttl`: nothing is written over a record or a tombstone.
    fn insert(
        &self,
        key: &SessionKey,
        session: Bytes,
        ttl: Duration,
    ) -> BoxFuture<'_, Result<(), WsStoreError>> {
        let key = self.key(key);
        Box::pin(async move {
            let mut connection = self.writes.lease();
            let stored = redis::cmd("SET")
                .arg(key)
                .arg(&session[..])
                .arg("NX")
                .arg("PX")
                .arg(millis(ttl))
                .query_async::<Option<String>>(&mut *connection)
                .await;
            connection.finish(stored).await.map(|_| ())
        })
    }

    /// One `EVAL` of `REFRESH` for the whole batch, atomic in Redis.
    fn refresh(
        &self,
        sessions: Vec<(SessionKey, Bytes)>,
        ttl: Duration,
    ) -> BoxFuture<'_, Result<Vec<Refreshed>, WsStoreError>> {
        Box::pin(async move {
            if sessions.is_empty() {
                return Ok(Vec::new());
            }
            let mut command = redis::cmd("EVAL");
            command
                .arg(REFRESH)
                .arg(sessions.len())
                .arg(
                    sessions
                        .iter()
                        .map(|(key, _)| self.key(key))
                        .collect::<Vec<_>>(),
                )
                .arg(millis(ttl))
                .arg(TOMBSTONE);
            for (_, session) in &sessions {
                command.arg(&session[..]);
            }
            let mut connection = self.writes.lease();
            let answers: RedisResult<Vec<i64>> = command.query_async(&mut *connection).await;
            let answers = connection.finish(answers).await?;
            answers
                .into_iter()
                .map(|answer| match answer {
                    0 => Ok(Refreshed::Missing),
                    1 => Ok(Refreshed::Taken),
                    2 => Ok(Refreshed::Kept),
                    other => Err(WsStoreError::new(format!("a refresh answer {other}"))),
                })
                .collect()
        })
    }

    /// `EVAL` of `TAKE`.
    fn take(
        &self,
        key: &SessionKey,
        ttl: Duration,
    ) -> BoxFuture<'_, Result<Option<Bytes>, WsStoreError>> {
        let key = self.key(key);
        Box::pin(async move {
            let mut connection = self.writes.lease();
            let session: RedisResult<Option<Vec<u8>>> = redis::cmd("EVAL")
                .arg(TAKE)
                .arg(1)
                .arg(key)
                .arg(millis(ttl))
                .arg(TOMBSTONE)
                .query_async(&mut *connection)
                .await;
            let session = connection.finish(session).await?;
            Ok(session.map(Bytes::from))
        })
    }

    /// `DEL key`.
    fn remove(&self, key: &SessionKey) -> BoxFuture<'_, Result<(), WsStoreError>> {
        let key = self.key(key);
        Box::pin(async move {
            let mut connection = self.writes.lease();
            let removed = redis::cmd("DEL")
                .arg(key)
                .query_async::<i64>(&mut *connection)
                .await;
            connection.finish(removed).await.map(|_| ())
        })
    }

    /// `XADD log MAXLEN ~ n * d entry` and `PEXPIRE log` in one transaction; the id Redis returns, `"<ms>-<seq>"`,
    /// is the offset.
    fn append(&self, entry: Bytes) -> BoxFuture<'_, Result<Offset, WsStoreError>> {
        Box::pin(async move {
            let mut connection = self.writes.lease();
            let appended: RedisResult<(String, i64)> = redis::pipe()
                .atomic()
                .cmd("XADD")
                .arg(&self.log)
                .arg("MAXLEN")
                .arg("~")
                .arg(self.max_entries)
                .arg("*")
                .arg("d")
                .arg(&entry[..])
                .cmd("PEXPIRE")
                .arg(&self.log)
                .arg(millis(self.log_expiry))
                .query_async(&mut *connection)
                .await;
            let (id, _) = connection.finish(appended).await?;
            Offset::parse(&id).ok_or_else(|| WsStoreError::new(format!("a stream id `{id}`")))
        })
    }

    /// `XREVRANGE log + - COUNT 1`, on the connection for reading.
    fn position(&self) -> BoxFuture<'_, Result<Offset, WsStoreError>> {
        Box::pin(async move {
            let mut connection = self.reads.lease();
            let newest: RedisResult<StreamRangeReply> = redis::cmd("XREVRANGE")
                .arg(&self.log)
                .arg("+")
                .arg("-")
                .arg("COUNT")
                .arg(1)
                .query_async(&mut *connection)
                .await;
            let newest = connection.finish(newest).await?;
            match newest.ids.first() {
                Some(entry) => Offset::parse(&entry.id)
                    .ok_or_else(|| WsStoreError::new(format!("a stream id `{}`", entry.id))),
                None => Ok(Offset::ZERO),
            }
        })
    }

    /// `XRANGE log (after + COUNT limit` (exclusive start, Redis 6.2) and, in the same pipeline, the oldest and the
    /// newest entry of the log. A gap when the log is empty or expired, when its oldest entry is newer than `after`
    /// (entries were trimmed away after it; this can report a gap for a client whose last entry is the newest one
    /// trimmed, which is the safe side), or when `after` is newer than its newest entry.
    fn read_after(
        &self,
        after: Offset,
        limit: usize,
    ) -> BoxFuture<'_, Result<Replay, WsStoreError>> {
        Box::pin(async move {
            let mut connection = self.reads.lease();
            let read: RedisResult<(StreamRangeReply, StreamRangeReply, StreamRangeReply)> =
                redis::pipe()
                    .cmd("XRANGE")
                    .arg(&self.log)
                    .arg(format!("({after}"))
                    .arg("+")
                    .arg("COUNT")
                    .arg(limit)
                    .cmd("XRANGE")
                    .arg(&self.log)
                    .arg("-")
                    .arg("+")
                    .arg("COUNT")
                    .arg(1)
                    .cmd("XREVRANGE")
                    .arg(&self.log)
                    .arg("+")
                    .arg("-")
                    .arg("COUNT")
                    .arg(1)
                    .query_async(&mut *connection)
                    .await;
            let (range, oldest, newest) = connection.finish(read).await?;
            let id = |reply: &StreamRangeReply| {
                reply.ids.first().and_then(|entry| Offset::parse(&entry.id))
            };
            if after > Offset::ZERO {
                let (oldest, newest) = (id(&oldest), id(&newest));
                let lost = oldest.is_none_or(|oldest| oldest > after)
                    || newest.is_none_or(|newest| newest < after);
                if lost {
                    return Ok(Replay::Gap);
                }
            }
            let mut entries = Vec::with_capacity(range.ids.len());
            for entry in range.ids {
                let offset = Offset::parse(&entry.id)
                    .ok_or_else(|| WsStoreError::new(format!("a stream id `{}`", entry.id)))?;
                let data = entry
                    .map
                    .get("d")
                    .cloned()
                    .and_then(|value| redis::from_redis_value::<Vec<u8>>(value).ok())
                    .ok_or_else(|| WsStoreError::new("a log entry without data"))?;
                entries.push((offset, Bytes::from(data)));
            }
            Ok(Replay::Entries(entries))
        })
    }
}

/// Tests against a real Redis, which `REDIS_URL` names; without it they are skipped as ignored.
#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use axum::body::Bytes;
    use futures_util::StreamExt;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        sync::Notify,
        time::{sleep, timeout},
    };

    use super::{RedisBroker, RedisSessionStore};
    use crate::{
        SessionKey, WsBroker, WsSessionStore,
        contract::{broker_contract, store_contract},
    };

    /// A stand-in for Redis that answers the handshake of a connection and `SUBSCRIBE`, and nothing else.
    struct Stub {
        url: String,
        /// How many connections were accepted.
        accepted: Arc<AtomicUsize>,
        /// How many `SUBSCRIBE` commands arrived.
        subscribes: Arc<AtomicUsize>,
        /// While set, `SUBSCRIBE` is answered only after `go` was notified.
        stall: Arc<AtomicBool>,
        go: Arc<Notify>,
    }

    /// Writes the push that confirms a `SUBSCRIBE` or an `UNSUBSCRIBE`, its length computed.
    fn confirmation(kind: &str, channel: &str) -> String {
        format!(
            ">3\r\n${}\r\n{kind}\r\n${}\r\n{channel}\r\n:1\r\n",
            kind.len(),
            channel.len()
        )
    }

    /// Writes the push of a payload, as the stand-in sends it.
    fn message(channel: &str, payload: &str) -> String {
        format!(
            ">3\r\n$7\r\nmessage\r\n${}\r\n{channel}\r\n${}\r\n{payload}\r\n",
            channel.len(),
            payload.len()
        )
    }

    /// Starts the stand-in.
    async fn silent_server() -> Stub {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let stub = Stub {
            url: format!("redis://{}", listener.local_addr().unwrap()),
            accepted: Arc::default(),
            subscribes: Arc::default(),
            stall: Arc::default(),
            go: Arc::default(),
        };
        let (accepted, subscribes) = (stub.accepted.clone(), stub.subscribes.clone());
        let (stall, go) = (stub.stall.clone(), stub.go.clone());
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                accepted.fetch_add(1, Ordering::SeqCst);
                let (subscribes, stall, go) = (subscribes.clone(), stall.clone(), go.clone());
                tokio::spawn(async move {
                    let mut buffer = vec![0; 65536];
                    while let Ok(read) = socket.read(&mut buffer).await {
                        let Some(received) = buffer.get(..read).filter(|_| read > 0) else {
                            break;
                        };
                        let text = String::from_utf8_lossy(received).to_uppercase();
                        let mut answer =
                            "%1\r\n$5\r\nproto\r\n:3\r\n".repeat(text.matches("HELLO").count());
                        answer.push_str(&"+OK\r\n".repeat(text.matches("SETINFO").count()));
                        // The name of a channel is the only part of a command that has a colon.
                        let sent = String::from_utf8_lossy(received);
                        for command in sent.split('*') {
                            let channels = command.split("\r\n").filter(|part| part.contains(':'));
                            if command.contains("\r\nUNSUBSCRIBE\r\n") {
                                for channel in channels {
                                    answer.push_str(&confirmation("unsubscribe", channel));
                                }
                                continue;
                            }
                            if !command.contains("\r\nSUBSCRIBE\r\n") {
                                continue;
                            }
                            subscribes.fetch_add(1, Ordering::SeqCst);
                            if stall.load(Ordering::SeqCst) {
                                go.notified().await;
                            }
                            // The lengths are computed, so that the answer stays right with another namespace.
                            let main = format!("{}:ws:x", pravel::NAMESPACE);
                            // A payload published before this `SUBSCRIBE`, which arrives late.
                            answer.push_str(&message(&main, "before"));
                            for channel in channels {
                                answer.push_str(&confirmation("subscribe", channel));
                            }
                            answer.push_str(&message(&main, "after"));
                        }
                        if socket.write_all(answer.as_bytes()).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        stub
    }

    /// A connection that stops answering is replaced when an outer time limit ends the call, once for any number of
    /// calls that were cut short together, and the replacement does not depend on the call that started it.
    #[tokio::test]
    async fn a_silent_connection_is_replaced_once() {
        let Stub { url, accepted, .. } = silent_server().await;
        let store = RedisSessionStore::connect(&url, "x").await.unwrap();
        let start = accepted.load(Ordering::SeqCst);
        let calls = (0..50).map(|_| timeout(Duration::from_millis(100), store.position()));
        let results = futures_util::future::join_all(calls).await;
        assert!(results.iter().all(Result::is_err));
        timeout(Duration::from_secs(10), async {
            while accepted.load(Ordering::SeqCst) == start {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(accepted.load(Ordering::SeqCst), start + 1);
    }

    /// A subscription ends when the connection it was made on is replaced, whoever replaces it, and a subscription
    /// whose connection was replaced while `SUBSCRIBE` waited for its answer is over at once.
    #[tokio::test]
    async fn a_subscription_ends_with_its_connection() {
        let stub = silent_server().await;
        let broker = RedisBroker::connect(&stub.url, "x").await.unwrap();
        let mut stream = broker.subscribe().await.unwrap();
        broker.shared.subscriber.replace(0).await;
        assert!(
            timeout(Duration::from_secs(10), stream.next())
                .await
                .unwrap()
                .is_none()
        );
        // The connection is replaced while the server has not answered `SUBSCRIBE` yet.
        stub.stall.store(true, Ordering::SeqCst);
        let before = stub.subscribes.load(Ordering::SeqCst);
        let swap = async {
            while stub.subscribes.load(Ordering::SeqCst) == before {
                sleep(Duration::from_millis(5)).await;
            }
            // Past the pause between two replacements.
            sleep(Duration::from_millis(1100)).await;
            broker.shared.subscriber.replace(1).await;
            stub.go.notify_one();
        };
        let (late, ()) = tokio::join!(broker.subscribe(), swap);
        let mut late = late.unwrap();
        assert!(
            timeout(Duration::from_secs(10), late.next())
                .await
                .unwrap()
                .is_none()
        );
    }

    /// A payload that the connection reads before the confirmation of a `SUBSCRIBE` was published before it, so
    /// that the new stream leaves it out; what follows the confirmation arrives (WM-C3).
    #[tokio::test]
    async fn a_late_payload_does_not_reach_a_new_subscription() {
        let stub = silent_server().await;
        let broker = RedisBroker::connect(&stub.url, "x").await.unwrap();
        for _ in 0..2 {
            let mut stream = broker.subscribe().await.unwrap();
            let received = timeout(Duration::from_secs(10), stream.next())
                .await
                .unwrap();
            assert_eq!(received, Some(Bytes::from_static(b"after")));
        }
    }

    /// Returns the URL of the Redis of the tests.
    fn url() -> String {
        std::env::var("REDIS_URL").expect("REDIS_URL names the Redis of the tests")
    }

    /// Returns a name no other test uses, so that parallel runs share no key.
    fn unique_name() -> String {
        format!("test-{}", SessionKey::generate().unwrap().as_str())
    }

    /// The Redis broker passes the contract of brokers.
    #[tokio::test]
    #[ignore = "needs REDIS_URL"]
    async fn redis_broker_keeps_the_contract() {
        let name = unique_name();
        let first = RedisBroker::connect(&url(), &name).await.unwrap();
        let second = RedisBroker::connect(&url(), &name).await.unwrap();
        broker_contract(&first, &second).await;
    }

    /// The Redis store passes the contract of stores; its sessions live one second in the check of expiry.
    #[tokio::test]
    #[ignore = "needs REDIS_URL"]
    async fn redis_store_keeps_the_contract() {
        let name = unique_name();
        let first = RedisSessionStore::connect(&url(), &name)
            .await
            .unwrap()
            .max_entries(100);
        let second = RedisSessionStore::connect(&url(), &name)
            .await
            .unwrap()
            .max_entries(100);
        store_contract(&first, &second, Duration::from_secs(1)).await;
        // Deletes the log: the sessions of the checks were taken or have expired.
        let mut connection = first.writes.lease();
        let _: i64 = redis::cmd("DEL")
            .arg(&first.log)
            .query_async(&mut *connection)
            .await
            .unwrap();
    }

    /// A subscription is made again after its connection is killed: a payload published afterwards arrives.
    #[tokio::test]
    #[ignore = "needs REDIS_URL"]
    async fn redis_broker_resubscribes_after_a_lost_connection() {
        let name = unique_name();
        let broker = RedisBroker::connect(&url(), &name).await.unwrap();
        let mut first = broker.subscribe().await.unwrap();
        let mut admin = redis::Client::open(url())
            .unwrap()
            .get_multiplexed_async_connection()
            .await
            .unwrap();
        // Only the connection of this broker is killed: other tests share the server.
        let id: i64 = redis::cmd("CLIENT")
            .arg("ID")
            .query_async(&mut *broker.shared.subscriber.lease())
            .await
            .unwrap();
        let _: i64 = redis::cmd("CLIENT")
            .arg("KILL")
            .arg("ID")
            .arg(id)
            .query_async(&mut admin)
            .await
            .unwrap();
        // The stream ends when the connection is lost; the server then subscribes again.
        assert!(
            timeout(Duration::from_secs(10), first.next())
                .await
                .unwrap()
                .is_none()
        );
        sleep(Duration::from_secs(2)).await;
        let mut second = broker.subscribe().await.unwrap();
        broker.publish(Bytes::from_static(b"after")).await.unwrap();
        let received = timeout(Duration::from_secs(10), second.next())
            .await
            .unwrap();
        assert_eq!(received, Some(Bytes::from_static(b"after")));
    }
}
