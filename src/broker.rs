//! Delivery between nodes: the broker trait, the envelope that crosses it, and the tasks at both ends (the adapter of
//! socket.io).
//!
//! An emission is delivered to the clients of its own node first. When the application has a broker, it is then put
//! in a queue, and one task takes it out in order, gives it the next sequence number and publishes it. Another task
//! reads what the broker delivers, checks it and delivers it to the clients of its node.

use std::{
    collections::HashMap,
    error::Error,
    fmt,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{body::Bytes, extract::ws::Utf8Bytes};
use futures_util::{
    StreamExt,
    stream::{self, BoxStream},
};
use pravel::BoxFuture;
use serde::{Deserialize, Serialize};
use tokio::{
    sync::{broadcast, mpsc, watch},
    time::{Instant, sleep, timeout},
};

use crate::{
    ClientId, WsServer,
    adapter::Phase,
    client::random_u64,
    recovery::{Offset, Runtime},
    rooms::Audience,
};

/// The most names one target list of an envelope may hold.
pub(crate) const MAX_NAMES: usize = 1024;

/// The longest name of a room or an identity in an envelope.
pub(crate) const MAX_NAME_LEN: usize = 1024;

/// What an envelope may weigh beyond its escaped frame: the targets and the fields around them.
const ENVELOPE_SLACK: usize = 64 * 1024;

/// Returns the most bytes an envelope or a log entry may have when its frame has at most `frame_limit`: the frame
/// is JSON text inside JSON, so every quote and backslash of it doubles.
pub(crate) fn payload_limit(frame_limit: usize) -> usize {
    frame_limit.saturating_mul(2).saturating_add(ENVELOPE_SLACK)
}

/// What the targets of an emission may weigh in an envelope, which the slack around its frame has room for.
const TARGETS_BYTES: usize = 48 * 1024;

/// Tells whether the targets of an emission fit what other nodes accept: at most 1,024 names in a list, none over
/// 1,024 bytes, and no more than 48 KiB in all. Checked where the emission is made.
pub(crate) fn names_fit(audience: &Audience) -> bool {
    let lists = [
        &audience.rooms,
        &audience.identities,
        &audience.except_rooms,
    ];
    let clients = audience.clients.len().max(audience.except_clients.len());
    let names = lists
        .into_iter()
        .all(|list| list.len() <= MAX_NAMES && list.iter().all(|name| name.len() <= MAX_NAME_LEN));
    let bytes: usize = lists
        .into_iter()
        .flatten()
        .map(|name| escaped_len(name) + 3)
        .sum::<usize>()
        + (audience.clients.len() + audience.except_clients.len()) * 36;
    clients <= MAX_NAMES && names && bytes <= TARGETS_BYTES
}

/// Returns how many bytes a name takes inside a JSON string: control characters become six, quotes and backslashes
/// two.
fn escaped_len(name: &str) -> usize {
    name.chars()
        .map(|c| match c {
            '"' | '\\' => 2,
            c if c.is_control() => 6,
            c => c.len_utf8(),
        })
        .sum()
}

/// What the `offset` field adds to a frame, at most: `,"offset":"<u64>-<u64>"` is 12 bytes of text and two numbers
/// of 20 digits. The limit on a frame counts it at its longest, because the offset is known only after the entry is
/// logged, when the emission can no longer fail.
pub(crate) const OFFSET_FIELD: usize = 53;

/// How long a warning that repeats waits before it is written again.
const WARN_EVERY: Duration = Duration::from_secs(10);

/// How long one `publish` may take. Beyond it the envelope is lost, as with a failure.
const PUBLISH_WAIT: Duration = Duration::from_secs(5);

/// How many nodes the table of sequence numbers remembers, and how long it remembers a silent one.
const MAX_NODES: usize = 1024;
const NODE_MEMORY: Duration = Duration::from_secs(600);

/// A failure of a broker or of a session store; the text is for logs.
#[derive(Debug)]
pub struct WsError(Box<dyn Error + Send + Sync>);

/// A broker failure.
pub type WsBrokerError = WsError;

/// A session store failure.
pub type WsStoreError = WsError;

/// The cause of the error `leave` and `set_identity` return when another connection holds the session.
#[derive(Debug)]
struct Superseded;

impl fmt::Display for Superseded {
    /// Says what happened.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("another connection took over the session of this client")
    }
}

impl Error for Superseded {}

impl WsError {
    /// Wraps the cause.
    pub fn new(cause: impl Into<Box<dyn Error + Send + Sync>>) -> Self {
        Self(cause.into())
    }

    /// Makes the error that says another connection holds the session now.
    pub(crate) fn superseded() -> Self {
        Self::new(Superseded)
    }

    /// Tells whether the error is the one of a session that another connection took over: the change was made on
    /// this node, but the session keeps its old state, and this connection is being closed.
    pub fn is_superseded(&self) -> bool {
        self.0.is::<Superseded>()
    }
}

impl fmt::Display for WsError {
    /// Writes the cause.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl Error for WsError {}

/// Carries encoded emissions between the nodes that serve the same gateways (the socket.io adapter). The payloads
/// are opaque to the broker; the crate encodes and checks them. Implement it for NATS, PostgreSQL `NOTIFY`, or
/// anything that delivers a message to every subscriber.
///
/// A broker must keep the order of the payloads of one publisher. It may lose payloads, deliver them twice, and
/// deliver a node's own payloads back to it: the server copes.
pub trait WsBroker: Send + Sync + 'static {
    /// Publishes a payload to every node, this one included or not. Fails when the broker cannot take it; the
    /// server does not retry it, because a retry would reorder payloads.
    fn publish(&self, payload: Bytes) -> BoxFuture<'_, Result<(), WsBrokerError>>;
    /// Returns the payloads published from now on by any node. The stream ends, or the call fails, when the
    /// connection is lost; the server then calls it again after a delay.
    fn subscribe(&self) -> BoxFuture<'_, Result<BoxStream<'static, Bytes>, WsBrokerError>>;
}

/// A broker for one process, for tests and for several servers in one binary. Clones share the channel.
#[derive(Clone)]
pub struct MemoryBroker {
    channel: broadcast::Sender<Bytes>,
}

impl Default for MemoryBroker {
    /// Creates a broker, as [`new`](Self::new) does.
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryBroker {
    /// Creates a broker that keeps up to 1,024 payloads for a slow subscriber, which then loses the oldest.
    pub fn new() -> Self {
        Self {
            channel: broadcast::channel(1024).0,
        }
    }
}

impl WsBroker for MemoryBroker {
    /// Sends the payload to every subscriber; with none, it is dropped.
    fn publish(&self, payload: Bytes) -> BoxFuture<'_, Result<(), WsBrokerError>> {
        Box::pin(async move {
            // A channel without receivers has nobody to tell.
            let _ = self.channel.send(payload);
            Ok(())
        })
    }

    /// Subscribes at the moment of the call; a subscriber that lags loses the oldest payloads and says so in a log.
    fn subscribe(&self) -> BoxFuture<'_, Result<BoxStream<'static, Bytes>, WsBrokerError>> {
        Box::pin(async move {
            let receiver = self.channel.subscribe();
            let payloads = stream::unfold(receiver, |mut receiver| async move {
                loop {
                    match receiver.recv().await {
                        Ok(payload) => return Some((payload, receiver)),
                        Err(broadcast::error::RecvError::Lagged(lost)) => {
                            tracing::warn!("a memory broker subscriber lost {lost} payloads");
                        }
                        Err(broadcast::error::RecvError::Closed) => return None,
                    }
                }
            });
            Ok(payloads.boxed())
        })
    }
}

/// Lets a warning through once in a while, and counts what it held back.
#[derive(Default)]
pub(crate) struct Limiter {
    last: Mutex<Option<Instant>>,
    held_back: AtomicU64,
}

impl Limiter {
    /// Returns the number of warnings held back since the last one when this one may be written, or `None` when it
    /// must wait.
    pub(crate) fn permit(&self) -> Option<u64> {
        let mut last = self.last.lock().unwrap_or_else(PoisonError::into_inner);
        let now = Instant::now();
        if last.is_some_and(|last| now.duration_since(last) < WARN_EVERY) {
            self.held_back.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        *last = Some(now);
        Some(self.held_back.swap(0, Ordering::Relaxed))
    }
}

/// The targets of an envelope as they go over the wire.
#[derive(Serialize, Deserialize, Default)]
pub(crate) struct WireTo {
    #[serde(default)]
    rooms: Vec<String>,
    #[serde(default)]
    clients: Vec<String>,
    #[serde(default)]
    identities: Vec<String>,
}

/// The exceptions of an envelope as they go over the wire.
#[derive(Serialize, Deserialize, Default)]
pub(crate) struct WireExcept {
    #[serde(default)]
    rooms: Vec<String>,
    #[serde(default)]
    clients: Vec<String>,
}

impl Audience {
    /// Writes the audience in its wire form.
    pub(crate) fn to_wire(&self) -> (WireTo, WireExcept) {
        /// Writes room or identity names.
        fn names(names: &[Arc<str>]) -> Vec<String> {
            names.iter().map(|name| name.to_string()).collect()
        }
        /// Writes client ids.
        fn ids(ids: &[ClientId]) -> Vec<String> {
            ids.iter().map(ToString::to_string).collect()
        }
        (
            WireTo {
                rooms: names(&self.rooms),
                clients: ids(&self.clients),
                identities: names(&self.identities),
            },
            WireExcept {
                rooms: names(&self.except_rooms),
                clients: ids(&self.except_clients),
            },
        )
    }

    /// Reads an audience from its wire form. Returns `None` for lists that are too long, names that are too long
    /// and ids that are not ids.
    pub(crate) fn from_wire(to: WireTo, except: WireExcept) -> Option<Self> {
        /// Checks the length of a list and of its names.
        fn short(list: &[String]) -> bool {
            list.len() <= MAX_NAMES && list.iter().all(|name| name.len() <= MAX_NAME_LEN)
        }
        /// Reads client ids.
        fn ids(list: &[String]) -> Option<Vec<ClientId>> {
            list.iter().map(|text| ClientId::parse(text)).collect()
        }
        /// Reads room or identity names.
        fn names(list: Vec<String>) -> Vec<Arc<str>> {
            list.into_iter().map(Arc::from).collect()
        }
        let lists = [
            &to.rooms,
            &to.clients,
            &to.identities,
            &except.rooms,
            &except.clients,
        ];
        if !lists.into_iter().all(|list| short(list)) {
            return None;
        }
        Some(Self {
            clients: ids(&to.clients)?,
            except_clients: ids(&except.clients)?,
            rooms: names(to.rooms),
            identities: names(to.identities),
            except_rooms: names(except.rooms),
        })
    }
}

/// An envelope as this node writes it.
#[derive(Serialize)]
struct EnvelopeOut<'a> {
    v: u8,
    node: &'a str,
    seq: u64,
    to: &'a WireTo,
    except: &'a WireExcept,
    frame: &'a str,
    offset: Option<String>,
}

/// An envelope as a broker delivers it, before its checks.
#[derive(Deserialize)]
struct EnvelopeIn {
    v: u64,
    node: String,
    seq: u64,
    to: WireTo,
    except: WireExcept,
    frame: String,
    #[serde(default)]
    offset: Option<String>,
}

/// A log entry as this node writes it: an envelope without the node, the sequence number and the offset.
#[derive(Serialize)]
struct EntryOut<'a> {
    v: u8,
    to: &'a WireTo,
    except: &'a WireExcept,
    frame: &'a str,
}

/// A log entry as a store returns it, before its checks.
#[derive(Deserialize)]
struct EntryIn {
    v: u64,
    to: WireTo,
    except: WireExcept,
    frame: String,
}

/// Encodes a log entry (MN-K10). Returns `None` when it cannot be encoded.
pub(crate) fn encode_entry(audience: &Audience, frame: &str) -> Option<Bytes> {
    let (to, except) = audience.to_wire();
    let entry = EntryOut {
        v: 1,
        to: &to,
        except: &except,
        frame,
    };
    serde_json::to_vec(&entry).ok().map(Bytes::from)
}

/// What the log holds in place of the emissions that were not logged, because the store was down: a replay that
/// reaches it cannot be complete. It is not an entry, so `decode_entry` refuses it.
pub(crate) const GAP_MARK: &[u8] = br#"{"v":1,"gap":true}"#;

/// Reads a log entry returned by a store: the audience and the frame without its offset. Returns `None` for
/// anything that does not pass the checks of untrusted data (MN-F7), and for [`GAP_MARK`]. `frame_limit` is the
/// most a frame may have.
pub(crate) fn decode_entry(entry: &[u8], frame_limit: usize) -> Option<(Audience, String)> {
    if entry.len() > payload_limit(frame_limit) {
        return None;
    }
    let EntryIn {
        v,
        to,
        except,
        frame,
    } = serde_json::from_slice(entry).ok()?;
    if v != 1 || frame.len() > frame_limit {
        return None;
    }
    Some((Audience::from_wire(to, except)?, frame))
}

/// Adds `"offset"` to a frame `{"event":..,"data":..}`, which the crate wrote and so ends with a closing brace.
/// Returns `None` for a frame that does not.
pub(crate) fn with_offset(frame: &str, offset: Offset) -> Option<String> {
    let open = frame.strip_suffix('}')?;
    Some(format!("{open},\"offset\":\"{offset}\"}}"))
}

/// An emission waiting for the broker.
pub(crate) struct Pending {
    audience: Audience,
    frame: Utf8Bytes,
    offset: Option<Offset>,
}

impl Pending {
    /// Returns what the emission weighs in the queue.
    fn cost(&self) -> usize {
        self.frame.as_str().len() + 256
    }
}

/// What is waiting for the broker: emissions, and the bytes they weigh.
#[derive(Default)]
pub(crate) struct Waiting {
    emissions: AtomicUsize,
    bytes: AtomicUsize,
}

impl Waiting {
    /// Tells how many emissions are waiting.
    pub(crate) fn count(&self) -> usize {
        self.emissions.load(Ordering::Acquire)
    }
}

/// The way out of this node: the queue in front of the broker.
pub(crate) struct Link {
    queue: mpsc::UnboundedSender<Pending>,
    /// Emissions in the queue and the one being published.
    waiting: Arc<Waiting>,
    capacity: usize,
    capacity_bytes: usize,
    dropped: Limiter,
}

impl Link {
    /// Creates the queue, which holds `capacity` emissions and `capacity_bytes` bytes, and its receiving end.
    pub(crate) fn new(
        capacity: usize,
        capacity_bytes: usize,
    ) -> (Self, mpsc::UnboundedReceiver<Pending>, Arc<Waiting>) {
        let (queue, receiver) = mpsc::unbounded_channel();
        let waiting = Arc::new(Waiting::default());
        let link = Self {
            queue,
            waiting: waiting.clone(),
            capacity,
            capacity_bytes,
            dropped: Limiter::default(),
        };
        (link, receiver, waiting)
    }

    /// Queues an emission for the broker without waiting. Drops it, and counts it for a warning, when the queue is
    /// full in emissions or in bytes (MN-F1).
    pub(crate) fn enqueue(&self, audience: Audience, frame: Utf8Bytes, offset: Option<Offset>) {
        let pending = Pending {
            audience,
            frame,
            offset,
        };
        let cost = pending.cost();
        let emissions = self.waiting.emissions.fetch_add(1, Ordering::AcqRel);
        let bytes = self.waiting.bytes.fetch_add(cost, Ordering::AcqRel);
        if emissions >= self.capacity || bytes + cost > self.capacity_bytes {
            self.waiting.release(cost);
            if let Some(more) = self.dropped.permit() {
                tracing::warn!(
                    "an emission was not sent to other nodes: the broker is too slow ({more} more since the last message)"
                );
            }
            return;
        }
        if self.queue.send(pending).is_err() {
            self.waiting.release(cost);
        }
    }
}

impl Waiting {
    /// Takes one emission of `cost` bytes out of the count.
    fn release(&self, cost: usize) {
        self.emissions.fetch_sub(1, Ordering::AcqRel);
        self.bytes.fetch_sub(cost, Ordering::AcqRel);
    }
}

/// What the broker part of a server is: the queue in front of it, the recovery part when it is on, and the
/// largest frame an emission to other nodes or to the log may have.
pub(crate) struct Cluster {
    pub(crate) link: Option<Link>,
    pub(crate) recovery: Option<Arc<Runtime>>,
    pub(crate) frame_limit: usize,
}

/// Takes emissions out of the queue in order and publishes them, until every connection has ended and the queue is
/// empty: what the disconnect hooks emit at shutdown goes out too.
pub(crate) async fn publish_loop(
    broker: Arc<dyn WsBroker>,
    mut queue: mpsc::UnboundedReceiver<Pending>,
    waiting: Arc<Waiting>,
    node: u64,
    mut phase: watch::Receiver<Phase>,
) {
    let node = format!("{node:016x}");
    let failures = Limiter::default();
    let mut seq = 0_u64;
    loop {
        let pending = tokio::select! {
            biased;
            pending = queue.recv() => pending,
            _ = finished(&mut phase) => queue.try_recv().ok(),
        };
        let Some(pending) = pending else {
            return;
        };
        // The number is given here, by the only task that reads the queue, so that numbers and queue agree.
        let payload = envelope(&node, seq, &pending);
        seq += 1;
        let published = match payload {
            Some(payload) => timeout(PUBLISH_WAIT, broker.publish(payload))
                .await
                .map_err(|_| "it took too long".to_owned())
                .and_then(|published| published.map_err(|error| error.to_string())),
            None => Err("the envelope could not be encoded".to_owned()),
        };
        waiting.release(pending.cost());
        if let Err(error) = published
            && let Some(more) = failures.permit()
        {
            tracing::warn!(
                "publishing to the broker failed: {error} ({more} more failures since the last message)"
            );
        }
    }
}

/// Resolves when every connection has ended, or the adapter is gone.
async fn finished(phase: &mut watch::Receiver<Phase>) {
    // A closed channel means the adapter is gone, which is the same thing.
    let _ = phase.wait_for(|phase| *phase == Phase::Done).await;
}

/// Encodes an envelope. Returns `None` when it cannot be encoded.
fn envelope(node: &str, seq: u64, pending: &Pending) -> Option<Bytes> {
    let (to, except) = pending.audience.to_wire();
    let envelope = EnvelopeOut {
        v: 1,
        node,
        seq,
        to: &to,
        except: &except,
        frame: pending.frame.as_str(),
        offset: pending.offset.map(|offset| offset.to_string()),
    };
    serde_json::to_vec(&envelope).ok().map(Bytes::from)
}

/// The way in to this node: what the broker delivers is checked here and handed to the clients.
pub(crate) struct Inbox {
    server: Arc<WsServer>,
    frame_limit: usize,
    /// For each other node, the highest sequence number seen and when.
    seen: Mutex<HashMap<u64, (u64, Instant)>>,
}

impl Inbox {
    /// Creates the inbox of `server`.
    pub(crate) fn new(server: Arc<WsServer>, frame_limit: usize) -> Self {
        Self {
            server,
            frame_limit,
            seen: Mutex::new(HashMap::new()),
        }
    }

    /// Checks a payload and delivers its frame to the matching clients of this node. A payload that is not valid,
    /// comes from this node, or repeats or precedes one already seen is dropped (MN-F3, MN-F4, MN-F7).
    pub(crate) fn receive(&self, payload: &[u8]) {
        if payload.len() > payload_limit(self.frame_limit) {
            tracing::debug!("a payload from the broker is too large and was dropped");
            return;
        }
        let Ok(envelope) = serde_json::from_slice::<EnvelopeIn>(payload) else {
            tracing::debug!("a payload from the broker is not an envelope and was dropped");
            return;
        };
        let EnvelopeIn {
            v,
            node,
            seq,
            to,
            except,
            frame,
            offset,
        } = envelope;
        let offset = offset.as_deref().map(Offset::parse);
        let node = (node.len() == 16 && node.bytes().all(|byte| byte.is_ascii_hexdigit()))
            .then(|| u64::from_str_radix(&node, 16).ok())
            .flatten();
        let (Some(node), true, true, Some(audience)) = (
            node,
            v == 1 && offset != Some(None),
            frame.len() <= self.frame_limit,
            Audience::from_wire(to, except),
        ) else {
            tracing::debug!("an envelope from the broker is not valid and was dropped");
            return;
        };
        if node == self.server.node() || !self.fresh(node, seq) {
            return;
        }
        let offset = offset.flatten();
        if let Some(offset) = offset
            && let Some(recovery) = self.server.recovery()
        {
            recovery.observe(offset);
        }
        self.server
            .deliver(&audience, &Utf8Bytes::from(frame), offset);
    }

    /// Records the sequence number of a node and tells whether it is above every one seen from that node.
    fn fresh(&self, node: u64, seq: u64) -> bool {
        let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        let now = Instant::now();
        if let Some((highest, heard)) = seen.get_mut(&node) {
            let stale = now.duration_since(*heard) > NODE_MEMORY;
            if !stale && seq <= *highest {
                return false;
            }
            (*highest, *heard) = (seq, now);
            return true;
        }
        if seen.len() >= MAX_NODES {
            seen.retain(|_, (_, heard)| now.duration_since(*heard) <= NODE_MEMORY);
        }
        if seen.len() >= MAX_NODES {
            let quietest = seen
                .iter()
                .min_by_key(|(_, (_, heard))| *heard)
                .map(|(node, _)| *node);
            if let Some(quietest) = quietest {
                seen.remove(&quietest);
            }
        }
        seen.insert(node, (seq, now));
        true
    }
}

/// Subscribes to the broker and gives what it delivers to the inbox, again and again, until shutdown begins. A lost
/// subscription is renewed after a delay that starts at 100 milliseconds and doubles up to 10 seconds, with full
/// jitter (MN-F2).
pub(crate) async fn subscribe_loop(
    broker: Arc<dyn WsBroker>,
    inbox: Arc<Inbox>,
    mut phase: watch::Receiver<Phase>,
) {
    let mut delay = Duration::from_millis(100);
    loop {
        tokio::select! {
            () = listen(&broker, &inbox, &mut delay) => {}
            () = finished(&mut phase) => return,
        }
        let wait = Duration::from_nanos(random_u64() % (delay.as_nanos() as u64 + 1));
        delay = (delay * 2).min(Duration::from_secs(10));
        tokio::select! {
            () = sleep(wait) => {}
            () = finished(&mut phase) => return,
        }
    }
}

/// Subscribes once and gives the payloads to the inbox until the stream ends or the subscription fails. The delay
/// goes back to its start when a payload arrived.
async fn listen(broker: &Arc<dyn WsBroker>, inbox: &Inbox, delay: &mut Duration) {
    let mut payloads = match broker.subscribe().await {
        Ok(payloads) => payloads,
        Err(error) => {
            tracing::warn!("subscribing to the broker failed: {error}");
            return;
        }
    };
    tracing::info!("this node subscribed to the broker");
    while let Some(payload) = payloads.next().await {
        *delay = Duration::from_millis(100);
        inbox.receive(&payload);
    }
    tracing::warn!("the broker subscription ended; subscribing again");
}
