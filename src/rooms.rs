//! Rooms, identities, and the emission that targets them (`socket.join`, `server.to(room).emit` of socket.io).
//!
//! Rooms and identities are indexes of one node: `room -> clients`, `identity -> clients`, `id -> client`. There is
//! no room state shared between nodes. An emission names its targets, and each node resolves them against its own
//! index, so a client is only ever in rooms of the node that serves it.

use std::{
    collections::{HashMap, HashSet, hash_map::Entry},
    sync::{Arc, Mutex, atomic::AtomicU64, atomic::Ordering},
};

use axum::extract::ws::Utf8Bytes;
use pravel::Result;
use serde::Serialize;

use crate::{
    ClientId, WsClient, WsError, WsSendError, WsServer,
    broker::{OFFSET_FIELD, encode_entry, names_fit, with_offset},
    client::{encode_text, locked},
    recovery::{Offset, Saved},
};

/// Who an emission is for and who it leaves out. Without targets it is for everyone.
#[derive(Clone, Default)]
pub(crate) struct Audience {
    pub(crate) rooms: Vec<Arc<str>>,
    pub(crate) clients: Vec<ClientId>,
    pub(crate) identities: Vec<Arc<str>>,
    pub(crate) except_rooms: Vec<Arc<str>>,
    pub(crate) except_clients: Vec<ClientId>,
}

impl Audience {
    /// Tells whether there are no targets, which means every client.
    fn everyone(&self) -> bool {
        self.rooms.is_empty() && self.clients.is_empty() && self.identities.is_empty()
    }

    /// Tells whether an emission with this audience, at this position of the log, is for `client`: its id, its
    /// rooms and its identity, each from the position it began at. Used for the entries of the log, which the
    /// index cannot answer for. A room or an identity that began after `at` does not count.
    pub(crate) fn matches_at(&self, client: &WsClient, at: Offset) -> bool {
        let id = client.id();
        let state = locked(&client.inner.state);
        let member = |room: &Arc<str>| {
            state
                .rooms
                .get(room)
                .is_some_and(|from| from.is_none_or(|from| at > from))
        };
        let identified = state.identity.as_ref().is_some_and(|identity| {
            self.identities.contains(identity) && state.identity_from.is_none_or(|from| at > from)
        });
        let left_out = self.except_clients.contains(&id) || self.except_rooms.iter().any(member);
        !left_out
            && (self.everyone()
                || self.clients.contains(&id)
                || self.rooms.iter().any(member)
                || identified)
    }
}

/// The clients of one node, by connection, id, room and identity. Everything is under one lock, so that the four
/// maps always agree.
pub(crate) struct Registry {
    index: Mutex<Index>,
    next_key: AtomicU64,
}

/// The maps of a registry. Clients are keyed by the key of their connection, which is not their id: after a
/// recovery two connections may have had the same id.
#[derive(Default)]
struct Index {
    clients: HashMap<u64, WsClient>,
    /// The connection that holds each id.
    ids: HashMap<ClientId, u64>,
    rooms: HashMap<Arc<str>, HashSet<u64>>,
    identities: HashMap<Arc<str>, HashSet<u64>>,
}

impl Index {
    /// Takes a connection out of every map and returns it. An id it held is released only if it still holds it.
    fn purge(&mut self, key: u64) -> Option<WsClient> {
        let client = self.clients.remove(&key)?;
        {
            let state = locked(&client.inner.state);
            for room in state.rooms.keys() {
                Self::leave(&mut self.rooms, room, key);
            }
            if let Some(identity) = &state.identity {
                Self::leave(&mut self.identities, identity, key);
            }
        }
        let id = client.id();
        if self.ids.get(&id) == Some(&key) {
            self.ids.remove(&id);
        }
        Some(client)
    }

    /// Takes a connection out of one set, and the set out of its map when it is empty.
    fn leave(sets: &mut HashMap<Arc<str>, HashSet<u64>>, name: &str, key: u64) {
        if let Some(set) = sets.get_mut(name) {
            set.remove(&key);
            if set.is_empty() {
                sets.remove(name);
            }
        }
    }
}

impl Registry {
    /// Creates an empty registry.
    pub(crate) fn new() -> Self {
        Self {
            index: Mutex::default(),
            next_key: AtomicU64::new(0),
        }
    }

    /// Returns a key no other connection of this node has.
    pub(crate) fn next_key(&self) -> u64 {
        self.next_key.fetch_add(1, Ordering::Relaxed)
    }

    /// Lists a connection. It also becomes the one `to_client` finds for its id.
    pub(crate) fn add(&self, client: &WsClient) {
        let mut index = locked(&self.index);
        index.clients.insert(client.inner.key, client.clone());
        index.ids.insert(client.id(), client.inner.key);
    }

    /// Makes a connection the holder of its id. A connection of this node that held it before is taken out of the
    /// index, rooms and identity included, and returned: it was replaced by this one, and the caller closes it. No
    /// emission reaches the client twice, and removing the old connection later removes nothing of this one.
    pub(crate) fn claim(&self, client: &WsClient) -> Option<WsClient> {
        let mut index = locked(&self.index);
        let key = client.inner.key;
        if !index.clients.contains_key(&key) {
            return None;
        }
        let old = index.ids.insert(client.id(), key)?;
        (old != key).then(|| index.purge(old)).flatten()
    }

    /// Gives a connection another id, which it does not hold yet: `to_client` does not find it until `claim`.
    pub(crate) fn retarget(&self, client: &WsClient, id: ClientId) {
        let mut index = locked(&self.index);
        let key = client.inner.key;
        let current = client.id();
        if index.ids.get(&current) == Some(&key) {
            index.ids.remove(&current);
        }
        client.set_id(id);
    }

    /// Takes a connection out of the index, with its rooms and identity, unless another one replaced it.
    pub(crate) fn remove(&self, client: &WsClient) {
        locked(&self.index).purge(client.inner.key);
    }

    /// Returns every client.
    pub(crate) fn all(&self) -> Vec<WsClient> {
        locked(&self.index).clients.values().cloned().collect()
    }

    /// Returns the clients in a room.
    pub(crate) fn room(&self, room: &str) -> Vec<WsClient> {
        let index = locked(&self.index);
        let members = index.rooms.get(room).into_iter().flatten();
        members
            .filter_map(|key| index.clients.get(key).cloned())
            .collect()
    }

    /// Returns the clients an audience is for, each once.
    pub(crate) fn resolve(&self, audience: &Audience) -> Vec<WsClient> {
        let index = locked(&self.index);
        let mut left_out: HashSet<u64> = HashSet::new();
        for room in &audience.except_rooms {
            left_out.extend(index.rooms.get(room).into_iter().flatten());
        }
        for id in &audience.except_clients {
            left_out.extend(index.ids.get(id));
        }
        let wanted: HashSet<u64> = if audience.everyone() {
            index.clients.keys().copied().collect()
        } else {
            let mut wanted = HashSet::new();
            for room in &audience.rooms {
                wanted.extend(index.rooms.get(room).into_iter().flatten());
            }
            for identity in &audience.identities {
                wanted.extend(index.identities.get(identity).into_iter().flatten());
            }
            for id in &audience.clients {
                wanted.extend(index.ids.get(id));
            }
            wanted
        };
        wanted
            .into_iter()
            .filter(|key| !left_out.contains(key))
            .filter_map(|key| index.clients.get(&key).cloned())
            .collect()
    }

    /// Adds a client to a room, unless it has left the index or is in it already. `from` is the position of the log
    /// the client joined at, `None` for the start of its session.
    fn join(&self, client: &WsClient, room: Arc<str>, from: Option<Offset>, restored: bool) {
        let mut index = locked(&self.index);
        let key = client.inner.key;
        if !index.clients.contains_key(&key) {
            return;
        }
        let mut state = locked(&client.inner.state);
        // A room restored from a stored session is not joined when the client left it meanwhile.
        if restored && state.left.contains(&room) {
            return;
        }
        match state.rooms.entry(room.clone()) {
            Entry::Vacant(slot) => {
                slot.insert(from);
                index.rooms.entry(room).or_default().insert(key);
            }
            // A room joined again with a position keeps the one it had before.
            Entry::Occupied(mut slot) => {
                if from.is_some() && slot.get().is_none() {
                    slot.insert(from);
                }
            }
        }
    }

    /// Takes a client out of a room.
    fn leave(&self, client: &WsClient, room: &str) {
        let mut index = locked(&self.index);
        let key = client.inner.key;
        {
            // Before the session starts, a stored room that is left must not come back with the session.
            let mut state = locked(&client.inner.state);
            if client.inner.recovery.is_some() && state.start.is_none() {
                state.left.insert(room.into());
            }
        }
        if index.clients.contains_key(&key)
            && locked(&client.inner.state).rooms.remove(room).is_some()
        {
            Index::leave(&mut index.rooms, room, key);
        }
    }

    /// Sets the identity of a client, which counts from `from` (`None`: from the start of its session).
    fn identify(&self, client: &WsClient, identity: Arc<str>, from: Option<Offset>) {
        let mut index = locked(&self.index);
        let key = client.inner.key;
        if !index.clients.contains_key(&key) {
            return;
        }
        let previous = {
            let mut state = locked(&client.inner.state);
            state.identity_from = from;
            state.identity.replace(identity.clone())
        };
        if let Some(previous) = previous {
            Index::leave(&mut index.identities, &previous, key);
        }
        index.identities.entry(identity).or_default().insert(key);
    }
}

impl WsClient {
    /// Returns the position of the log a change made now counts from: the highest this node has seen, or `None`
    /// before the session has started, which means its start.
    fn position(&self) -> Option<Offset> {
        let started = locked(&self.inner.state).start.is_some();
        let recovery = self.inner.recovery.as_ref()?;
        started.then(|| recovery.latest())
    }

    /// Adds the client to a room (`socket.join`). Joining a room twice does nothing. A client is only ever in rooms
    /// of the node that serves it. With recovery on, the client is replayed only what is emitted to the room after
    /// this call; the room is written to the session within a quarter of `max_disconnection`.
    pub fn join(&self, room: impl Into<Arc<str>>) {
        let from = self.position();
        let room = room.into();
        locked(&self.inner.state).left.remove(&room);
        self.inner.registry.join(self, room, from, false);
    }

    /// Adds the client to a room it was in before, with the position it joined at.
    pub(crate) fn rejoin(&self, room: Arc<str>, from: Option<Offset>) {
        self.inner.registry.join(self, room, from, true);
    }

    /// Removes the client from a room (`socket.leave`). Does nothing when it was not in it. With recovery on, the
    /// session is written to the store before this returns, so that a recovery cannot bring the room back.
    ///
    /// An error means the session keeps the room, and the client has left it on this node: either the store did not
    /// confirm the session in time (a client that recovers it within `max_disconnection` may get the room back; close
    /// the client when that matters), or [`WsError::is_superseded`] is true, because another connection holds the
    /// session now and this one is being closed. A call made while the session is being stored waits for it, and
    /// then writes. In a connect hook, a room left is also left in the session that is restored: the stored room does
    /// not bring it back, unless the hook joins it again afterwards.
    pub async fn leave(&self, room: &str) -> Result<(), WsError> {
        self.inner.registry.leave(self, room);
        self.write_through().await
    }

    /// Writes the session of the client to the store now. Returns an error when the store did not confirm it.
    async fn write_through(&self) -> Result<(), WsError> {
        let Some(recovery) = &self.inner.recovery else {
            return Ok(());
        };
        match recovery
            .save(std::slice::from_ref(self), recovery.lifetime())
            .await
            .first()
        {
            Some(Saved::Failed) => Err(WsError::new("the store did not confirm the session")),
            Some(Saved::Superseded) => {
                self.supersede();
                Err(WsError::superseded())
            }
            _ => Ok(()),
        }
    }

    /// Returns the rooms of the client, in no particular order (`socket.rooms`). Unlike socket.io, a client is not
    /// in a room named after its id: use `to_client`.
    pub fn rooms(&self) -> Vec<Arc<str>> {
        locked(&self.inner.state).rooms.keys().cloned().collect()
    }

    /// Names the user or account behind the client, for `to_identity` and for recovery. Set it after
    /// authenticating, normally in `handle_connection`; calling it again replaces the value. Not a secret.
    ///
    /// With recovery on, a session is restored only for a connection with the same identity, and the session is
    /// written to the store before this returns. An error means the session keeps the old identity, which is set on
    /// this node: the store did not confirm the session in time (a recovery within `max_disconnection` then finds the
    /// old identity and starts a new session), or [`WsError::is_superseded`] is true.
    /// A client whose hooks set none is bound to a digest of its handshake credentials instead, which keeps one
    /// user from getting the rooms of another; an application that **authenticates in a message and never calls
    /// this** is not protected when its handshake has no credentials, so call it as soon as the user is known. See
    /// [`Recovery`](crate::Recovery).
    pub async fn set_identity(&self, identity: impl Into<Arc<str>>) -> Result<(), WsError> {
        let from = self.position();
        self.inner.registry.identify(self, identity.into(), from);
        self.write_through().await
    }

    /// Returns the identity set with [`set_identity`](Self::set_identity), and nothing else: the digest of the
    /// credentials that recovery uses by default is not an identity.
    pub fn identity(&self) -> Option<Arc<str>> {
        locked(&self.inner.state).identity.clone()
    }

    /// Tells whether this connection took over a session and replayed what it missed (`socket.recovered`). Known
    /// once the `handle_connection` hooks have run: `false` inside them, final in message handlers.
    pub fn recovered(&self) -> bool {
        self.inner.recovered.load(Ordering::Relaxed)
    }
}

impl WsServer {
    /// Starts an emission to every client (`server.emit` of socket.io); `broadcast` is `emitter().emit(..)`.
    pub fn emitter(&self) -> WsEmitter<'_> {
        WsEmitter {
            server: self,
            audience: Audience::default(),
            local: false,
        }
    }

    /// Starts an emission to the clients in `room`, on every node (`server.to(room)`).
    pub fn to(&self, room: impl Into<Arc<str>>) -> WsEmitter<'_> {
        self.emitter().to(room)
    }

    /// Starts an emission to one client, wherever it is connected.
    pub fn to_client(&self, id: ClientId) -> WsEmitter<'_> {
        self.emitter().to_client(id)
    }

    /// Starts an emission to every client with this identity, on every node.
    pub fn to_identity(&self, identity: impl Into<Arc<str>>) -> WsEmitter<'_> {
        self.emitter().to_identity(identity)
    }

    /// Returns the clients in a room on this node only.
    pub fn local_room(&self, room: &str) -> Vec<WsClient> {
        self.registry.room(room)
    }

    /// Sends an event to every connected client on every node; clients that are gone are skipped
    /// (`server.clients.forEach`). A client with too many bytes waiting is disconnected instead of waited for. Fails
    /// only when the data cannot be serialized.
    pub async fn broadcast<T: Serialize>(&self, event: &str, data: T) -> Result<()> {
        self.emitter().emit(event, data).await
    }

    /// Queues a frame for the clients of this node an audience is for. The frame is encoded once, by the caller.
    /// Clients that are gone or too slow are skipped: the connection of a slow one ends by itself.
    pub(crate) fn deliver(&self, audience: &Audience, frame: &Utf8Bytes, offset: Option<Offset>) {
        for client in self.registry.resolve(audience) {
            let _ = client.send_frame(frame, offset);
        }
    }
}

/// An emission being built (`BroadcastOperator` of socket.io). Targets add up: a client in any of them receives
/// the event once. Without targets, every client receives it.
#[must_use = "an emission does nothing until `emit` is called"]
pub struct WsEmitter<'a> {
    server: &'a WsServer,
    audience: Audience,
    local: bool,
}

impl WsEmitter<'_> {
    /// Adds the clients in `room`.
    pub fn to(mut self, room: impl Into<Arc<str>>) -> Self {
        self.audience.rooms.push(room.into());
        self
    }

    /// Adds one client.
    pub fn to_client(mut self, id: ClientId) -> Self {
        self.audience.clients.push(id);
        self
    }

    /// Adds the clients with this identity.
    pub fn to_identity(mut self, identity: impl Into<Arc<str>>) -> Self {
        self.audience.identities.push(identity.into());
        self
    }

    /// Leaves out the clients in `room` (`except`), even when a target names them.
    pub fn except(mut self, room: impl Into<Arc<str>>) -> Self {
        self.audience.except_rooms.push(room.into());
        self
    }

    /// Leaves out one client, such as the sender (`socket.broadcast`).
    pub fn except_client(mut self, id: ClientId) -> Self {
        self.audience.except_clients.push(id);
        self
    }

    /// Delivers on this node only: neither the broker nor the log sees the emission (`local` of socket.io).
    pub fn local(mut self) -> Self {
        self.local = true;
        self
    }

    /// Encodes `{event, data}` once and delivers it to the matching clients of this node, each once. Unless the
    /// emission is `local`, it is also put in the log first when recovery is on, which gives the frame its
    /// `offset`, and then queued for the broker. Fails when `data` cannot be serialized, and, for an emission that
    /// leaves the node, with [`WsSendError::InvalidTargets`] (more than 1,024 targets of a kind, or a name over
    /// 1,024 bytes) or [`WsSendError::TooLarge`] (a frame over `max_node_payload`), before anything is delivered. A
    /// broker or a store that fails is logged, because local delivery happens anyway.
    ///
    /// With recovery on, this waits for the log for at most its `append_timeout`; a store that fails is then
    /// skipped for a few seconds, and the frames go out without an offset.
    pub async fn emit<T: Serialize>(self, event: &str, data: T) -> Result<()> {
        let plain = encode_text(event, &data)?;
        let cluster = self.server.cluster.get();
        let recovery = cluster.and_then(|cluster| cluster.recovery.as_ref());
        let link = cluster.and_then(|cluster| cluster.link.as_ref());
        let remote = !self.local && (recovery.is_some() || link.is_some());
        if let Some(cluster) = cluster.filter(|_| remote) {
            if !names_fit(&self.audience) {
                return Err(WsSendError::InvalidTargets.into());
            }
            // The frame the other nodes get has the offset in it, and the limit counts it.
            let numbered = if recovery.is_some() { OFFSET_FIELD } else { 0 };
            if plain.len() + numbered > cluster.frame_limit {
                return Err(WsSendError::TooLarge.into());
            }
        }
        let (mut frame, mut offset) = (plain, None);
        if remote
            && let Some(recovery) = recovery
            && let Some(entry) = encode_entry(&self.audience, &frame)
            && let Some(logged) = recovery.append(entry).await
            && let Some(numbered) = with_offset(&frame, logged)
        {
            (frame, offset) = (numbered, Some(logged));
        }
        let frame = Utf8Bytes::from(frame);
        self.server.deliver(&self.audience, &frame, offset);
        if remote && let Some(link) = link {
            link.enqueue(self.audience, frame, offset);
        }
        Ok(())
    }
}
