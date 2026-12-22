//! Contract suites for brokers and stores (`WM-C` of the design notes), compiled for tests only.
//!
//! Each suite takes two handles on one broker or store: for the memory ones, a clone; for Redis, a second
//! connection with the same name. The same checks run for every implementation.

use std::time::Duration;

use axum::body::Bytes;
use futures_util::{StreamExt, stream::BoxStream};
use tokio::time::{sleep, timeout};

use crate::{
    MemoryBroker, MemorySessionStore, Offset, Refreshed, Replay, SessionKey, WsBroker,
    WsSessionStore,
};

/// How long a check waits for something that must happen.
const PATIENCE: Duration = Duration::from_secs(10);

/// Returns the next payload of a subscription, or fails the check after [`PATIENCE`].
async fn next(subscription: &mut BoxStream<'static, Bytes>) -> Bytes {
    timeout(PATIENCE, subscription.next())
        .await
        .unwrap()
        .unwrap()
}

/// Runs every broker check on two handles of one broker.
pub(crate) async fn broker_contract<B: WsBroker>(first: &B, second: &B) {
    wm_c1(first, second).await;
    wm_c2(first, second).await;
    wm_c3(first, second).await;
}

/// WM-C1: two subscribers both receive a published payload, with the bytes unchanged.
async fn wm_c1<B: WsBroker>(first: &B, second: &B) {
    let mut one = first.subscribe().await.unwrap();
    let mut two = second.subscribe().await.unwrap();
    let payload = Bytes::from_static(b"{\"v\":1}\xff\x00 bytes");
    first.publish(payload.clone()).await.unwrap();
    assert_eq!(next(&mut one).await, payload);
    assert_eq!(next(&mut two).await, payload);
}

/// WM-C2: the payloads of one publisher arrive in the order they were published.
async fn wm_c2<B: WsBroker>(first: &B, second: &B) {
    let mut subscription = second.subscribe().await.unwrap();
    for number in 0..100 {
        first
            .publish(Bytes::from(format!("ordered {number}")))
            .await
            .unwrap();
    }
    for number in 0..100 {
        assert_eq!(next(&mut subscription).await, format!("ordered {number}"));
    }
}

/// WM-C3: a subscriber created after a publish does not receive it.
async fn wm_c3<B: WsBroker>(first: &B, second: &B) {
    first.publish(Bytes::from_static(b"before")).await.unwrap();
    let mut subscription = second.subscribe().await.unwrap();
    first.publish(Bytes::from_static(b"after")).await.unwrap();
    assert_eq!(next(&mut subscription).await, "after");
}

/// Runs every store check on two handles of one store whose log keeps about 100 entries. `ttl` is how long a
/// session is given in the check of expiry.
pub(crate) async fn store_contract<S: WsSessionStore>(first: &S, second: &S, ttl: Duration) {
    wm_c10(first).await;
    wm_c4(first, second).await;
    wm_c5(first, ttl).await;
    wm_c9(first, second).await;
    wm_c6(first, second).await;
    wm_c7(first).await;
    wm_c8(first, second).await;
}

/// Draws a token for a check.
fn token() -> SessionKey {
    SessionKey::generate().unwrap()
}

/// WM-C4: a stored session is returned by `take` once, whichever handle takes it, and `insert` writes nothing over
/// a record or a tombstone.
async fn wm_c4<S: WsSessionStore>(first: &S, second: &S) {
    let key = token();
    let minute = Duration::from_secs(60);
    let session = Bytes::from_static(b"session \xff bytes");
    first.insert(&key, session.clone(), minute).await.unwrap();
    first
        .insert(&key, Bytes::from_static(b"second insert"), minute)
        .await
        .unwrap();
    assert_eq!(second.take(&key, minute).await.unwrap(), Some(session));
    assert_eq!(first.take(&key, minute).await.unwrap(), None);
    assert_eq!(second.take(&key, minute).await.unwrap(), None);
    // The tombstone is a record: a late insert does not bring the session back.
    first
        .insert(&key, Bytes::from_static(b"late"), minute)
        .await
        .unwrap();
    assert_eq!(first.take(&key, minute).await.unwrap(), None);
}

/// WM-C10 (added by the crate), on a log that has no entry yet: its position is the start, an offset that was never
/// given is a gap, and the start itself is not.
async fn wm_c10<S: WsSessionStore>(store: &S) {
    assert_eq!(store.position().await.unwrap(), Offset::ZERO);
    let seen = Offset { major: 5, minor: 0 };
    assert_eq!(store.read_after(seen, 10).await.unwrap(), Replay::Gap);
    assert_eq!(
        store.read_after(Offset::ZERO, 10).await.unwrap(),
        Replay::Entries(Vec::new())
    );
}

/// WM-C5: a session is gone after its time to live, and removing an unknown key is not an error.
async fn wm_c5<S: WsSessionStore>(store: &S, ttl: Duration) {
    let key = token();
    store
        .insert(&key, Bytes::from_static(b"short lived"), ttl)
        .await
        .unwrap();
    sleep(ttl * 2 + Duration::from_millis(200)).await;
    assert_eq!(store.take(&key, ttl).await.unwrap(), None);
    store.remove(&token()).await.unwrap();
    let kept = token();
    store
        .insert(&kept, Bytes::from_static(b"x"), Duration::from_secs(60))
        .await
        .unwrap();
    store.remove(&kept).await.unwrap();
    assert_eq!(store.take(&kept, ttl).await.unwrap(), None);
}

/// WM-C9 (added by the crate): `refresh` replaces the sessions that exist, says `Taken` for a session that was
/// taken, and `Missing` for one it does not know, without creating either.
async fn wm_c9<S: WsSessionStore>(first: &S, second: &S) {
    let (alive, taken, unknown) = (token(), token(), token());
    let minute = Duration::from_secs(60);
    for key in [&alive, &taken] {
        first
            .insert(key, Bytes::from_static(b"old"), minute)
            .await
            .unwrap();
    }
    assert_eq!(
        second.take(&taken, minute).await.unwrap(),
        Some(Bytes::from_static(b"old"))
    );
    let batch = vec![
        (alive.clone(), Bytes::from_static(b"new")),
        (taken.clone(), Bytes::from_static(b"revived")),
        (unknown.clone(), Bytes::from_static(b"made up")),
    ];
    let answers = first.refresh(batch, minute).await.unwrap();
    assert_eq!(
        answers,
        vec![Refreshed::Kept, Refreshed::Taken, Refreshed::Missing]
    );
    assert_eq!(
        first.take(&alive, minute).await.unwrap(),
        Some(Bytes::from_static(b"new"))
    );
    assert_eq!(first.take(&taken, minute).await.unwrap(), None);
    assert_eq!(first.take(&unknown, minute).await.unwrap(), None);
    // A removed session is missing, not taken.
    let removed = token();
    first
        .insert(&removed, Bytes::from_static(b"x"), minute)
        .await
        .unwrap();
    first.remove(&removed).await.unwrap();
    let answers = first
        .refresh(vec![(removed, Bytes::from_static(b"y"))], minute)
        .await
        .unwrap();
    assert_eq!(answers, vec![Refreshed::Missing]);
}

/// WM-C6: offsets strictly increase, also across two handles of one store.
async fn wm_c6<S: WsSessionStore>(first: &S, second: &S) {
    let mut last: Option<Offset> = None;
    for number in 0..20 {
        let store = if number % 2 == 0 { first } else { second };
        let offset = store
            .append(Bytes::from(format!("entry {number}")))
            .await
            .unwrap();
        assert!(
            last.is_none_or(|last| offset > last),
            "{offset} after {last:?}"
        );
        last = Some(offset);
    }
}

/// WM-C7: `read_after` returns the entries after the offset only, oldest first, and at most `limit`.
async fn wm_c7<S: WsSessionStore>(store: &S) {
    let mut offsets = Vec::new();
    for number in 0..10 {
        offsets.push(
            store
                .append(Bytes::from(format!("read {number}")))
                .await
                .unwrap(),
        );
    }
    let after = *offsets.get(2).unwrap();
    let Replay::Entries(entries) = store.read_after(after, 3).await.unwrap() else {
        panic!("a gap where there is none");
    };
    let expected: Vec<(Offset, Bytes)> = (3..6)
        .map(|number| {
            (
                *offsets.get(number).unwrap(),
                Bytes::from(format!("read {number}")),
            )
        })
        .collect();
    assert_eq!(entries, expected);
}

/// WM-C8: after the log is trimmed past an offset, `read_after` of it is a gap, and `read_after` of the last
/// offset is an empty list.
async fn wm_c8<S: WsSessionStore>(first: &S, second: &S) {
    let old = first.append(Bytes::from_static(b"old")).await.unwrap();
    let mut last = old;
    for number in 0..1000 {
        last = second
            .append(Bytes::from(format!("trim {number}")))
            .await
            .unwrap();
    }
    assert_eq!(first.read_after(old, 10).await.unwrap(), Replay::Gap);
    assert_eq!(
        first.read_after(last, 10).await.unwrap(),
        Replay::Entries(Vec::new())
    );
    // `position` is the newest offset, and an offset from the future is a gap.
    assert_eq!(second.position().await.unwrap(), last);
    let future = Offset {
        major: last.major + 1_000_000,
        minor: 0,
    };
    assert_eq!(first.read_after(future, 10).await.unwrap(), Replay::Gap);
    // The start of the log is never a gap.
    let Replay::Entries(oldest) = first.read_after(Offset::ZERO, 5).await.unwrap() else {
        panic!("a gap after the start of the log");
    };
    assert_eq!(oldest.len(), 5);
}

/// The memory broker passes the contract.
#[tokio::test]
async fn memory_broker_keeps_the_contract() {
    let broker = MemoryBroker::new();
    broker_contract(&broker, &broker.clone()).await;
}

/// The memory store passes the contract.
#[tokio::test]
async fn memory_store_keeps_the_contract() {
    let store = MemorySessionStore::new().max_entries(100);
    store_contract(&store, &store.clone(), Duration::from_millis(100)).await;
}
