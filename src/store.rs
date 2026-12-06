//! In-memory key-value store with change notifications.
//!
//! This module is deliberately independent of gRPC/tonic so it can be unit
//! tested on its own; the service layer translates between protobuf messages
//! and these types.
//!
//! # Design
//!
//! * All data lives in a single [`HashMap`] behind a [`std::sync::Mutex`].
//!   Critical sections are tiny (a hash map operation plus a channel send) and
//!   never `.await`, so a blocking mutex is both correct and cheaper than an
//!   async one.
//! * Every successful mutation (a `set`, or a `delete` of an existing key)
//!   bumps a store-wide *revision* counter. The new revision becomes the
//!   entry's / event's `version`. The first write gets revision 1. Deleting a
//!   missing key is a no-op and does not consume a revision.
//! * Changes are published on one global [`broadcast`] channel. Watchers
//!   receive every event and filter by key themselves. For a tiny store this is
//!   far simpler than per-key channels (no bookkeeping, no cleanup of channels
//!   whose last watcher went away) and the cost of discarding unrelated events
//!   is negligible.
//! * Events are sent **while holding the data lock**. This guarantees that the
//!   order in which events appear on the channel matches revision order, and
//!   it makes [`Store::subscribe`] atomic: the snapshot and the receiver are
//!   taken under the same lock, so a watcher sees exactly the changes that
//!   happened after its snapshot — none missed, none duplicated.
//!   `broadcast::Sender::send` never blocks, so holding the lock across it is
//!   cheap.
//! * A slow watcher that falls more than `capacity` events behind gets
//!   [`broadcast::error::RecvError::Lagged`]; it is up to the caller to decide
//!   what to do (the gRPC layer aborts the stream).

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard};

use tokio::sync::broadcast;

/// Maximum key length in bytes. Enforced by the service layer.
pub const MAX_KEY_LEN: usize = 1024;

/// Maximum value length in bytes (1 MiB). Enforced by the service layer.
pub const MAX_VALUE_LEN: usize = 1024 * 1024;

/// Default capacity of the change-notification channel.
pub const DEFAULT_EVENT_CAPACITY: usize = 1024;

/// A stored value together with the revision at which it was last written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// The raw value bytes.
    pub value: Vec<u8>,
    /// Store-wide revision of the write that produced this value.
    pub version: u64,
}

/// A change notification published on every successful mutation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    /// `key` was set to `value` at revision `version`.
    Put {
        key: String,
        value: Vec<u8>,
        version: u64,
    },
    /// `key` was deleted at revision `version`.
    Delete { key: String, version: u64 },
}

impl Event {
    /// The key this event refers to.
    pub fn key(&self) -> &str {
        match self {
            Event::Put { key, .. } | Event::Delete { key, .. } => key,
        }
    }

    /// The revision at which this change happened.
    pub fn version(&self) -> u64 {
        match self {
            Event::Put { version, .. } | Event::Delete { version, .. } => *version,
        }
    }
}

#[derive(Debug, Default)]
struct Inner {
    data: HashMap<String, Entry>,
    /// Revision of the most recent mutation; 0 means "no writes yet".
    revision: u64,
}

impl Inner {
    fn next_revision(&mut self) -> u64 {
        self.revision += 1;
        self.revision
    }
}

/// Thread-safe in-memory key-value store. Share it via `Arc<Store>`.
#[derive(Debug)]
pub struct Store {
    inner: Mutex<Inner>,
    events: broadcast::Sender<Event>,
}

impl Default for Store {
    fn default() -> Self {
        Self::new(DEFAULT_EVENT_CAPACITY)
    }
}

impl Store {
    /// Creates an empty store whose notification channel buffers up to
    /// `capacity` events per subscriber before it starts lagging.
    ///
    /// # Panics
    ///
    /// Panics if `capacity` is 0 (a `broadcast` channel requirement).
    pub fn new(capacity: usize) -> Self {
        let (events, _) = broadcast::channel(capacity);
        Self {
            inner: Mutex::new(Inner::default()),
            events,
        }
    }

    /// Locks the data. A poisoned lock is recovered: every critical section
    /// leaves `Inner` consistent, so a panic elsewhere cannot corrupt it.
    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Publishes an event. Must be called with the lock held so that events
    /// are ordered by revision. Having no subscribers is not an error.
    fn publish(&self, event: Event) {
        let _ = self.events.send(event);
    }

    /// Returns the current entry for `key`, if any.
    pub fn get(&self, key: &str) -> Option<Entry> {
        self.lock().data.get(key).cloned()
    }

    /// Sets `key` to `value`, returning the new revision and the previous
    /// entry (if the key existed).
    pub fn set(&self, key: String, value: Vec<u8>) -> (u64, Option<Entry>) {
        let mut inner = self.lock();
        let version = inner.next_revision();
        let previous = inner.data.insert(
            key.clone(),
            Entry {
                value: value.clone(),
                version,
            },
        );
        self.publish(Event::Put {
            key,
            value,
            version,
        });
        (version, previous)
    }

    /// Deletes `key`. Returns the removed entry and the revision of the
    /// deletion, or `None` if the key did not exist (in which case the
    /// revision is not bumped and no event is published).
    pub fn delete(&self, key: &str) -> Option<(Entry, u64)> {
        let mut inner = self.lock();
        let removed = inner.data.remove(key)?;
        let version = inner.next_revision();
        self.publish(Event::Delete {
            key: key.to_owned(),
            version,
        });
        Some((removed, version))
    }

    /// Atomically snapshots `key` and subscribes to future changes.
    ///
    /// The receiver yields events for **all** keys; callers filter with
    /// [`Event::key`]. Every event received has a revision greater than the
    /// snapshot's, and no change made after the snapshot is missed (unless the
    /// receiver lags).
    pub fn subscribe(&self, key: &str) -> (Option<Entry>, broadcast::Receiver<Event>) {
        let inner = self.lock();
        let snapshot = inner.data.get(key).cloned();
        let rx = self.events.subscribe();
        (snapshot, rx)
    }

    /// Revision of the most recent mutation (0 if the store was never written).
    pub fn revision(&self) -> u64 {
        self.lock().revision
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use tokio::sync::broadcast::error::{RecvError, TryRecvError};

    fn put(key: &str, value: &[u8], version: u64) -> Event {
        Event::Put {
            key: key.into(),
            value: value.to_vec(),
            version,
        }
    }

    #[test]
    fn get_missing_is_none() {
        let store = Store::default();
        assert_eq!(store.get("nope"), None);
        assert_eq!(store.revision(), 0);
    }

    #[test]
    fn set_then_get() {
        let store = Store::default();
        let (version, previous) = store.set("a".into(), b"1".to_vec());
        assert_eq!(version, 1);
        assert_eq!(previous, None);
        assert_eq!(
            store.get("a"),
            Some(Entry {
                value: b"1".to_vec(),
                version: 1
            })
        );
    }

    #[test]
    fn empty_value_is_stored() {
        let store = Store::default();
        store.set("a".into(), Vec::new());
        assert_eq!(store.get("a").unwrap().value, Vec::<u8>::new());
    }

    #[test]
    fn overwrite_returns_previous() {
        let store = Store::default();
        store.set("a".into(), b"1".to_vec());
        let (version, previous) = store.set("a".into(), b"2".to_vec());
        assert_eq!(version, 2);
        assert_eq!(
            previous,
            Some(Entry {
                value: b"1".to_vec(),
                version: 1
            })
        );
        assert_eq!(store.get("a").unwrap().value, b"2");
    }

    #[test]
    fn revision_is_store_wide_and_monotonic() {
        let store = Store::default();
        assert_eq!(store.set("a".into(), b"x".to_vec()).0, 1);
        assert_eq!(store.set("b".into(), b"x".to_vec()).0, 2);
        assert_eq!(store.set("a".into(), b"y".to_vec()).0, 3);
        assert_eq!(store.delete("b").unwrap().1, 4);
        assert_eq!(store.set("c".into(), b"z".to_vec()).0, 5);
        assert_eq!(store.get("a").unwrap().version, 3);
        assert_eq!(store.revision(), 5);
    }

    #[test]
    fn revision_monotonic_under_concurrency() {
        let store = Arc::new(Store::default());
        let handles: Vec<_> = (0..8)
            .map(|t| {
                let store = Arc::clone(&store);
                std::thread::spawn(move || {
                    (0..100)
                        .map(|i| store.set(format!("k{t}-{i}"), vec![]).0)
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        let mut all: Vec<u64> = handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect();
        all.sort_unstable();
        assert_eq!(all, (1..=800).collect::<Vec<_>>());
    }

    #[test]
    fn delete_existing() {
        let store = Store::default();
        store.set("a".into(), b"1".to_vec());
        let (removed, version) = store.delete("a").unwrap();
        assert_eq!(
            removed,
            Entry {
                value: b"1".to_vec(),
                version: 1
            }
        );
        assert_eq!(version, 2);
        assert_eq!(store.get("a"), None);
        // Deleting again is a miss.
        assert_eq!(store.delete("a"), None);
    }

    #[test]
    fn delete_missing_does_not_bump_revision_or_publish() {
        let store = Store::default();
        store.set("a".into(), b"1".to_vec());
        let (_, mut rx) = store.subscribe("missing");
        assert_eq!(store.delete("missing"), None);
        assert_eq!(store.revision(), 1);
        assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
        assert_eq!(store.set("b".into(), vec![]).0, 2);
    }

    #[test]
    fn subscribe_snapshot_missing_key() {
        let store = Store::default();
        let (snapshot, mut rx) = store.subscribe("a");
        assert_eq!(snapshot, None);
        assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
    }

    #[test]
    fn subscribe_snapshot_excludes_past_and_includes_future() {
        let store = Store::default();
        store.set("a".into(), b"1".to_vec());
        store.set("a".into(), b"2".to_vec());
        let (snapshot, mut rx) = store.subscribe("a");
        assert_eq!(
            snapshot,
            Some(Entry {
                value: b"2".to_vec(),
                version: 2
            })
        );
        // Writes before the subscription are not replayed.
        assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
        store.set("a".into(), b"3".to_vec());
        assert_eq!(rx.try_recv(), Ok(put("a", b"3", 3)));
    }

    #[test]
    fn subscribe_is_atomic_with_concurrent_writers() {
        // Whatever the interleaving, the first event after the snapshot must be
        // exactly the next revision for that key: nothing missed or repeated.
        // Capacity exceeds the number of writes so a descheduled reader can't lag.
        let store = Arc::new(Store::new(4096));
        let writer = {
            let store = Arc::clone(&store);
            std::thread::spawn(move || {
                for i in 0..2000u32 {
                    store.set("k".into(), i.to_be_bytes().to_vec());
                }
            })
        };
        for _ in 0..200 {
            let (snapshot, mut rx) = store.subscribe("k");
            let snap_version = snapshot.map_or(0, |e| e.version);
            // Wait for at least one more event or for the writer to finish.
            loop {
                // Check `finished` before polling so an `Empty` result after a
                // finished writer really means no more events are coming.
                let finished = writer.is_finished();
                match rx.try_recv() {
                    Ok(ev) => {
                        assert_eq!(ev.version(), snap_version + 1);
                        break;
                    }
                    Err(TryRecvError::Empty) if finished => {
                        assert_eq!(store.revision(), snap_version);
                        break;
                    }
                    Err(TryRecvError::Empty) => std::thread::yield_now(),
                    Err(e) => panic!("unexpected {e:?}"),
                }
            }
        }
        writer.join().unwrap();
    }

    #[test]
    fn events_delivered_in_order_for_all_keys() {
        let store = Store::default();
        let (_, mut rx) = store.subscribe("a");
        store.set("a".into(), b"1".to_vec());
        store.set("b".into(), b"2".to_vec());
        store.delete("a");
        store.delete("nope");
        store.set("a".into(), b"3".to_vec());

        let events: Vec<Event> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
        assert_eq!(
            events,
            vec![
                put("a", b"1", 1),
                put("b", b"2", 2),
                Event::Delete {
                    key: "a".into(),
                    version: 3
                },
                put("a", b"3", 4),
            ]
        );
        // Per-key filtering is the caller's job.
        let a_versions: Vec<u64> = events
            .iter()
            .filter(|e| e.key() == "a")
            .map(Event::version)
            .collect();
        assert_eq!(a_versions, vec![1, 3, 4]);
    }

    #[tokio::test]
    async fn async_recv_sees_events() {
        let store = Arc::new(Store::default());
        let (_, mut rx) = store.subscribe("a");
        let writer = {
            let store = Arc::clone(&store);
            tokio::spawn(async move {
                store.set("a".into(), b"hi".to_vec());
            })
        };
        assert_eq!(rx.recv().await.unwrap(), put("a", b"hi", 1));
        writer.await.unwrap();
    }

    #[test]
    fn lagging_subscriber_gets_lagged_error() {
        let store = Store::new(2);
        let (_, mut rx) = store.subscribe("a");
        for i in 0..5u8 {
            store.set("a".into(), vec![i]);
        }
        // 5 events into a capacity-2 channel: the oldest 3 were dropped.
        assert_eq!(rx.try_recv(), Err(TryRecvError::Lagged(3)));
        // After the lag report the receiver resumes with the retained events.
        assert_eq!(rx.try_recv(), Ok(put("a", &[3], 4)));
        assert_eq!(rx.try_recv(), Ok(put("a", &[4], 5)));
        assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
    }

    #[tokio::test]
    async fn lagging_subscriber_async_recv() {
        let store = Store::new(1);
        let (_, mut rx) = store.subscribe("a");
        store.set("a".into(), vec![1]);
        store.set("a".into(), vec![2]);
        assert!(matches!(rx.recv().await, Err(RecvError::Lagged(1))));
        assert_eq!(rx.recv().await.unwrap(), put("a", &[2], 2));
    }

    #[test]
    fn writes_succeed_without_subscribers() {
        let store = Store::new(1);
        for i in 0..10u8 {
            store.set("a".into(), vec![i]);
        }
        assert_eq!(store.get("a").unwrap().version, 10);
    }

    #[test]
    fn limits_are_exposed() {
        assert_eq!(MAX_KEY_LEN, 1024);
        assert_eq!(MAX_VALUE_LEN, 1 << 20);
    }
}
