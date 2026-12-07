//! gRPC [`KeyValue`] service backed by [`Store`].
//!
//! This layer validates requests, translates between protobuf messages and
//! store types, maps failures to gRPC status codes and implements the
//! server-streaming `Watch` RPC on top of the store's broadcast channel.
//!
//! # Status codes
//!
//! | Situation                                       | Code                |
//! |-------------------------------------------------|---------------------|
//! | empty key, key > 1024 bytes, value > 1 MiB      | `INVALID_ARGUMENT`  |
//! | `Get` / `Delete` of a missing key               | `NOT_FOUND`         |
//! | the caller's deadline expired                   | `DEADLINE_EXCEEDED` |
//! | `Watch` open while the server shuts down        | `UNAVAILABLE`       |
//! | `Watch` fell too far behind (events dropped)    | `ABORTED`           |
//!
//! # Deadlines (findings from reading tonic 0.14.5)
//!
//! A gRPC client sends its deadline in the `grpc-timeout` request header.
//! Out of the box tonic does **not** turn an expired deadline into
//! `DEADLINE_EXCEEDED`:
//!
//! * **Server side.** `tonic::transport::Server` always wraps services in a
//!   private `GrpcTimeout` layer (`transport/service/grpc_timeout.rs`) that
//!   races the handler against `min(grpc-timeout, Server::timeout)`. When the
//!   timer wins it drops the handler future and fails with
//!   `tonic::TimeoutExpired`, which the outer `RecoverError` layer converts
//!   via `Status::try_from_error` (`status.rs`, `find_status_in_source_chain`)
//!   into **`CANCELLED` "Timeout expired"**. The timer only covers the
//!   handler producing response *headers*: for a streaming RPC it stops once
//!   the handler has returned its stream, so tonic never enforces a deadline
//!   on the stream body.
//! * **Client side.** `Request::set_timeout` only *sends* the header; it
//!   arms no local timer, so the client waits for whatever the server
//!   answers. `Endpoint::timeout` arms the same `GrpcTimeout` layer on the
//!   client and also yields **`CANCELLED` "Timeout expired"** (and also only
//!   up to the response headers).
//!
//! So that clients see `DEADLINE_EXCEEDED` as the proto promises, this
//! service enforces the deadline itself:
//!
//! * Unary handlers parse `grpc-timeout` and run under
//!   [`tokio::time::timeout_at`], answering `DEADLINE_EXCEEDED` on expiry.
//!   The handler's deadline is [`DEADLINE_MARGIN`] earlier than the one
//!   tonic's layer uses, so the handler finishes first and its status is
//!   what goes on the wire (`GrpcTimeout` polls the handler before its own
//!   timer).
//! * `Watch` ends the stream with `DEADLINE_EXCEEDED` when the deadline
//!   passes, closing the gap tonic leaves for streams.
//!
//! **Recommendation for Rust clients (the CLI):** call
//! `request.set_timeout(d)` so the server learns the deadline, *and* wrap the
//! call in `tokio::time::timeout(d, ...)`, mapping `Elapsed` to
//! `Status::deadline_exceeded`. The local timer covers an unreachable or
//! stalled server and does not depend on server behaviour; either way the
//! user sees `DEADLINE_EXCEEDED`. Avoid `Endpoint::timeout` for this, since
//! it reports `CANCELLED`.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{broadcast, mpsc, watch};
use tokio::time::Instant;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

use crate::pb::key_value_server::KeyValue;
use crate::pb::{
    DeleteRequest, DeleteResponse, EventType, GetRequest, GetResponse, SetRequest, SetResponse,
    WatchEvent, WatchRequest,
};
use crate::store::{Event, MAX_KEY_LEN, MAX_VALUE_LEN, Store};

/// How much earlier than the caller's deadline the service gives up, so that
/// its `DEADLINE_EXCEEDED` beats tonic's own timeout (which reports
/// `CANCELLED`). See the module docs.
pub const DEADLINE_MARGIN: Duration = Duration::from_millis(5);

/// Number of watch events buffered per stream between the watch task and the
/// gRPC transport. A client that stops reading fills this buffer, after which
/// the watch task stops draining the store's broadcast channel and is
/// eventually aborted as lagging.
const WATCH_BUFFER: usize = 64;

/// Implementation of the `tinyredis.v1.KeyValue` gRPC service.
#[derive(Debug, Clone)]
pub struct KvService {
    store: Arc<Store>,
    latency: Duration,
    shutdown: watch::Receiver<bool>,
}

impl KvService {
    /// Creates a service over `store` with no artificial latency and no
    /// shutdown signal (watch streams only end when the client goes away).
    pub fn new(store: Arc<Store>) -> Self {
        // The sender is dropped immediately: such a receiver never reports a
        // shutdown (see `shutdown_requested`).
        let (_, shutdown) = watch::channel(false);
        Self {
            store,
            latency: Duration::ZERO,
            shutdown,
        }
    }

    /// Delays every unary RPC by `latency` before it touches the store.
    ///
    /// Handy for demonstrating deadlines: with a 500 ms latency a call with
    /// a 100 ms deadline fails with `DEADLINE_EXCEEDED` and, because the
    /// delay comes first, a timed-out `Set`/`Delete` is never applied.
    pub fn with_latency(mut self, latency: Duration) -> Self {
        self.latency = latency;
        self
    }

    /// Ends open `Watch` streams with `UNAVAILABLE` once `shutdown` becomes
    /// `true`, so the server's graceful shutdown can complete.
    pub fn with_shutdown(mut self, shutdown: watch::Receiver<bool>) -> Self {
        self.shutdown = shutdown;
        self
    }

    /// Runs a unary operation after the configured latency, bounded by the
    /// caller's deadline.
    async fn unary<T>(
        &self,
        deadline: Option<Instant>,
        op: impl FnOnce(&Store) -> Result<T, Status>,
    ) -> Result<Response<T>, Status> {
        let work = async {
            if !self.latency.is_zero() {
                tokio::time::sleep(self.latency).await;
            }
            op(&self.store).map(Response::new)
        };
        match deadline {
            None => work.await,
            Some(deadline) => tokio::time::timeout_at(deadline, work)
                .await
                .unwrap_or_else(|_| Err(deadline_exceeded())),
        }
    }
}

// ---------------------------------------------------------------------------
// Validation
// ---------------------------------------------------------------------------

/// Checks the key rules shared by every RPC.
fn validate_key(key: &str) -> Result<(), Status> {
    if key.is_empty() {
        return Err(Status::invalid_argument("key must not be empty"));
    }
    if key.len() > MAX_KEY_LEN {
        return Err(Status::invalid_argument(format!(
            "key is {} bytes long; the maximum is {MAX_KEY_LEN} bytes",
            key.len()
        )));
    }
    Ok(())
}

/// Checks the value size limit.
fn validate_value(value: &[u8]) -> Result<(), Status> {
    if value.len() > MAX_VALUE_LEN {
        return Err(Status::invalid_argument(format!(
            "value is {} bytes long; the maximum is {MAX_VALUE_LEN} bytes (1 MiB)",
            value.len()
        )));
    }
    Ok(())
}

fn not_found(key: &str) -> Status {
    Status::not_found(format!("key {key:?} not found"))
}

fn deadline_exceeded() -> Status {
    Status::deadline_exceeded("deadline expired before the server could respond")
}

// ---------------------------------------------------------------------------
// Deadlines
// ---------------------------------------------------------------------------

/// Parses a `grpc-timeout` header value: 1 to 8 ASCII digits followed by a
/// unit (`H`ours, `M`inutes, `S`econds, `m`illis, `u` micros, `n`anos).
fn parse_grpc_timeout(value: &str) -> Option<Duration> {
    let unit = value.chars().last()?;
    let digits = &value[..value.len() - unit.len_utf8()];
    if digits.is_empty() || digits.len() > 8 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let n: u64 = digits.parse().ok()?;
    Some(match unit {
        'H' => Duration::from_secs(n * 3600),
        'M' => Duration::from_secs(n * 60),
        'S' => Duration::from_secs(n),
        'm' => Duration::from_millis(n),
        'u' => Duration::from_micros(n),
        'n' => Duration::from_nanos(n),
        _ => return None,
    })
}

/// The instant at which the service gives up on `request`, derived from its
/// `grpc-timeout` header. A missing or malformed header means no deadline
/// (tonic ignores malformed values too).
fn request_deadline<T>(request: &Request<T>) -> Option<Instant> {
    let timeout = request
        .metadata()
        .get("grpc-timeout")
        .and_then(|v| v.to_str().ok())
        .and_then(parse_grpc_timeout)?;
    Some(Instant::now() + timeout.saturating_sub(DEADLINE_MARGIN))
}

// ---------------------------------------------------------------------------
// Watch helpers
// ---------------------------------------------------------------------------

/// Resolves once a shutdown has been signalled. If the sender is gone without
/// ever signalling, no shutdown can come, so it never resolves.
async fn shutdown_requested(mut shutdown: watch::Receiver<bool>) {
    if shutdown.wait_for(|&stop| stop).await.is_err() {
        std::future::pending::<()>().await;
    }
}

/// Resolves at `deadline`, or never if there is none.
async fn deadline_reached(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

fn put_event(key: &str, value: Vec<u8>, version: u64) -> WatchEvent {
    WatchEvent {
        r#type: EventType::Put.into(),
        key: key.to_owned(),
        value,
        version,
    }
}

/// Streams changes to `key` into `tx` until the client disconnects, the
/// server shuts down, the deadline passes or the subscriber lags.
///
/// `current` is the key's value as of `events`' subscription point. Because
/// the snapshot and the subscription are atomic and every later change is
/// observed (or the stream aborts), tracking it locally lets DELETE events
/// carry the removed value even though store events do not.
async fn run_watch(
    key: String,
    mut current: Option<Vec<u8>>,
    mut events: broadcast::Receiver<Event>,
    tx: mpsc::Sender<Result<WatchEvent, Status>>,
    shutdown: watch::Receiver<bool>,
    deadline: Option<Instant>,
) {
    let shutdown = shutdown_requested(shutdown);
    let deadline = deadline_reached(deadline);
    tokio::pin!(shutdown, deadline);

    loop {
        let received = tokio::select! {
            // Prefer the termination conditions over delivering more events.
            biased;
            () = tx.closed() => return,
            () = &mut shutdown => {
                let _ = tx.send(Err(Status::unavailable("server is shutting down"))).await;
                return;
            }
            () = &mut deadline => {
                let _ = tx.send(Err(deadline_exceeded())).await;
                return;
            }
            received = events.recv() => received,
        };

        let event = match received {
            Ok(event) if event.key() == key => event,
            Ok(_) => continue,
            Err(broadcast::error::RecvError::Lagged(missed)) => {
                let _ = tx
                    .send(Err(Status::aborted(format!(
                        "watcher fell behind and {missed} change(s) were dropped; \
                         re-read the key and start a new Watch"
                    ))))
                    .await;
                return;
            }
            // The store is gone; nothing more will ever be published.
            Err(broadcast::error::RecvError::Closed) => return,
        };

        let message = match event {
            Event::Put {
                key,
                value,
                version,
            } => {
                current = Some(value.clone());
                put_event(&key, value, version)
            }
            Event::Delete { key, version } => WatchEvent {
                r#type: EventType::Delete.into(),
                key,
                value: current.take().unwrap_or_default(),
                version,
            },
        };
        if tx.send(Ok(message)).await.is_err() {
            return;
        }
    }
}

// ---------------------------------------------------------------------------
// gRPC trait
// ---------------------------------------------------------------------------

#[tonic::async_trait]
impl KeyValue for KvService {
    async fn get(&self, request: Request<GetRequest>) -> Result<Response<GetResponse>, Status> {
        let deadline = request_deadline(&request);
        let GetRequest { key } = request.into_inner();
        validate_key(&key)?;
        self.unary(deadline, |store| {
            let entry = store.get(&key).ok_or_else(|| not_found(&key))?;
            Ok(GetResponse {
                value: entry.value,
                version: entry.version,
            })
        })
        .await
    }

    async fn set(&self, request: Request<SetRequest>) -> Result<Response<SetResponse>, Status> {
        let deadline = request_deadline(&request);
        let SetRequest { key, value } = request.into_inner();
        validate_key(&key)?;
        validate_value(&value)?;
        self.unary(deadline, |store| {
            let (version, previous) = store.set(key, value);
            Ok(SetResponse {
                version,
                previous: previous.map(|entry| entry.value),
            })
        })
        .await
    }

    async fn delete(
        &self,
        request: Request<DeleteRequest>,
    ) -> Result<Response<DeleteResponse>, Status> {
        let deadline = request_deadline(&request);
        let DeleteRequest { key } = request.into_inner();
        validate_key(&key)?;
        self.unary(deadline, |store| {
            let (entry, version) = store.delete(&key).ok_or_else(|| not_found(&key))?;
            Ok(DeleteResponse {
                value: entry.value,
                version,
            })
        })
        .await
    }

    type WatchStream = ReceiverStream<Result<WatchEvent, Status>>;

    async fn watch(
        &self,
        request: Request<WatchRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        let deadline = request_deadline(&request);
        let WatchRequest { key, send_initial } = request.into_inner();
        validate_key(&key)?;

        let (snapshot, events) = self.store.subscribe(&key);
        let (tx, rx) = mpsc::channel(WATCH_BUFFER);
        if let (true, Some(entry)) = (send_initial, &snapshot) {
            // The buffer is empty, so this cannot fail for lack of space.
            let _ = tx.try_send(Ok(put_event(&key, entry.value.clone(), entry.version)));
        }
        let current = snapshot.map(|entry| entry.value);
        tokio::spawn(run_watch(
            key,
            current,
            events,
            tx,
            self.shutdown.clone(),
            deadline,
        ));

        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio_stream::StreamExt;
    use tonic::Code;

    fn service() -> KvService {
        KvService::new(Arc::new(Store::default()))
    }

    async fn set(svc: &KvService, key: &str, value: &[u8]) -> SetResponse {
        svc.set(Request::new(SetRequest {
            key: key.into(),
            value: value.to_vec(),
        }))
        .await
        .unwrap()
        .into_inner()
    }

    async fn open_watch(
        svc: &KvService,
        key: &str,
        send_initial: bool,
    ) -> ReceiverStream<Result<WatchEvent, Status>> {
        svc.watch(Request::new(WatchRequest {
            key: key.into(),
            send_initial,
        }))
        .await
        .unwrap()
        .into_inner()
    }

    /// Next stream item, failing the test instead of hanging.
    async fn next(
        stream: &mut ReceiverStream<Result<WatchEvent, Status>>,
    ) -> Option<Result<WatchEvent, Status>> {
        tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("timed out waiting for a watch item")
    }

    fn delete_event(key: &str, value: &[u8], version: u64) -> WatchEvent {
        WatchEvent {
            r#type: EventType::Delete.into(),
            key: key.into(),
            value: value.to_vec(),
            version,
        }
    }

    #[tokio::test]
    async fn set_get_delete_roundtrip() {
        let svc = service();
        let first = set(&svc, "k", b"v1").await;
        assert_eq!(first.version, 1);
        assert_eq!(first.previous, None);

        let second = set(&svc, "k", b"v2").await;
        assert_eq!(second.version, 2);
        assert_eq!(second.previous.as_deref(), Some(&b"v1"[..]));

        let got = svc
            .get(Request::new(GetRequest { key: "k".into() }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!((got.value.as_slice(), got.version), (&b"v2"[..], 2));

        let deleted = svc
            .delete(Request::new(DeleteRequest { key: "k".into() }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!((deleted.value.as_slice(), deleted.version), (&b"v2"[..], 3));
    }

    #[tokio::test]
    async fn previous_distinguishes_empty_from_absent() {
        let svc = service();
        assert_eq!(set(&svc, "k", b"").await.previous, None);
        assert_eq!(set(&svc, "k", b"x").await.previous, Some(Vec::new()));
    }

    #[tokio::test]
    async fn missing_key_is_not_found() {
        let svc = service();
        let err = svc
            .get(Request::new(GetRequest { key: "nope".into() }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
        assert!(err.message().contains("nope"), "{}", err.message());

        let err = svc
            .delete(Request::new(DeleteRequest { key: "nope".into() }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
    }

    #[tokio::test]
    async fn invalid_keys_are_rejected_by_every_rpc() {
        let svc = service();
        let too_long = "x".repeat(MAX_KEY_LEN + 1);
        for key in [String::new(), too_long] {
            let codes = [
                svc.get(Request::new(GetRequest { key: key.clone() }))
                    .await
                    .unwrap_err()
                    .code(),
                svc.set(Request::new(SetRequest {
                    key: key.clone(),
                    value: vec![],
                }))
                .await
                .unwrap_err()
                .code(),
                svc.delete(Request::new(DeleteRequest { key: key.clone() }))
                    .await
                    .unwrap_err()
                    .code(),
                svc.watch(Request::new(WatchRequest {
                    key: key.clone(),
                    send_initial: false,
                }))
                .await
                .unwrap_err()
                .code(),
            ];
            assert_eq!(codes, [Code::InvalidArgument; 4], "key len {}", key.len());
        }
    }

    #[tokio::test]
    async fn limits_are_inclusive() {
        let svc = service();
        let key = "k".repeat(MAX_KEY_LEN);
        let resp = set(&svc, &key, &vec![0; MAX_VALUE_LEN]).await;
        assert_eq!(resp.version, 1);
    }

    #[tokio::test]
    async fn oversized_value_is_rejected_and_not_stored() {
        let svc = service();
        let err = svc
            .set(Request::new(SetRequest {
                key: "k".into(),
                value: vec![0; MAX_VALUE_LEN + 1],
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
        assert!(err.message().contains("1 MiB"), "{}", err.message());
        assert_eq!(svc.store.revision(), 0);
    }

    #[test]
    fn parses_grpc_timeout_header() {
        assert_eq!(parse_grpc_timeout("1H"), Some(Duration::from_secs(3600)));
        assert_eq!(parse_grpc_timeout("2M"), Some(Duration::from_secs(120)));
        assert_eq!(parse_grpc_timeout("3S"), Some(Duration::from_secs(3)));
        assert_eq!(parse_grpc_timeout("100m"), Some(Duration::from_millis(100)));
        assert_eq!(
            parse_grpc_timeout("30000000u"),
            Some(Duration::from_secs(30))
        );
        assert_eq!(parse_grpc_timeout("5n"), Some(Duration::from_nanos(5)));
        for bad in ["", "m", "123", "123456789m", "1x", "-1m", "1.5S"] {
            assert_eq!(parse_grpc_timeout(bad), None, "{bad:?}");
        }
    }

    #[tokio::test]
    async fn slow_call_exceeds_deadline_and_is_not_applied() {
        let svc = service().with_latency(Duration::from_secs(10));
        let mut request = Request::new(SetRequest {
            key: "k".into(),
            value: b"v".to_vec(),
        });
        request.set_timeout(Duration::from_millis(50));
        let err = svc.set(request).await.unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        assert_eq!(svc.store.revision(), 0);
    }

    #[tokio::test]
    async fn latency_within_deadline_succeeds() {
        let svc = service().with_latency(Duration::from_millis(10));
        let mut request = Request::new(SetRequest {
            key: "k".into(),
            value: b"v".to_vec(),
        });
        request.set_timeout(Duration::from_secs(5));
        assert_eq!(svc.set(request).await.unwrap().into_inner().version, 1);
    }

    #[tokio::test]
    async fn watch_streams_changes_to_the_watched_key_only() {
        let svc = service();
        set(&svc, "k", b"old").await; // rev 1, before the watch

        let mut stream = open_watch(&svc, "k", true).await;
        set(&svc, "other", b"x").await; // rev 2, filtered out
        set(&svc, "k", b"new").await; // rev 3
        svc.delete(Request::new(DeleteRequest { key: "k".into() }))
            .await
            .unwrap(); // rev 4

        assert_eq!(
            next(&mut stream).await.unwrap().unwrap(),
            put_event("k", b"old".to_vec(), 1)
        );
        assert_eq!(
            next(&mut stream).await.unwrap().unwrap(),
            put_event("k", b"new".to_vec(), 3)
        );
        // DELETE carries the removed value.
        assert_eq!(
            next(&mut stream).await.unwrap().unwrap(),
            delete_event("k", b"new", 4)
        );
    }

    #[tokio::test]
    async fn watch_without_initial_starts_with_next_change() {
        let svc = service();
        set(&svc, "k", b"old").await;
        let mut stream = open_watch(&svc, "k", false).await;
        svc.delete(Request::new(DeleteRequest { key: "k".into() }))
            .await
            .unwrap();
        // No initial PUT, but the snapshot still lets DELETE report the value.
        assert_eq!(
            next(&mut stream).await.unwrap().unwrap(),
            delete_event("k", b"old", 2)
        );
    }

    #[tokio::test]
    async fn watch_of_missing_key_sends_no_initial_event() {
        let svc = service();
        let mut stream = open_watch(&svc, "k", true).await;
        set(&svc, "k", b"v").await;
        assert_eq!(
            next(&mut stream).await.unwrap().unwrap(),
            put_event("k", b"v".to_vec(), 1)
        );
    }

    #[tokio::test]
    async fn watch_ends_with_unavailable_on_shutdown() {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let svc = service().with_shutdown(shutdown_rx);
        let mut stream = open_watch(&svc, "k", false).await;
        shutdown_tx.send(true).unwrap();
        let err = next(&mut stream).await.unwrap().unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert!(next(&mut stream).await.is_none());
    }

    #[tokio::test]
    async fn lagging_watch_is_aborted() {
        let svc = KvService::new(Arc::new(Store::new(2)));
        let mut stream = open_watch(&svc, "k", false).await;
        // Fill the stream buffer and overflow the broadcast channel. The
        // watch task may forward some events before it lags; skip those.
        for i in 0..(WATCH_BUFFER + 16) {
            set(&svc, "k", &i.to_le_bytes()).await;
        }
        let err = loop {
            match next(&mut stream)
                .await
                .expect("stream ended without ABORTED")
            {
                Ok(_) => continue,
                Err(status) => break status,
            }
        };
        assert_eq!(err.code(), Code::Aborted);
        assert!(err.message().contains("re-read"), "{}", err.message());
        assert!(next(&mut stream).await.is_none());
    }

    #[tokio::test]
    async fn watch_ends_with_deadline_exceeded() {
        let svc = service();
        let mut request = Request::new(WatchRequest {
            key: "k".into(),
            send_initial: false,
        });
        request.set_timeout(Duration::from_millis(50));
        let mut stream = svc.watch(request).await.unwrap().into_inner();
        let err = next(&mut stream).await.unwrap().unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
    }

    #[tokio::test]
    async fn watch_task_stops_when_client_disconnects() {
        let store = Store::default();
        let (_, events) = store.subscribe("k");
        let (tx, rx) = mpsc::channel(WATCH_BUFFER);
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let task = tokio::spawn(run_watch("k".into(), None, events, tx, shutdown_rx, None));
        drop(rx);
        // No event, shutdown or deadline will ever arrive: only `tx.closed()`
        // can end the task.
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("watch task did not exit")
            .unwrap();
    }
}
