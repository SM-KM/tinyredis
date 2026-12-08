//! Assembles the tinyredis gRPC server: store, service, reflection and
//! graceful shutdown.
//!
//! The binary (`tinyredis-server`) and the integration tests both go through
//! [`serve`], so they exercise exactly the same wiring.
//!
//! # Deadlines
//!
//! tonic's own timeout layers report an expired deadline as `CANCELLED`, not
//! `DEADLINE_EXCEEDED`, and a client-side `Request::set_timeout` only sends
//! the `grpc-timeout` header without arming a local timer. The service
//! therefore enforces the deadline itself (see the "Deadlines" section in
//! [`crate::service`] for the full findings). **Clients that want to show
//! `DEADLINE_EXCEEDED`** should call `request.set_timeout(d)` *and* wrap the
//! call in `tokio::time::timeout(d, ..)`, mapping the elapsed timer to
//! `Status::deadline_exceeded`; don't use `Endpoint::timeout`, which yields
//! `CANCELLED`.

use std::error::Error;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;

use crate::pb::{self, key_value_server::KeyValueServer};
use crate::service::KvService;
use crate::store::{DEFAULT_EVENT_CAPACITY, Store};

/// Server tuning knobs.
#[derive(Debug, Clone)]
pub struct Config {
    /// Artificial delay applied to every unary RPC, to demo deadlines.
    pub latency: Duration,
    /// Capacity of the store's change-notification channel. A `Watch` client
    /// that falls more than this many events behind is aborted. Values below
    /// 1 are treated as 1.
    pub event_capacity: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            latency: Duration::ZERO,
            event_capacity: DEFAULT_EVENT_CAPACITY,
        }
    }
}

/// Serves the `KeyValue` service (plus gRPC reflection) on `listener` until
/// `shutdown` resolves.
///
/// When `shutdown` resolves, open `Watch` streams are ended with
/// `UNAVAILABLE` and the server stops accepting connections; the function
/// returns once in-flight requests have drained.
pub async fn serve(
    listener: TcpListener,
    config: Config,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let store = Arc::new(Store::new(config.event_capacity.max(1)));
    let (stop_tx, stop_rx) = watch::channel(false);
    let service = KvService::new(store)
        .with_latency(config.latency)
        .with_shutdown(stop_rx);

    let reflection = tonic_reflection::server::Builder::configure()
        .register_encoded_file_descriptor_set(pb::FILE_DESCRIPTOR_SET)
        .build_v1()?;

    // Tonic's graceful shutdown waits for open streams, so tell the Watch
    // tasks to finish at the same moment the server stops accepting.
    let signal = async move {
        shutdown.await;
        let _ = stop_tx.send(true);
    };

    Server::builder()
        .add_service(KeyValueServer::new(service))
        .add_service(reflection)
        .serve_with_incoming_shutdown(TcpListenerStream::new(listener), signal)
        .await?;
    Ok(())
}
