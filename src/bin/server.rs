//! `tinyredis-server`: serves the tinyredis KeyValue gRPC API.

use std::error::Error;
use std::net::SocketAddr;
use std::time::Duration;

use clap::Parser;
use clap::builder::TypedValueParser as _;
use tinyredis::server::{Config, serve};
use tinyredis::store::DEFAULT_EVENT_CAPACITY;
use tokio::net::TcpListener;

/// A tiny Redis-like key-value store served over gRPC.
#[derive(Debug, Parser)]
#[command(version, about)]
struct Args {
    /// Address to listen on.
    #[arg(long, default_value = "127.0.0.1:6380")]
    addr: SocketAddr,

    /// Artificial latency added to every unary RPC, in milliseconds
    /// (handy for demonstrating deadlines).
    #[arg(long, default_value_t = 0)]
    latency_ms: u64,

    /// Capacity of the change-notification buffer; a Watch client that falls
    /// further behind than this is aborted.
    #[arg(
        long,
        default_value_t = DEFAULT_EVENT_CAPACITY,
        value_parser = clap::value_parser!(u64).range(1..).map(|n| n as usize),
    )]
    event_capacity: usize,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let args = Args::parse();
    let listener = TcpListener::bind(args.addr).await?;
    let config = Config {
        latency: Duration::from_millis(args.latency_ms),
        event_capacity: args.event_capacity,
    };
    println!(
        "tinyredis-server listening on {} (latency {} ms, event capacity {}); Ctrl-C to stop",
        listener.local_addr()?,
        args.latency_ms,
        args.event_capacity,
    );

    serve(listener, config, async {
        if tokio::signal::ctrl_c().await.is_err() {
            // Without a signal handler we can never shut down gracefully.
            std::future::pending::<()>().await;
        }
        println!("shutting down...");
    })
    .await
}
