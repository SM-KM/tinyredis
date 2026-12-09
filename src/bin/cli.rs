//! `tinyredis-cli`: command-line client for `tinyredis-server`.

use std::future::Future;
use std::process;
use std::time::Duration;

use clap::{Parser, Subcommand};
use tinyredis::pb::key_value_client::KeyValueClient;
use tinyredis::pb::{DeleteRequest, EventType, GetRequest, SetRequest, WatchRequest};
use tonic::transport::Channel;
use tonic::{Request, Response, Status};

/// Command-line client for the tinyredis KeyValue gRPC service.
#[derive(Debug, Parser)]
#[command(version, about)]
struct Args {
    /// gRPC server address.
    #[arg(long, global = true, default_value = "http://127.0.0.1:6380")]
    addr: String,

    /// Per-request deadline in milliseconds.
    #[arg(long, global = true)]
    timeout_ms: Option<u64>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Fetch the current value of a key.
    Get {
        /// Key to read.
        key: String,
    },
    /// Set a key to a value.
    Set {
        /// Key to write.
        key: String,
        /// Value to store.
        value: String,
    },
    /// Delete a key.
    #[command(alias = "delete")]
    Del {
        /// Key to delete.
        key: String,
    },
    /// Stream changes to a key until the stream ends or Ctrl-C.
    Watch {
        /// Key to watch.
        key: String,
        /// Emit the current value as an initial PUT event if the key exists.
        #[arg(long)]
        initial: bool,
    },
}

#[derive(Debug)]
enum CliError {
    Status(Status),
    Other(Box<dyn std::error::Error + Send + Sync>),
}

impl From<Status> for CliError {
    fn from(status: Status) -> Self {
        Self::Status(status)
    }
}

impl From<tonic::transport::Error> for CliError {
    fn from(err: tonic::transport::Error) -> Self {
        Self::Other(Box::new(err))
    }
}

/// Attaches the `grpc-timeout` header via `Request::set_timeout` and enforces
/// a matching local `tokio::time::timeout` so client-side expirations yield
/// `DEADLINE_EXCEEDED` instead of `CANCELLED`.
async fn call_with_timeout<T, R, F, Fut>(
    payload: T,
    timeout: Option<Duration>,
    rpc: F,
) -> Result<Response<R>, Status>
where
    F: FnOnce(Request<T>) -> Fut,
    Fut: Future<Output = Result<Response<R>, Status>>,
{
    let mut req = Request::new(payload);
    if let Some(d) = timeout {
        req.set_timeout(d);
        match tokio::time::timeout(d, rpc(req)).await {
            Ok(res) => res,
            Err(_) => Err(Status::deadline_exceeded("client deadline exceeded")),
        }
    } else {
        rpc(req).await
    }
}

async fn run(args: Args) -> Result<(), CliError> {
    let timeout = args.timeout_ms.map(Duration::from_millis);
    let mut client: KeyValueClient<Channel> = KeyValueClient::connect(args.addr).await?;

    match args.command {
        Command::Get { key } => {
            let resp = call_with_timeout(GetRequest { key }, timeout, |r| client.get(r))
                .await?
                .into_inner();
            println!(
                "{} (version {})",
                String::from_utf8_lossy(&resp.value),
                resp.version
            );
        }
        Command::Set { key, value } => {
            let resp = call_with_timeout(
                SetRequest {
                    key,
                    value: value.into_bytes(),
                },
                timeout,
                |r| client.set(r),
            )
            .await?
            .into_inner();
            match resp.previous {
                Some(prev) => println!(
                    "OK (version {}, previous: {})",
                    resp.version,
                    String::from_utf8_lossy(&prev)
                ),
                None => println!("OK (version {})", resp.version),
            }
        }
        Command::Del { key } => {
            let resp = call_with_timeout(DeleteRequest { key }, timeout, |r| client.delete(r))
                .await?
                .into_inner();
            println!(
                "deleted {} (version {})",
                String::from_utf8_lossy(&resp.value),
                resp.version
            );
        }
        Command::Watch { key, initial } => {
            let mut stream = call_with_timeout(
                WatchRequest {
                    key,
                    send_initial: initial,
                },
                timeout,
                |r| client.watch(r),
            )
            .await?
            .into_inner();

            loop {
                tokio::select! {
                    msg = stream.message() => {
                        match msg? {
                            Some(event) => {
                                let kind = event.r#type();
                                match kind {
                                    EventType::Put => println!(
                                        "[v{}] PUT {} = {}",
                                        event.version,
                                        event.key,
                                        String::from_utf8_lossy(&event.value),
                                    ),
                                    EventType::Delete => {
                                        println!("[v{}] DELETE {}", event.version, event.key);
                                    }
                                    EventType::Unspecified => {
                                        println!("[v{}] UNSPECIFIED {}", event.version, event.key);
                                    }
                                }
                            }
                            None => break,
                        }
                    }
                    ctrl_c = tokio::signal::ctrl_c() => {
                        let _ = ctrl_c;
                        break;
                    }
                }
            }
        }
    }

    Ok(())
}

#[tokio::main]
async fn main() {
    let args = Args::parse();
    if let Err(err) = run(args).await {
        match err {
            CliError::Status(status) => {
                eprintln!("error: {:?}: {}", status.code(), status.message());
            }
            CliError::Other(other) => {
                eprintln!("error: {other}");
            }
        }
        process::exit(1);
    }
}
