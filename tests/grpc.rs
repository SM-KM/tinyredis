//! End-to-end gRPC integration tests for `tinyredis`.
//!
//! Every test spins up a real server via [`tinyredis::server::serve`] on an
//! ephemeral `127.0.0.1:0` port and talks to it over TCP using a generated
//! [`KeyValueClient`].

use std::error::Error;
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio_stream::StreamExt;
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Request, Status, Streaming};
use tonic_reflection::pb::v1::{
    ServerReflectionRequest, server_reflection_client::ServerReflectionClient,
    server_reflection_request::MessageRequest, server_reflection_response::MessageResponse,
};

use tinyredis::pb::key_value_client::KeyValueClient;
use tinyredis::pb::{
    DeleteRequest, EventType, FILE_DESCRIPTOR_SET, GetRequest, SetRequest, WatchEvent, WatchRequest,
};
use tinyredis::server::{Config, serve};
use tinyredis::store::{MAX_KEY_LEN, MAX_VALUE_LEN};

struct TestServer {
    channel: Channel,
    client: KeyValueClient<Channel>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: JoinHandle<Result<(), Box<dyn Error + Send + Sync>>>,
}

impl TestServer {
    async fn start(config: Config) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind ephemeral port");
        let addr = listener.local_addr().expect("local addr");
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

        let task = tokio::spawn(async move {
            serve(listener, config, async {
                let _ = shutdown_rx.await;
            })
            .await
        });

        let endpoint = Endpoint::from_shared(format!("http://{addr}")).expect("valid endpoint");
        let channel = endpoint.connect().await.expect("connect to test server");
        let client = KeyValueClient::new(channel.clone());

        Self {
            channel,
            client,
            shutdown_tx: Some(shutdown_tx),
            task,
        }
    }

    fn trigger_shutdown(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }

    async fn shutdown(mut self) {
        self.trigger_shutdown();
        let res = tokio::time::timeout(Duration::from_secs(5), self.task)
            .await
            .expect("server did not shut down in time")
            .expect("server task panicked");
        res.expect("server returned error");
    }
}

async fn next_event(stream: &mut Streaming<WatchEvent>) -> Option<Result<WatchEvent, Status>> {
    tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("timed out waiting for watch event")
}

#[tokio::test]
async fn set_get_delete_roundtrip() {
    let mut srv = TestServer::start(Config::default()).await;

    let set1 = srv
        .client
        .set(SetRequest {
            key: "alpha".into(),
            value: b"one".to_vec(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(set1.version, 1);
    assert_eq!(set1.previous, None);

    let set2 = srv
        .client
        .set(SetRequest {
            key: "alpha".into(),
            value: b"two".to_vec(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(set2.version, 2);
    assert_eq!(set2.previous.as_deref(), Some(&b"one"[..]));

    let got = srv
        .client
        .get(GetRequest {
            key: "alpha".into(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(got.value, b"two");
    assert_eq!(got.version, 2);

    let del = srv
        .client
        .delete(DeleteRequest {
            key: "alpha".into(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(del.value, b"two");
    assert_eq!(del.version, 3);

    let err = srv
        .client
        .get(GetRequest {
            key: "alpha".into(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);

    srv.shutdown().await;
}

#[tokio::test]
async fn status_codes_over_the_wire() {
    let mut srv = TestServer::start(Config::default()).await;

    // Missing keys -> NOT_FOUND
    let err = srv
        .client
        .get(GetRequest {
            key: "missing".into(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);

    let err = srv
        .client
        .delete(DeleteRequest {
            key: "missing".into(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);

    // Invalid keys (empty and > MAX_KEY_LEN) -> INVALID_ARGUMENT across all RPCs
    let too_long_key = "k".repeat(MAX_KEY_LEN + 1);
    for bad_key in [String::new(), too_long_key] {
        let get_err = srv
            .client
            .get(GetRequest {
                key: bad_key.clone(),
            })
            .await
            .unwrap_err();
        assert_eq!(get_err.code(), Code::InvalidArgument);

        let set_err = srv
            .client
            .set(SetRequest {
                key: bad_key.clone(),
                value: b"v".to_vec(),
            })
            .await
            .unwrap_err();
        assert_eq!(set_err.code(), Code::InvalidArgument);

        let del_err = srv
            .client
            .delete(DeleteRequest {
                key: bad_key.clone(),
            })
            .await
            .unwrap_err();
        assert_eq!(del_err.code(), Code::InvalidArgument);

        let watch_err = srv
            .client
            .watch(WatchRequest {
                key: bad_key,
                send_initial: false,
            })
            .await
            .unwrap_err();
        assert_eq!(watch_err.code(), Code::InvalidArgument);
    }

    // Oversized value (> 1 MiB) -> INVALID_ARGUMENT
    let set_err = srv
        .client
        .set(SetRequest {
            key: "big".into(),
            value: vec![0u8; MAX_VALUE_LEN + 1],
        })
        .await
        .unwrap_err();
    assert_eq!(set_err.code(), Code::InvalidArgument);

    srv.shutdown().await;
}

#[tokio::test]
async fn watch_with_initial_and_filtering() {
    let mut srv = TestServer::start(Config::default()).await;

    srv.client
        .set(SetRequest {
            key: "k".into(),
            value: b"v1".to_vec(),
        })
        .await
        .unwrap();

    let mut stream = srv
        .client
        .watch(WatchRequest {
            key: "k".into(),
            send_initial: true,
        })
        .await
        .unwrap()
        .into_inner();

    // Unrelated key should be filtered out.
    srv.client
        .set(SetRequest {
            key: "other".into(),
            value: b"ignored".to_vec(),
        })
        .await
        .unwrap();

    srv.client
        .set(SetRequest {
            key: "k".into(),
            value: b"v2".to_vec(),
        })
        .await
        .unwrap();

    srv.client
        .delete(DeleteRequest { key: "k".into() })
        .await
        .unwrap();

    let ev1 = next_event(&mut stream).await.unwrap().unwrap();
    assert_eq!(ev1.r#type(), EventType::Put);
    assert_eq!(ev1.key, "k");
    assert_eq!(ev1.value, b"v1");
    assert_eq!(ev1.version, 1);

    let ev2 = next_event(&mut stream).await.unwrap().unwrap();
    assert_eq!(ev2.r#type(), EventType::Put);
    assert_eq!(ev2.key, "k");
    assert_eq!(ev2.value, b"v2");
    assert_eq!(ev2.version, 3);

    let ev3 = next_event(&mut stream).await.unwrap().unwrap();
    assert_eq!(ev3.r#type(), EventType::Delete);
    assert_eq!(ev3.key, "k");
    assert_eq!(ev3.value, b"v2");
    assert_eq!(ev3.version, 4);

    drop(stream);
    srv.shutdown().await;
}

#[tokio::test]
async fn watch_without_initial_skips_snapshot() {
    let mut srv = TestServer::start(Config::default()).await;

    srv.client
        .set(SetRequest {
            key: "k".into(),
            value: b"initial".to_vec(),
        })
        .await
        .unwrap();

    let mut stream = srv
        .client
        .watch(WatchRequest {
            key: "k".into(),
            send_initial: false,
        })
        .await
        .unwrap()
        .into_inner();

    srv.client
        .set(SetRequest {
            key: "k".into(),
            value: b"next".to_vec(),
        })
        .await
        .unwrap();

    let ev = next_event(&mut stream).await.unwrap().unwrap();
    assert_eq!(ev.r#type(), EventType::Put);
    assert_eq!(ev.value, b"next");
    assert_eq!(ev.version, 2);

    drop(stream);
    srv.shutdown().await;
}

#[tokio::test]
async fn watch_lag_yields_aborted() {
    let mut srv = TestServer::start(Config {
        event_capacity: 2,
        ..Config::default()
    })
    .await;

    let mut stream = srv
        .client
        .watch(WatchRequest {
            key: "lag".into(),
            send_initial: false,
        })
        .await
        .unwrap()
        .into_inner();

    // Burst enough large writes without reading from `stream` to fill the
    // HTTP/2 flow-control window and the per-stream buffer, overflowing the
    // 2-slot broadcast channel.
    let payload = vec![b'x'; 64 * 1024];
    for _ in 0..128 {
        srv.client
            .set(SetRequest {
                key: "lag".into(),
                value: payload.clone(),
            })
            .await
            .unwrap();
    }

    let err = loop {
        match next_event(&mut stream)
            .await
            .expect("stream ended without ABORTED")
        {
            Ok(_) => continue,
            Err(status) => break status,
        }
    };
    assert_eq!(err.code(), Code::Aborted);
    assert!(next_event(&mut stream).await.is_none());

    srv.shutdown().await;
}

#[tokio::test]
async fn watch_ends_with_unavailable_on_server_shutdown() {
    let mut srv = TestServer::start(Config::default()).await;

    let mut stream = srv
        .client
        .watch(WatchRequest {
            key: "k".into(),
            send_initial: false,
        })
        .await
        .unwrap()
        .into_inner();

    srv.trigger_shutdown();

    let err = next_event(&mut stream).await.unwrap().unwrap_err();
    assert_eq!(err.code(), Code::Unavailable);
    assert!(next_event(&mut stream).await.is_none());

    srv.shutdown().await;
}

#[tokio::test]
async fn deadlines_are_enforced_over_the_wire() {
    let mut srv = TestServer::start(Config {
        latency: Duration::from_millis(200),
        ..Config::default()
    })
    .await;

    // Tight deadline on Set -> DEADLINE_EXCEEDED and write is not applied.
    let mut set_req = Request::new(SetRequest {
        key: "slow".into(),
        value: b"never".to_vec(),
    });
    set_req.set_timeout(Duration::from_millis(30));
    let err = srv.client.set(set_req).await.unwrap_err();
    assert_eq!(err.code(), Code::DeadlineExceeded);

    // Tight deadline on Get -> DEADLINE_EXCEEDED.
    let mut get_req = Request::new(GetRequest { key: "slow".into() });
    get_req.set_timeout(Duration::from_millis(30));
    let err = srv.client.get(get_req).await.unwrap_err();
    assert_eq!(err.code(), Code::DeadlineExceeded);

    // Generous deadline succeeds and confirms the timed-out Set was not applied.
    let mut verify_req = Request::new(GetRequest { key: "slow".into() });
    verify_req.set_timeout(Duration::from_secs(2));
    let err = srv.client.get(verify_req).await.unwrap_err();
    assert_eq!(err.code(), Code::NotFound);

    // Generous deadline on Set succeeds despite latency.
    let mut ok_req = Request::new(SetRequest {
        key: "fast-enough".into(),
        value: b"ok".to_vec(),
    });
    ok_req.set_timeout(Duration::from_secs(2));
    let resp = srv.client.set(ok_req).await.unwrap().into_inner();
    assert_eq!(resp.version, 1);

    srv.shutdown().await;
}

#[tokio::test]
async fn grpc_reflection_lists_key_value_service() {
    assert!(!FILE_DESCRIPTOR_SET.is_empty());

    let srv = TestServer::start(Config::default()).await;
    let mut refl = ServerReflectionClient::new(srv.channel.clone());

    let req = tokio_stream::once(ServerReflectionRequest {
        host: String::new(),
        message_request: Some(MessageRequest::ListServices(String::new())),
    });

    let mut resp_stream = refl.server_reflection_info(req).await.unwrap().into_inner();
    let resp = tokio::time::timeout(Duration::from_secs(5), resp_stream.next())
        .await
        .expect("timed out waiting for reflection response")
        .unwrap()
        .unwrap();

    match resp.message_response {
        Some(MessageResponse::ListServicesResponse(list)) => {
            let names: Vec<_> = list.service.into_iter().map(|s| s.name).collect();
            assert!(
                names.iter().any(|n| n == "tinyredis.v1.KeyValue"),
                "expected tinyredis.v1.KeyValue in {names:?}"
            );
        }
        other => panic!("unexpected reflection response: {other:?}"),
    }

    drop(resp_stream);
    srv.shutdown().await;
}
