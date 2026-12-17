# tinyredis

A tiny, single-node, in-memory Redis-like key-value store in Rust served over gRPC and Protocol Buffers (`tonic` + `prost`).

Keys are UTF-8 strings (1–1024 bytes) and values are opaque byte slices (up to 1 MiB). Every mutation (`Set` or `Delete` of an existing key) increments a store-wide monotonic `version` counter starting at `1`.

## Architecture & Layout

| Path | Role |
|---|---|
| `proto/tinyredis/v1/kv.proto` | Wire contract for `tinyredis.v1.KeyValue` (`Get`, `Set`, `Delete`, `Watch`) |
| `build.rs` | `tonic-prost-build` codegen for Rust types, client/server traits, and `tinyredis_descriptor.bin` |
| `src/lib.rs` | Re-exports generated protobuf types (`pb`) alongside `store`, `service`, and `server` |
| `src/store.rs` | Transport-agnostic in-memory `Store` (`Mutex<Inner>` + global `tokio::sync::broadcast` channel) |
| `src/service.rs` | `KvService` implementing `KeyValue`: validation, status mapping, `Watch` streaming, and deadline enforcement |
| `src/server.rs` | `serve()` wiring `Store`, `KvService`, gRPC v1 reflection, and graceful shutdown |
| `src/bin/server.rs` | `tinyredis-server` binary |
| `src/bin/cli.rs` | `tinyredis-cli` binary |
| `tests/grpc.rs` | End-to-end TCP integration tests against `tinyredis::server::serve` |

## Quickstart

Requires Rust 1.85+ and `protoc` (for `tonic-prost-build`).

Start the server in one terminal:

```bash
cargo run --bin tinyredis-server -- --addr 127.0.0.1:6380
```

Server flags:
- `--addr <SOCKET_ADDR>` — listen address (default `127.0.0.1:6380`)
- `--latency-ms <N>` — artificial delay added to every unary RPC (default `0`)
- `--event-capacity <N>` — broadcast buffer capacity before lagging `Watch` streams abort (default `1024`, minimum `1`)

Run commands with `tinyredis-cli` in another terminal:

```bash
# Write, read, and delete
cargo run --bin tinyredis-cli -- set greeting "hello world"
cargo run --bin tinyredis-cli -- get greeting
cargo run --bin tinyredis-cli -- del greeting

# Watch a key (include --initial to emit its current value as a PUT first)
cargo run --bin tinyredis-cli -- watch --initial greeting
```

CLI flags:
- `--addr <URL>` — server URL (default `http://127.0.0.1:6380`)
- `--timeout-ms <N>` — per-request deadline in milliseconds
- Subcommands: `get <key>`, `set <key> <value>`, `del <key>` (alias `delete`), `watch <key> [--initial]`

## Status Codes & Deadlines

| Status Code | When Returned |
|---|---|
| `INVALID_ARGUMENT` | Empty key, key longer than 1024 bytes, or value larger than 1 MiB (1,048,576 bytes) |
| `NOT_FOUND` | `Get` or `Delete` on a key that does not exist |
| `DEADLINE_EXCEEDED` | The `grpc-timeout` deadline expired before the server responded (or while a `Watch` stream was open) |
| `ABORTED` | A `Watch` client fell too far behind and missed broadcast events (client should re-read and re-watch) |
| `UNAVAILABLE` | An open `Watch` stream was closed because `tinyredis-server` is shutting down |

### Demonstrating Deadlines

By default, `tonic` converts expired timeouts into `CANCELLED`. `KvService` parses the `grpc-timeout` header directly and enforces it slightly ahead of `tonic`'s timeout layer (`DEADLINE_MARGIN = 5 ms`), while `tinyredis-cli` pairs `Request::set_timeout` with a local `tokio::time::timeout` so callers consistently observe `DEADLINE_EXCEEDED`.

To see this in action, start the server with artificial unary latency and issue a tighter client deadline:

```bash
# Terminal 1: 500 ms artificial latency on unary RPCs
cargo run --bin tinyredis-server -- --latency-ms 500

# Terminal 2: 100 ms deadline fails with DeadlineExceeded (and does not write the key)
cargo run --bin tinyredis-cli -- --timeout-ms 100 set slow value
# error: DeadlineExceeded: ...

# Terminal 2: 1000 ms deadline succeeds
cargo run --bin tinyredis-cli -- --timeout-ms 1000 set slow value
```

## gRPC Reflection & Testing

`tinyredis-server` exposes gRPC Server Reflection (`v1`) using the descriptor set generated at build time, so tools like `grpcurl` can inspect and call it without a local `.proto` file:

```bash
grpcurl -plaintext 127.0.0.1:6380 list
grpcurl -plaintext 127.0.0.1:6380 describe tinyredis.v1.KeyValue
grpcurl -plaintext -d '{"key":"greeting"}' 127.0.0.1:6380 tinyredis.v1.KeyValue/Get
```

Run formatting, lints, and the unit + integration test suite:

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```
