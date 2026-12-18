# Rust client

[![CI](https://github.com/diavasis/diavasi-client/actions/workflows/ci.yml/badge.svg)](https://github.com/diavasis/diavasi-client/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/diavasi-client.svg)](https://crates.io/crates/diavasi-client)
[![docs.rs](https://docs.rs/diavasi-client/badge.svg)](https://docs.rs/diavasi-client)
[![license](https://img.shields.io/github/license/diavasis/diavasi-client)](https://github.com/diavasis/diavasi-client/blob/main/LICENSE)

`diavasi-client` is a thin client of `diavasi.data.v1`. `run` opens a TLS stream, sends the bearer token, Hello version 1, then JoinGroup, and settles each batch with one Ack or one Nack. A missing handler acks, and the ack carries the batch attempt id. The crate stores no cursor and does not dedupe on `record_id`. A dropped stream is how unacked batches return. Reconnect with the same consumer id and the server replays them.

`proto/data.proto` in this repository is the copy of `diavasi.data.v1` from [github.com/diavasis/diavasi](https://github.com/diavasis/diavasi) tag `v0.16.0`. The crates.io crate `diavasi-client` is version 0.2.0. It is not a dependency of the server.

Nack and Renew need a Diavasi server at 0.15.0 or newer. RetryAfter needs 0.16.0 or newer. The client does not sniff the server version.

## Install

```toml
[dependencies]
diavasi-client = "0.2.0"
```

## Library

```rust
let pem = std::fs::read("/tmp/diavasi-sdk/dataplane-ca.crt")?;
let mut opts = diavasi_client::Options::new(
    "127.0.0.1:7710",
    pem,
    "sdk-demo",
    "demo",
    "rust",
);
opts.expect_records = Some(8);
let report = diavasi_client::run(opts)?;
println!("{:?}", report.batch_ids);
```

`max_in_flight` defaults to 1. `halt_after_acks` closes after that many acks and does not send Leave. `expect_records` sends Leave once that many records are acked or poisoned. Retry does not count until a later ack. `handler` returns `Decision::Ack`, `Retry`, `RetryAfter`, or `Poison`. A reason must be empty or at most 64 bytes of `[a-z0-9_.-]`, or the call returns `ClientError::InvalidReason` and sends nothing. `on_handler_error` defaults to `Raise` (close with no Nack); `Retry` and `Poison` Nack with reason `handler_error`. `auto_renew` defaults to false. While the handler runs, a non-zero lease is renewed at halfway and then every L/2. `run_async` is the same call on the caller's runtime.

`ClientError::Protocol` carries codes 1 through 8: bad version, bad state, unknown ack, duplicate ack, group not running, unsupported, internal, heartbeat timeout. `ClientError::Call` is a gRPC status. A bad token is `UNAUTHENTICATED` with message `unauthorized`. A group that is not running is protocol code 5.

## Example

From this repository:

```bash
cargo run --bin diavasi-consume -- \
  --addr 127.0.0.1:7710 --ca /tmp/diavasi-sdk/dataplane-ca.crt \
  --token sdk-demo --group demo --consumer rust --total 8
```

Retry the first batch, then ack the redelivery:

```bash
cargo run --bin diavasi-consume -- \
  --addr 127.0.0.1:7710 --ca /tmp/diavasi-sdk/dataplane-ca.crt \
  --token sdk-demo --group demo --consumer rust --total 8 --nack-first
```

Poison the batch that contains record 3. `record_ids` omits that batch. The process stops when acked plus poisoned records reach `--total`:

```bash
cargo run --bin diavasi-consume -- \
  --addr 127.0.0.1:7710 --ca /tmp/diavasi-sdk/dataplane-ca.crt \
  --token sdk-demo --group demo --consumer rust --total 8 --poison-record 3
```

Flags: `--addr`, `--ca`, `--token`, `--group`, `--consumer`, `--total`, `--max-in-flight` (default 1), `--halt-after`, `--nack-first`, `--poison-record N`, `--retry-after-ms N`, `--slow-ms N`, `--auto-renew`. The last occurrence of a flag wins. The binary prints `record_ids`, `batch_ids`, `ack_attempts`, `deliveries`, and `renews`. A redelivery with a new attempt id prints `redelivered`. `--retry-after-ms` also prints `retry_gap_ms`. `--slow-ms` with `--auto-renew` sleeps in the handler so the library sends Renew. Nack and Renew need server 0.15.0 or newer. RetryAfter needs 0.16.0 or newer.

```bash
docker compose -f clients/docker-compose.yml --profile rust up --abort-on-container-exit
```

## Test

`cargo test` skips the server cases until `DIAVASI_DATA_ADDR`, `DIAVASI_CA`, and `DIAVASI_API_TOKEN` are set. With those set, it consumes `DIAVASI_TOTAL` records (default 8) from `DIAVASI_GROUP`.
