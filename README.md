<p align="center">
  <br/>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/rustmq-wordmark-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset="assets/rustmq-wordmark-light.svg" />
    <img src="assets/rustmq-wordmark-light.svg" alt="RustMQ — RabbitMQ + RocketMQ · One Safe Rust Binary" width="460" />
  </picture>
  <br/>
</p>

<p align="center">
  <a href="https://github.com/yuhuotech/rustmq/actions/workflows/ci.yml">
    <img src="https://github.com/yuhuotech/rustmq/actions/workflows/ci.yml/badge.svg" alt="CI Status" />
  </a>
  <img src="https://img.shields.io/badge/Rust-1.88%2B-orange?logo=rust" alt="Rust 1.88+" />
  <img src="https://img.shields.io/badge/unsafe__code-forbid-brightgreen" alt="unsafe_code forbid" />
  <img src="https://img.shields.io/badge/SDKs%20Verified-Go%20%C2%B7%20Java%20%C2%B7%20Python%20%C2%B7%20Node.js-38bdf8" alt="Multi-Language Verified" />
  <a href="LICENSE">
    <img src="https://img.shields.io/badge/License-Apache--2.0-blue" alt="License Apache-2.0" />
  </a>
</p>

<p align="center">
  <b>English</b> | <a href="./README_CN.md">简体中文</a>
</p>

<p align="center">
  <b>RustMQ</b> is a unified, production-oriented message broker written in <b>100% safe Rust</b>.<br/>
  It delivers <b>one ~13 MB binary + one TOML config file</b> with full wire-protocol compatibility for both<br/>
  <b>RabbitMQ</b> (AMQP 0-9-1, AMQP 1.0, Stream, MQTT, STOMP, Management HTTP) and <b>Apache RocketMQ</b> (4.x Remoting, Embedded NameServer, 5.x gRPC Proxy),<br/>
  backed by a unified <b>Multi-Raft</b> consensus core, isolated storage domains, and zero C/C++ runtime dependencies.
</p>

---

## Why RustMQ?

Running RabbitMQ (Erlang/OTP) and Apache RocketMQ (JVM NameServer + Broker + Proxy) side-by-side normally requires multiple runtimes, heavy baseline memory footprints, and fragmented operations. RustMQ unifies both ecosystems without sacrificing client compatibility:

| Dimension | Traditional RabbitMQ + RocketMQ Stack | **RustMQ** |
| :--- | :--- | :--- |
| **Deployment Unit** | Erlang VM + JVM NameServer + JVM Broker + 5.x Proxy | **Single ~13 MB static-friendly Rust binary + 1 TOML file** |
| **Memory Footprint** | Hundreds of MiB to multi-GiB idle baseline | **~12–17 MiB live RSS** while serving 15 official SDKs |
| **Memory Safety** | Mixed native NIFs / JVM GC pauses | **`#![forbid(unsafe_code)]`** workspace-wide, zero GC pauses |
| **Build Dependencies** | Erlang/OTP + JDK + OpenSSL/C toolchains | **Pure Rust** (`redb`, `rustls`, `ring`) — zero C/C++ broker deps |
| **Data Isolation** | Separate clusters and disks | **Compile-time namespace & directory isolation** (`rabbitmq/` vs `rocketmq/`) |
| **Clustering** | Mnesia/Ra + DLedger/Controller | **Unified Multi-Raft** (Metadata Group 0 + Data Shards `1..=N` on one TCP port) |
| **Client Migration** | Rewrite producers/consumers | **Drop-in replacement** — use unmodified official RabbitMQ & RocketMQ SDKs |

---

## Architecture

```mermaid
flowchart TB
    subgraph Clients["Unmodified Official Multi-Language SDKs (Go · Java · Python · Node.js)"]
        C1["AMQP 0-9-1 / AMQP 1.0<br/>(:5672 / :5671)"]
        C2["Stream / MQTT / STOMP<br/>(:5552 / :1883 / :61613)"]
        C3["Management HTTP<br/>(:15672)"]
        C4["RocketMQ 4.x Remoting<br/>NameServer :9876 · Broker :10911"]
        C5["RocketMQ 5.x gRPC Proxy<br/>(:8081)"]
    end

    subgraph Frontends["RustMQ Protocol Frontends (Pure-Rust tokio + rustls TLS/mTLS)"]
        P1["rustmq-proto-amqp &<br/>rustmq-proto-amqp10<br/>(Port-5672 Protocol Multiplexer)"]
        P2["rustmq-proto-stream<br/>rustmq-proto-mqtt<br/>rustmq-proto-stomp"]
        P3["rustmq-proto-rocket<br/>(JSON & Compact Binary · NameServer · gRPC)"]
    end

    subgraph Engines["Isolated Domain Engines"]
        E1["rustmq-core-rmq<br/>Exchanges · Classic/Quorum/Stream Queues<br/>DLX · TTL · Priority · SAC · Shovel/Fed · JWT"]
        E2["rustmq-core-rocket<br/>Topics · Delay/TimerWheel · 2PC Tx · SQL92<br/>FIFO Pop · LMQ · Request-Reply · ACL"]
    end

    subgraph Core["Unified Storage, Consensus & Observability"]
        S1["rustmq-storage<br/>Group-Commit SegmentLog · FixedIndexLog<br/>HashIndexLog (IndexFile) · Isolated redb KV"]
        S2["rustmq-raft<br/>Standalone Zero-Overhead Mode /<br/>Multi-Raft Cluster (:19000)"]
        S3["rustmq-server (:9090)<br/>Embedded Web Console · Admin REST<br/>Prometheus /metrics · Disk/RSS Watchdog"]
    end

    C1 --> P1 --> E1
    C2 --> P2 --> E1
    C3 --> P1
    C4 --> P3 --> E2
    C5 --> P3
    E1 --> S1
    E2 --> S1
    E1 -.-> S2
    E2 -.-> S2
    S1 --- S3
    S2 --- S3
```

---

## Protocol & Feature Matrix

### RabbitMQ Compatibility (`rustmq-core-rmq` + 5 Protocol Crates)
- **AMQP 0-9-1 (RabbitMQ Errata)** on `:5672` & AMQPS TLS/mTLS on `:5671`: Publisher Confirms, Mandatory Return, Transactions (`tx.*`), Basic.Consume / Get / Ack / Nack / Reject / Recover / QoS prefetch, multi-frame payloads, heartbeats, connection/channel flow control.
- **ISO/IEC 19464 AMQP 1.0 (RabbitMQ 4.0 native)**: Auto-detected and multiplexed on the **shared `:5672` / `:5671` port** via 8-byte protocol header sniffing.
- **RabbitMQ Stream Binary Protocol (`:5552`)**: 48-byte Osiris Chunk framing + CRC32, Credit-based flow control, `Publish v1/v2`, Super Stream routing, and non-destructive replay (`x-stream-offset`) accessible from both Stream and AMQP 0-9-1 clients.
- **MQTT 3.1 / 3.1.1 / 5.0 (`:1883`)**: QoS 0/1/2, Retained messages, Last Will & Testament (LWT), persistent sessions, wildcard routing bridged cleanly into `amq.topic`.
- **STOMP 1.0 / 1.1 / 1.2 (`:61613`)**: `CONNECT`/`STOMP`, `SEND`, `SUBSCRIBE`, `ACK`/`NACK`, transactions, heartbeats, binary frames, and RabbitMQ destination mapping (`/queue/`, `/topic/`, `/exchange/`, `/amq/queue/`).
- **Rich Exchanges & Queues**: `direct`, `fanout`, `topic`, `headers`, `x-delayed-message`, `x-consistent-hash`, `x-random`, Exchange-to-Exchange bindings with cycle detection, `alternate-exchange`, `CC`/`BCC`, Classic / Quorum (majority-commit hook + `x-delivery-limit`) / Stream queues, per-message & per-queue TTL, DLX with loop prevention, `x-max-priority`, `x-single-active-consumer`, `x-max-length` overflow strategies, `x-expires`, `exclusive`/`no_local`.
- **Operations & Security**: Management HTTP/HTTPS API (`:15672`, including `/api/definitions`, `/api/parameters`, `/api/overview`, queues/exchanges/bindings/vhosts/users), built-in native Shovel & Federation `LinkSupervisor`, SHA-256 salted auth + HS256 JWT OAuth2 scope authorization, automatic background SegmentLog GC.

### Apache RocketMQ 4.x & 5.x Compatibility (`rustmq-core-rocket` + `rustmq-proto-rocket`)
- **Embedded NameServer (`:9876`)**: Zero-dependency topic route discovery, broker cluster table, KV config, auto-create from `TBW102`, automatic `%RETRY%{group}` provisioning.
- **4.x Remoting Broker (`:10911`) & VIP Channel (`:10909`)**: Both JSON and compact `ROCKETMQ` binary serialization, authentic big-endian `MessageExt` wire encoding + CRC32 + zlib compression + Java UTF-16 `hashCode` tags + Hex `MessageId`.
- **5.x gRPC Proxy (`:8081`)**: Full `apache.rocketmq.v2.MessagingService` (`QueryRoute`, `Heartbeat`, `SendMessage`, `QueryAssignment`, `ReceiveMessage`, `AckMessage`, `ChangeInvisibleDuration`, `EndTransaction`, `NotifyClientTermination`, `Telemetry` bidi-stream).
- **Storage & Indexing**: Append-only Group-Commit `CommitLog`, 20-byte fixed-stride `ConsumeQueue`, authentic 40-byte-header hash-chained `IndexFile` (`HashIndexLog`) for `UNIQ_KEY` & `KEYS` lookup, automatic `message_retention_hours` segment GC.
- **Advanced Messaging Semantics**:
  - Batch production (`SEND_BATCH_MESSAGE`)
  - 4.x 18-level Delay (`SCHEDULE_TOPIC_XXXX`) & 5.x arbitrary-millisecond TimerWheel (`rmq_sys_wheel_timer`)
  - 2PC Distributed Transactions (Half/Op topics, Commit/Rollback, server-initiated `CHECK_TRANSACTION_STATE` callbacks)
  - Tag filtering & full **SQL92** expression parser/evaluator (`CHECK_CLIENT_CONFIG` + `PULL_MESSAGE`)
  - Orderly consumption queue locking (`LOCK_BATCH_MQ` / `UNLOCK_BATCH_MQ`)
  - 5.x Pop consumption with strict **FIFO `MessageGroup`** serialization & invisible-time Revive
  - Lightweight Message Queues (**LMQ** `%LMQ%` single-write multi-dispatch)
  - Synchronous **Request-Reply** (`SEND_REPLY_MESSAGE` + `PUSH_REPLY_MESSAGE_TO_CLIENT 326`)
  - Namespace isolation, HMAC-SHA1 fine-grained dynamic ACL, and `mqadmin` administration commands.

### Unified Core & Observability
- **Dual-Mode Consensus**: `mode = "standalone"` runs with zero Raft overhead; `mode = "cluster"` activates persistent Multi-Raft (Group 0 metadata + configurable data shards) with online `add-node` / `remove-node`, `InstallSnapshot`, `TimeoutNow` leadership transfer, and internal TLS/mTLS.
- **Built-in Observability (`:9090`)**: Offline embedded HTML Web Console (`/`), Admin JSON REST API, Prometheus `/metrics`, and cross-platform Disk + Process RSS Backpressure Watchdog.

---

## Quick Start

### Prerequisites
- **Rust `1.88+`** (edition 2024)
- **`protoc`** (Protocol Buffers compiler, required at build time for RocketMQ 5.x gRPC definitions)

### 1. Build the Single Binary

```bash
git clone https://github.com/yuhuotech/rustmq.git
cd rustmq
cargo build --release --bin rustmq
```

This produces one ~13 MB binary at `./target/release/rustmq`.

### 2. Validate Configuration & Start Standalone

```bash
# Validate config & environment overrides without starting
./target/release/rustmq check-config -c config/rustmq.example.toml

# Start both RabbitMQ and RocketMQ engines in a single process
./target/release/rustmq -c config/rustmq.example.toml
```

Once running:
- **Embedded Web Console**: `http://127.0.0.1:9090/`
- **Prometheus Metrics**: `http://127.0.0.1:9090/metrics`
- **RabbitMQ Management API**: `http://127.0.0.1:15672/api/overview` (default `guest` / `guest`)
- **RabbitMQ AMQP 0-9-1 & AMQP 1.0**: `127.0.0.1:5672`
- **RocketMQ NameServer**: `127.0.0.1:9876` · **Broker**: `127.0.0.1:10911` · **5.x gRPC Proxy**: `127.0.0.1:8081`

### 3. Built-in Storage Benchmark

```bash
./target/release/rustmq bench-storage --records 20000 --payload-bytes 512 --concurrency 32 --flush-policy group-commit
```

---

## Multi-Raft Cluster Deployment

Switching from standalone to a 3-node (or 5-node) high-availability Multi-Raft cluster uses the **same binary** — update only `[node]` and `[cluster]` in `rustmq.toml`:

```toml
[node]
node_id = 1
data_dir = "/var/lib/rustmq/node-1"

[cluster]
mode = "cluster"
raft_listen_addr = "0.0.0.0:19000"
advertise_addr = "10.0.0.11"
default_replication_factor = 3
data_shard_count = 16
peers = [
  { id = 1, addr = "10.0.0.11:19000" },
  { id = 2, addr = "10.0.0.12:19000" },
  { id = 3, addr = "10.0.0.13:19000" },
]
```

Inspect or dynamically scale cluster membership at runtime via the built-in CLI:

```bash
./target/release/rustmq admin cluster-status --admin-addr http://127.0.0.1:9090
./target/release/rustmq admin node-info      --admin-addr http://127.0.0.1:9090
./target/release/rustmq admin add-node       --admin-addr http://127.0.0.1:9090 --node-id 4 --addr 10.0.0.14:19000
./target/release/rustmq admin remove-node    --admin-addr http://127.0.0.1:9090 --node-id 4
```

See [config/rustmq.example.toml](config/rustmq.example.toml) for the complete annotated reference (TLS/mTLS, JWT auth, Shovel, Federation, ACL, retention, and backpressure watermarks).

---

## Default Ports

| Service / Protocol | Default Port | Config Key |
| :--- | :---: | :--- |
| AMQP 0-9-1 & AMQP 1.0 (auto-multiplexed) | `5672` | `rabbitmq.amqp_listen_addr` |
| AMQPS (TLS/mTLS, optional) | `5671` | `rabbitmq.amqps_listen_addr` |
| RabbitMQ Stream Binary Protocol | `5552` | `rabbitmq.stream_listen_addr` |
| MQTT 3.1 / 3.1.1 / 5.0 | `1883` | `rabbitmq.mqtt_listen_addr` |
| STOMP 1.0 / 1.1 / 1.2 | `61613` | `rabbitmq.stomp_listen_addr` |
| RabbitMQ Management HTTP/HTTPS API | `15672` | `rabbitmq.management_listen_addr` |
| RocketMQ Embedded NameServer | `9876` | `rocketmq.namesrv_listen_addr` |
| RocketMQ 4.x Broker Remoting | `10911` | `rocketmq.broker_listen_addr` |
| RocketMQ 4.x Broker VIP Channel | `10909` | `rocketmq.vip_listen_addr` |
| RocketMQ 5.x gRPC Proxy | `8081` | `rocketmq.grpc_proxy_listen_addr` |
| Multi-Raft Internal Consensus | `19000` | `cluster.raft_listen_addr` |
| Admin REST, Embedded Web UI & Prometheus | `9090` | `observability.admin_listen_addr` |

---

## Verified Multi-Language Official SDK Matrix

Every protocol is continuously regression-tested live against `./target/release/rustmq` using **15 unmodified official external SDKs across 4 languages** (see [scripts/run-compat-suite.sh](scripts/run-compat-suite.sh) and [.github/workflows/ci.yml](.github/workflows/ci.yml)):

| Language | Official SDK / Client | Verified Scenarios |
| :--- | :--- | :--- |
| **Go** | `github.com/rabbitmq/amqp091-go` | Confirms, Topic/Headers routing, Ack/Nack, DLX |
| **Go** | `github.com/Azure/go-amqp` | ISO AMQP 1.0 over shared `:5672` port |
| **Go** | `github.com/rabbitmq/rabbitmq-stream-go-client` | Osiris Chunk publish/consume, credit flow control |
| **Go** | `github.com/eclipse/paho.mqtt.golang` | MQTT wildcards, QoS 1 pub/sub |
| **Go** | `github.com/go-stomp/stomp/v3` | STOMP frames, subscriptions, transactions |
| **Go** | `github.com/apache/rocketmq-client-go/v2` | NameServer route discovery, Remoting produce/consume |
| **Go** | `github.com/apache/rocketmq-clients/golang/v5` | 5.x gRPC Producer + SimpleConsumer + Ack |
| **Java** | `com.rabbitmq:amqp-client` | Confirms, Mandatory Return, Headers, Priority, DLX, TX |
| **Java** | `org.apache.rocketmq:rocketmq-client:4.9.8` | Compact Remoting, Batch, SQL92 filter, 1s Delay, Orderly Lock, 2PC Commit & Rollback |
| **Java** | `org.apache.rocketmq:rocketmq-client-java:5.0.7` | 5.x gRPC Producer, FIFO `MessageGroup`, SimpleConsumer + Ack |
| **Python** | `pika` | Confirms, Fanout, 200 KiB multi-frame, Nack `redelivered`, TTL->DLX |
| **Python** | `paho-mqtt` (v5.0) | MQTT 5.0 CONNACK + Retained message immediate delivery |
| **Python** | Management HTTP Client | `/api/definitions` round-trip validation |
| **Node.js** | `amqplib` | Confirms, Topic, Headers, non-destructive Stream Queue multi-consumer replay |
| **Node.js** | `mqtt` (v5.0) | MQTT 5.0 pub/sub round-trip |

Run the entire live 4-language regression suite locally:

```bash
cargo build --release --bin rustmq
./scripts/run-compat-suite.sh go java python node
```

---

## Workspace Structure (13 Crates)

| Crate | Responsibility |
| :--- | :--- |
| `crates/rustmq-common` | Shared error types, `ByteSize`, delay parser, CRC32, pure-Rust `tokio-rustls` TLS/mTLS |
| `crates/rustmq-config` | Strict TOML config (`deny_unknown_fields`), env overrides, port/TLS/cluster validation |
| `crates/rustmq-storage` | Group-commit `SegmentLog`, `FixedIndexLog`, 40B-header `HashIndexLog`, isolated `RedbKvStore` |
| `crates/rustmq-raft` | Standalone/Multi-Raft `ClusterNode`, WAL/snapshots, online membership, internal TLS |
| `crates/rustmq-core-rmq` | RabbitMQ routing, queues (Classic/Quorum/Stream), TTL/DLX, JWT auth, SegmentLog GC |
| `crates/rustmq-proto-amqp` | AMQP 0-9-1 wire codec/server, Management HTTP API, native Shovel & Federation links |
| `crates/rustmq-proto-amqp10` | ISO/IEC 19464 AMQP 1.0 codec & multiplexed port-5672 handler |
| `crates/rustmq-proto-stream` | RabbitMQ Stream binary protocol (`:5552`) with Osiris Chunks & Super Streams |
| `crates/rustmq-proto-mqtt` | MQTT 3.1 / 3.1.1 / 5.0 server bridged to `amq.topic` |
| `crates/rustmq-proto-stomp` | STOMP 1.0 / 1.1 / 1.2 frame codec & server |
| `crates/rustmq-core-rocket` | RocketMQ 4.x/5.x engine: `MessageExt`, Delay/Timer, 2PC Tx, SQL92, FIFO Pop, LMQ, ACL |
| `crates/rustmq-proto-rocket` | Embedded NameServer, Remoting Broker/VIP, `mqadmin`, 5.x gRPC Proxy |
| `crates/rustmq-server` | Single binary runtime orchestrator, cluster bridge, backpressure watchdog, Web UI, CLI |

---

## Compatibility Boundaries

RustMQ aims for **100% client wire-protocol and operational API compatibility**, with three intentional architectural boundaries:

1. **No mixed Erlang/Java cluster membership**: A RustMQ cluster runs unified Rust Multi-Raft and must be composed of RustMQ nodes.
2. **No `.ez` Erlang or `.jar` Java plugin binary loading**: Equivalent official plugin capabilities (Delayed Exchange, Consistent Hash, Shovel, Federation, MQTT, STOMP, Stream, Management, JWT, ACL) are compiled natively in Rust.
3. **No in-place legacy disk directory mounting**: Existing Erlang Mnesia/Quorum or Java CommitLog directories cannot be mounted directly; migrate over the wire (e.g., via native Shovel/Federation or consumers/producers).

---

## Development & Testing

```bash
# Run all 135 Rust unit & integration tests across all 13 crates
cargo test --workspace

# Strict lint gate (zero warnings, unsafe_code = forbid)
cargo clippy --workspace --all-targets -- -D warnings

# Run selected or all multi-language official SDK suites
./scripts/run-compat-suite.sh go java python node
```

---

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
