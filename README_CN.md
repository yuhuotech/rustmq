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
  <img src="https://img.shields.io/badge/SDK%20%E5%AE%9E%E6%B5%8B%E9%80%9A%E8%BF%87-Go%20%C2%B7%20Java%20%C2%B7%20Python%20%C2%B7%20Node.js-38bdf8" alt="多语言官方 SDK 实测通过" />
  <a href="LICENSE">
    <img src="https://img.shields.io/badge/License-Apache--2.0-blue" alt="License Apache-2.0" />
  </a>
</p>

<p align="center">
  <a href="./README.md">English</a> | <b>简体中文</b>
</p>

<p align="center">
  <b>RustMQ</b> 是使用 <b>100% 安全 Rust（<code>unsafe_code = "forbid"</code>）</b>重写的高性能统一消息中间件。<br/>
  <b>单个 ~13 MB 二进制进程 + 一份 TOML 配置文件</b>，同时完整兼容<br/>
  <b>RabbitMQ</b>（AMQP 0-9-1 / AMQP 1.0 / Stream / MQTT / STOMP / Management HTTP）与 <b>Apache RocketMQ</b>（4.x Remoting / 内嵌 NameServer / 5.x gRPC Proxy），<br/>
  底层由统一 <b>Multi-Raft</b> 共识引擎与严格隔离的纯 Rust 存储底座驱动，零 C/C++ 运行时依赖。
</p>

---

## 为什么选择 RustMQ？

传统架构下同时运维 RabbitMQ（Erlang/OTP）与 Apache RocketMQ（JVM NameServer + Broker + 5.x Proxy）需要多套运行时、高昂的基础内存占用与割裂的监控体系。RustMQ 在保持官方客户端零改造兼容的前提下统一了两套生态：

| 对比维度 | 传统 RabbitMQ + RocketMQ 组合 | **RustMQ** |
| :--- | :--- | :--- |
| **部署形态** | Erlang VM + JVM NameServer + Broker + 5.x Proxy | **单个 ~13 MB 二进制 + 1 份 TOML 配置文件** |
| **运行内存** | 空载数百 MiB 至数 GiB | **~12–17 MiB 实测 RSS**（并发服务 15 套官方 SDK） |
| **内存与并发安全** | 混合 NIF / JVM GC 停顿 | **全仓 `unsafe_code = "forbid"`，零 GC 停顿** |
| **构建与运行依赖** | Erlang/OTP + JDK + OpenSSL/C 工具链 | **纯 Rust 实现**（`redb` / `rustls` / `ring`），零 C/C++ 依赖 |
| **数据域隔离** | 独立集群与运维体系 | **编译期命名空间 + 磁盘目录强隔离**（`rabbitmq/` 与 `rocketmq/`） |
| **高可用共识** | Mnesia/Ra + DLedger/Controller | **统一 Multi-Raft**（元数据 Group 0 + 数据分片 `1..=N` 复用单 TCP 端口） |
| **业务迁移成本** | 需改写客户端 SDK | **开箱直连** — 直接使用未修改的官方 RabbitMQ / RocketMQ SDK |

---

## 整体架构

```mermaid
flowchart TB
    subgraph Clients["未修改的多语言官方 SDK（Go · Java · Python · Node.js）"]
        C1["AMQP 0-9-1 / AMQP 1.0<br/>(:5672 / :5671)"]
        C2["Stream / MQTT / STOMP<br/>(:5552 / :1883 / :61613)"]
        C3["Management HTTP<br/>(:15672)"]
        C4["RocketMQ 4.x Remoting<br/>NameServer :9876 · Broker :10911"]
        C5["RocketMQ 5.x gRPC Proxy<br/>(:8081)"]
    end

    subgraph Frontends["RustMQ 协议接入层（纯 Rust tokio + rustls TLS/mTLS）"]
        P1["rustmq-proto-amqp &<br/>rustmq-proto-amqp10<br/>(5672 端口协议自动识别复用)"]
        P2["rustmq-proto-stream<br/>rustmq-proto-mqtt<br/>rustmq-proto-stomp"]
        P3["rustmq-proto-rocket<br/>(JSON & 紧凑二进制 · NameServer · gRPC)"]
    end

    subgraph Engines["双引擎独立消息核心"]
        E1["rustmq-core-rmq<br/>全类型 Exchange · Classic/Quorum/Stream 队列<br/>DLX · TTL · 优先级 · SAC · Shovel/Federation · JWT"]
        E2["rustmq-core-rocket<br/>Topic · 18 级延迟/TimerWheel · 2PC 事务 · SQL92<br/>FIFO Pop · LMQ · Request-Reply · ACL"]
    end

    subgraph Core["统一存储、共识与可观测底座"]
        S1["rustmq-storage<br/>Group Commit 分段日志 · FixedIndexLog<br/>40B 头 HashIndexLog (IndexFile) · 隔离 redb KV"]
        S2["rustmq-raft<br/>单机零开销模式 /<br/>Multi-Raft 集群 (:19000)"]
        S3["rustmq-server (:9090)<br/>内嵌离线 Web 控制台 · Admin REST<br/>Prometheus /metrics · 磁盘/内存背压看门狗"]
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

## 协议与特性全景

### RabbitMQ 兼容引擎（`rustmq-core-rmq` + 5 个协议 Crate）
- **AMQP 0-9-1（RabbitMQ Errata）**（`:5672` / AMQPS `:5671`）：Publisher Confirms、Mandatory Return、本地事务（`tx.*`）、Consume / Get / Ack / Nack / Reject / Recover / QoS 预取、大消息多帧拆组包、心跳与流控。
- **ISO/IEC 19464 AMQP 1.0（RabbitMQ 4.0 原生模式）**：在**同一 `:5672` / `:5671` 端口**自动嗅探 8 字节协议头完成复用分流。
- **RabbitMQ Stream 二进制协议（`:5552`）**：48 字节 Osiris Chunk + CRC32、Credit 流控、`Publish v1/v2`、Super Stream 路由，支持 Stream 协议与 AMQP 0-9-1 客户端基于 `x-stream-offset` 非破坏性重复消费。
- **MQTT 3.1 / 3.1.1 / 5.0（`:1883`）**：QoS 0/1/2、Retained 保留消息、LWT 遗嘱消息、持久会话、通配符路由并桥接至 `amq.topic`。
- **STOMP 1.0 / 1.1 / 1.2（`:61613`）**：事务、ACK/NACK、心跳、二进制帧与完整 RabbitMQ 目标路径映射（`/queue/`、`/topic/`、`/exchange/`、`/amq/queue/`）。
- **交换机与队列高级能力**：`direct` / `fanout` / `topic` / `headers` / `x-delayed-message` / `x-consistent-hash` / `x-random`、E2E 环路检测、`alternate-exchange`、`CC`/`BCC`、Classic / Quorum（多数派复制钩子 + `x-delivery-limit`）/ Stream 队列、消息与队列级 TTL、防死循环 DLX、优先级队列、`x-single-active-consumer`、`x-max-length` 溢出策略、`x-expires`、`exclusive`/`no_local`。
- **运维与安全**：Management HTTP/HTTPS API（`:15672`，支持 `/api/definitions` 导入导出与 `/api/parameters`）、原生 Shovel 与 Federation 跨节点链路监管器、SHA-256 认证 + HS256 JWT OAuth2 鉴权、后台分段日志自动 GC。

### Apache RocketMQ 4.x & 5.x 兼容引擎（`rustmq-core-rocket` + `rustmq-proto-rocket`）
- **内嵌 NameServer（`:9876`）**：零外部进程依赖的路由发现、集群拓扑、KV 配置、`TBW102` 自动建 Topic 及 `%RETRY%{group}` 自动创建。
- **4.x Remoting Broker（`:10911`）与 VIP 通道（`:10909`）**：同时支持 JSON 与 `ROCKETMQ` 紧凑二进制协议、标准大端 `MessageExt` + CRC32 + zlib 压缩 + Java UTF-16 `hashCode` Tag 索引 + Hex `MessageId`。
- **5.x gRPC Proxy（`:8081`）**：完整实现 `apache.rocketmq.v2.MessagingService`（含 `QueryRoute`、`SendMessage`、`ReceiveMessage`、`AckMessage`、`ChangeInvisibleDuration`、`EndTransaction`、`Telemetry` 双向流等）。
- **存储与索引**：Group Commit 顺序追加 `CommitLog`、20 字节定长 `ConsumeQueue`、标准 40 字节头链式哈希 `IndexFile`（`HashIndexLog` 支持 `UNIQ_KEY` 与 `KEYS` 时间范围查询）、按 `message_retention_hours` 自动过期清理。
- **核心消息语义**：
  - 批量发送（`SEND_BATCH_MESSAGE`）
  - 4.x 18 级固定延迟（`SCHEDULE_TOPIC_XXXX`）与 5.x 毫秒级任意定时（`rmq_sys_wheel_timer`）
  - 2PC 分布式事务（Half / Op Topic、提交/回滚、服务端主动回查 `CHECK_TRANSACTION_STATE`）
  - Tag 过滤与完整 **SQL92** 语法解析求值器（`CHECK_CLIENT_CONFIG` + `PULL_MESSAGE`）
  - 顺序消费队列锁（`LOCK_BATCH_MQ` / `UNLOCK_BATCH_MQ`）
  - 5.x Pop 消费、严格 **FIFO `MessageGroup`** 串行锁与不可见时间到期 Revive 重投
  - 轻量级队列 **LMQ**（`%LMQ%` 一次写入多队列分发）
  - 同步 **Request-Reply** 应答推送（`PUSH_REPLY_MESSAGE_TO_CLIENT 326`）
  - Namespace 隔离、HMAC-SHA1 细粒度动态 ACL 以及常用 `mqadmin` 管理命令。

### 统一底座与可观测性
- **单机/集群零成本切换**：`mode = "standalone"` 零共识开销；`mode = "cluster"` 开启持久化 Multi-Raft（Group 0 元数据 + 数据分片），支持运行期在线 `add-node`/`remove-node`、`InstallSnapshot` 快照安装、`TimeoutNow` Leader 迁移及内部 TLS/mTLS。
- **内嵌控制台与保护机制（`:9090`）**：零外网依赖的嵌入式 Web 管理台（`/`）、Admin REST API、Prometheus `/metrics` 与跨平台磁盘/进程 RSS 背压看门狗。

---

## 快速开始

### 环境准备
- **Rust `1.88+`**（Edition 2024）
- **`protoc`**（构建期编译 RocketMQ 5.x Protobuf / gRPC 接口所需）

### 1. 编译单二进制

```bash
git clone https://github.com/yuhuotech/rustmq.git
cd rustmq
cargo build --release --bin rustmq
```

构建产物为单个约 13 MB 的可执行文件：`./target/release/rustmq`。

### 2. 校验配置并启动单机模式

```bash
# 不启动服务，仅校验 TOML 配置与环境变量覆盖
./target/release/rustmq check-config -c config/rustmq.example.toml

# 单进程同时拉起 RabbitMQ 与 RocketMQ 全套协议服务
./target/release/rustmq -c config/rustmq.example.toml
```

启动后即可直接访问：
- **内嵌 Web 控制台**：`http://127.0.0.1:9090/`
- **Prometheus 监控指标**：`http://127.0.0.1:9090/metrics`
- **RabbitMQ Management API**：`http://127.0.0.1:15672/api/overview`（默认账号 `guest` / `guest`）
- **RabbitMQ AMQP 0-9-1 / 1.0**：`127.0.0.1:5672`
- **RocketMQ NameServer**：`127.0.0.1:9876` · **Broker**：`127.0.0.1:10911` · **5.x gRPC Proxy**：`127.0.0.1:8081`

### 3. 运行内置磁盘存储压测

```bash
./target/release/rustmq bench-storage --records 20000 --payload-bytes 512 --concurrency 32 --flush-policy group-commit
```

---

## 3 节点 Multi-Raft 集群部署

单机与集群共用同一个 `rustmq` 二进制文件，只需在各节点的 `rustmq.toml` 中修改 `[node]` 和 `[cluster]`：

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

使用内置 `rustmq admin` 子命令即可在线巡检或动态扩缩容：

```bash
./target/release/rustmq admin cluster-status --admin-addr http://127.0.0.1:9090
./target/release/rustmq admin node-info      --admin-addr http://127.0.0.1:9090
./target/release/rustmq admin add-node       --admin-addr http://127.0.0.1:9090 --node-id 4 --addr 10.0.0.14:19000
./target/release/rustmq admin remove-node    --admin-addr http://127.0.0.1:9090 --node-id 4
```

完整配置项（TLS/mTLS、JWT、Shovel、Federation、ACL、过期清理与背压水位）见 [config/rustmq.example.toml](config/rustmq.example.toml)。

---

## 默认端口一览

| 服务 / 协议 | 默认端口 | 配置项 |
| :--- | :---: | :--- |
| AMQP 0-9-1 & AMQP 1.0（自动复用） | `5672` | `rabbitmq.amqp_listen_addr` |
| AMQPS（TLS/mTLS，按需启用） | `5671` | `rabbitmq.amqps_listen_addr` |
| RabbitMQ Stream 二进制协议 | `5552` | `rabbitmq.stream_listen_addr` |
| MQTT 3.1 / 3.1.1 / 5.0 | `1883` | `rabbitmq.mqtt_listen_addr` |
| STOMP 1.0 / 1.1 / 1.2 | `61613` | `rabbitmq.stomp_listen_addr` |
| RabbitMQ Management HTTP/HTTPS | `15672` | `rabbitmq.management_listen_addr` |
| RocketMQ 内嵌 NameServer | `9876` | `rocketmq.namesrv_listen_addr` |
| RocketMQ 4.x Broker Remoting | `10911` | `rocketmq.broker_listen_addr` |
| RocketMQ 4.x Broker VIP 通道 | `10909` | `rocketmq.vip_listen_addr` |
| RocketMQ 5.x gRPC Proxy | `8081` | `rocketmq.grpc_proxy_listen_addr` |
| Multi-Raft 内部共识端口 | `19000` | `cluster.raft_listen_addr` |
| Admin REST / 嵌入式 Web UI / Prometheus | `9090` | `observability.admin_listen_addr` |

---

## 多语言官方 SDK 实测矩阵

项目内置四语言（**Go / Java / Python / Node.js**）共 **15 套未修改官方 SDK** 端到端回归测试，并已接入 GitHub Actions CI（见 [scripts/run-compat-suite.sh](scripts/run-compat-suite.sh) 与 [.github/workflows/ci.yml](.github/workflows/ci.yml)）：

| 语言 | 官方 SDK | 已验证核心场景 |
| :--- | :--- | :--- |
| **Go** | `github.com/rabbitmq/amqp091-go` | Confirms、Topic/Headers 路由、Ack/Nack、DLX |
| **Go** | `github.com/Azure/go-amqp` | 复用 `:5672` 端口的 ISO AMQP 1.0 收发 |
| **Go** | `github.com/rabbitmq/rabbitmq-stream-go-client` | Osiris Chunk 写入/消费、Credit 流控 |
| **Go** | `github.com/eclipse/paho.mqtt.golang` | MQTT 通配符订阅、QoS 1 收发 |
| **Go** | `github.com/go-stomp/stomp/v3` | STOMP 帧协议、订阅与事务 |
| **Go** | `github.com/apache/rocketmq-client-go/v2` | NameServer 路由发现、4.x Remoting 收发 |
| **Go** | `github.com/apache/rocketmq-clients/golang/v5` | 5.x gRPC Producer + SimpleConsumer + Ack |
| **Java** | `com.rabbitmq:amqp-client` | Confirms、Mandatory Return、Headers、优先级、DLX、TX |
| **Java** | `org.apache.rocketmq:rocketmq-client:4.9.8` | 紧凑 Remoting、Batch、SQL92 过滤、1s 延迟、顺序锁、2PC 事务提交与回滚 |
| **Java** | `org.apache.rocketmq:rocketmq-client-java:5.0.7` | 5.x gRPC Producer、FIFO `MessageGroup`、SimpleConsumer + Ack |
| **Python** | `pika` | Confirms、Fanout、200 KiB 多帧、Nack `redelivered`、TTL->DLX |
| **Python** | `paho-mqtt` (v5.0) | MQTT 5.0 CONNACK + Retained 保留消息立即投递 |
| **Python** | Management HTTP Client | `/api/definitions` 导入导出闭环 |
| **Node.js** | `amqplib` | Confirms、Topic、Headers、非破坏性 Stream 队列双消费者重放 |
| **Node.js** | `mqtt` (v5.0) | MQTT 5.0 发布/订阅闭环 |

本地一键复现全量四语言回归：

```bash
cargo build --release --bin rustmq
./scripts/run-compat-suite.sh go java python node
```

---

## 工程结构（13 个 Crate）

| Crate | 核心职责 |
| :--- | :--- |
| `crates/rustmq-common` | 公共错误类型、`ByteSize`、延迟解析、CRC32、纯 Rust `tokio-rustls` TLS/mTLS |
| `crates/rustmq-config` | 严格 TOML 配置（`deny_unknown_fields`）、环境变量覆盖、端口/TLS/集群校验 |
| `crates/rustmq-storage` | Group Commit `SegmentLog`、`FixedIndexLog`、40B 头 `HashIndexLog`、隔离 `RedbKvStore` |
| `crates/rustmq-raft` | 单机/Multi-Raft `ClusterNode`、持久化 WAL/快照、动态扩缩容、内部 TLS |
| `crates/rustmq-core-rmq` | RabbitMQ 路由、队列（Classic/Quorum/Stream）、TTL/DLX、JWT 鉴权、日志 GC |
| `crates/rustmq-proto-amqp` | AMQP 0-9-1 编解码与服务端、Management HTTP API、原生 Shovel/Federation |
| `crates/rustmq-proto-amqp10` | ISO/IEC 19464 AMQP 1.0 编解码与 5672 端口复用接入 |
| `crates/rustmq-proto-stream` | RabbitMQ Stream 二进制协议（`:5552`）、Osiris Chunk 与 Super Stream |
| `crates/rustmq-proto-mqtt` | MQTT 3.1 / 3.1.1 / 5.0 服务端与 `amq.topic` 桥接 |
| `crates/rustmq-proto-stomp` | STOMP 1.0 / 1.1 / 1.2 帧编解码与服务端 |
| `crates/rustmq-core-rocket` | RocketMQ 4.x/5.x 引擎：`MessageExt`、延迟/定时、2PC 事务、SQL92、FIFO Pop、LMQ、ACL |
| `crates/rustmq-proto-rocket` | 内嵌 NameServer、Remoting Broker/VIP、`mqadmin`、5.x gRPC Proxy |
| `crates/rustmq-server` | 单二进制运行时总控、集群桥接、背压看门狗、内嵌 Web 控制台、CLI |

---

## 兼容边界说明

RustMQ 聚焦于**客户端协议与管理接口的 100% 兼容**，并明确界定以下架构边界：

1. **不支持与原版 Erlang/Java 节点混部组集群**：集群内部采用统一 Rust Multi-Raft 共识，需全量使用 RustMQ 节点组网。
2. **不支持直接加载原版 `.ez` / `.jar` 插件包**：官方常用插件能力（延迟交换机、一致性哈希、Shovel、Federation、MQTT、STOMP、Stream、Management、JWT、ACL）均以原生 Rust 编译内置。
3. **不支持原地挂载原版磁盘数据目录**：存量 Erlang Mnesia 或 Java CommitLog 数据目录需通过协议迁移（如 Shovel/Federation 或消费重写）导入。

---

## 开发与验证

```bash
# 运行全部 13 个 crate 的 135 条单元与集成测试
cargo test --workspace

# 零警告静态检查（强制 unsafe_code = forbid）
cargo clippy --workspace --all-targets -- -D warnings

# 运行指定或全部多语言官方 SDK 实测套件
./scripts/run-compat-suite.sh go java python node
```

---

## 开源协议

本项目基于 [Apache License 2.0](LICENSE) 开源。
