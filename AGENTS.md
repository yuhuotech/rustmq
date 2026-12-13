# RustMQ Project Engineering & Testing Standards

This document defines the mandatory engineering, unit-test coverage, and protocol compatibility rules for all existing and future work in `rustmq`.

## 1. Unit Test Coverage Floor (>= 85%)

- **Hard minimum**: Both workspace-wide line coverage and every individual crate's line coverage MUST be **>= 85%** (measured via `cargo llvm-cov`, excluding pure test directories `tests/` and `build.rs`).
- **Standard verification command**:
  ```bash
  cargo llvm-cov --workspace --summary-only --ignore-filename-regex '(^|/)tests/|build\.rs$' --fail-under-lines 85
  ```
- **No synthetic inflation**: Never dilute the denominator with dummy code, dead wrappers, or meaningless assertions. Every test must assert real observable behavior, error conditions, boundary cases, or wire/protocol invariants.
- **Synchronous test coverage**: Every new feature, protocol command, bug fix, or refactor MUST include unit/integration tests covering normal paths, edge cases, and failure branches in the same change.

## 2. Protocol Compatibility First (Never Bend Core Logic to Pass Tests)

- **Ultimate goal**: RustMQ aims for **100% client-protocol compatibility** with both **RabbitMQ** (AMQP 0-9-1, AMQP 1.0, Stream, MQTT 3.1/3.1.1/5.0, STOMP 1.0/1.1/1.2, Management HTTP API) and **Apache RocketMQ** (4.x NameServer/Broker Remoting JSON & compact binary, VIP channel, 5.x gRPC Proxy).
- **Root-cause rule**: NEVER alter, weaken, or special-case core broker/protocol logic merely to satisfy a test case.
  - If a test conflicts with official RabbitMQ / RocketMQ protocol specifications or unmodified official SDK behavior, **fix the test**.
  - If RustMQ's implementation violates the protocol specification or fails an unmodified official SDK, **fix the implementation** at the root cause and add regression unit tests.
- **No fake fallbacks**: Do not introduce mocked success branches, silent defaults, swallowed errors, or relaxed assertions to make tests pass.

## 3. Multi-Language Real Client Verification

- All supported protocols must be verified end-to-end against a real running `rustmq` binary using unmodified official or mainstream client SDKs across 7 languages:
  - **Go** (`tests/compat/go`)
  - **Java** (`tests/compat/java`)
  - **Python** (`tests/compat/python`)
  - **Node.js** (`tests/compat/node`)
  - **Rust** (`tests/compat/rust`)
  - **C / C++** (`tests/compat/cpp`)
  - **PHP** (`tests/compat/php`)
- Unified runner: `./scripts/run-compat-suite.sh` (supports running all 7 suites or a selected subset).

## 4. Static Quality Gate

- Workspace must stay strictly `unsafe_code = "forbid"` (enforced in `Cargo.toml`).
- `cargo clippy --workspace --all-targets -- -D warnings` must pass with zero warnings.
