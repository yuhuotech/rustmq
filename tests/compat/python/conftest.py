"""Shared configuration, fixtures, and protocol helpers for RustMQ Python compatibility tests."""

from __future__ import annotations

import base64
import json
import os
import time
import urllib.error
import urllib.request
import uuid
from dataclasses import dataclass
from typing import Any, Callable, TypeVar

import pika
import pytest

T = TypeVar("T")


def env_or(key: str, fallback: str) -> str:
    return os.environ.get(key) or fallback


def env_int_or(key: str, fallback: int) -> int:
    val = os.environ.get(key)
    return int(val) if val else fallback


@dataclass(frozen=True)
class CompatConfig:
    host: str
    amqp_port: int
    stream_port: int
    mqtt_port: int
    stomp_port: int
    mgmt_port: int
    mgmt_addr: str
    user: str
    password: str
    vhost: str


def load_config() -> CompatConfig:
    host = env_or("RUSTMQ_HOST", "127.0.0.1")
    amqp_port = env_int_or("RUSTMQ_AMQP_PORT", 25672)
    stream_port = env_int_or("RUSTMQ_STREAM_PORT", 25552)
    mqtt_port = env_int_or("RUSTMQ_MQTT_PORT", 21883)
    stomp_port = env_int_or("RUSTMQ_STOMP_PORT", 26161)
    mgmt_port = env_int_or("RUSTMQ_MGMT_PORT", 25673)
    mgmt_addr = env_or("RUSTMQ_MGMT_ADDR", f"{host}:{mgmt_port}")
    return CompatConfig(
        host=host,
        amqp_port=amqp_port,
        stream_port=stream_port,
        mqtt_port=mqtt_port,
        stomp_port=stomp_port,
        mgmt_port=mgmt_port,
        mgmt_addr=mgmt_addr,
        user=env_or("RUSTMQ_USER", "guest"),
        password=env_or("RUSTMQ_PASS", "guest"),
        vhost=env_or("RUSTMQ_VHOST", "/"),
    )


def unique(prefix: str) -> str:
    """Return a globally unique resource name to prevent cross-test collisions."""
    return f"py.{prefix}.{uuid.uuid4().hex[:8]}"


def open_amqp_connection(
    cfg: CompatConfig,
    *,
    user: str | None = None,
    password: str | None = None,
    vhost: str | None = None,
    heartbeat: int = 30,
) -> pika.BlockingConnection:
    creds = pika.PlainCredentials(
        user if user is not None else cfg.user,
        password if password is not None else cfg.password,
    )
    params = pika.ConnectionParameters(
        host=cfg.host,
        port=cfg.amqp_port,
        virtual_host=vhost if vhost is not None else cfg.vhost,
        credentials=creds,
        heartbeat=heartbeat,
        socket_timeout=5,
        blocked_connection_timeout=5,
    )
    return pika.BlockingConnection(params)


def poll_basic_get(
    ch: pika.adapters.blocking_connection.BlockingChannel,
    queue_name: str,
    *,
    auto_ack: bool = True,
    timeout: float = 3.0,
    interval: float = 0.03,
) -> tuple[Any, Any, bytes] | None:
    """Poll basic_get until a message arrives or timeout expires."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        method, props, body = ch.basic_get(queue=queue_name, auto_ack=auto_ack)
        if method is not None:
            return method, props, body
        time.sleep(interval)
    return None


def wait_until(predicate: Callable[[], T], timeout: float = 3.0, interval: float = 0.03) -> T:
    """Poll predicate until it returns a truthy value or timeout expires."""
    deadline = time.monotonic() + timeout
    last: Any = None
    while time.monotonic() < deadline:
        last = predicate()
        if last:
            return last
        time.sleep(interval)
    return last


def mgmt_request(
    cfg: CompatConfig,
    method: str,
    path: str,
    *,
    body: Any = None,
    user: str | None = None,
    password: str | None = None,
    auth: bool = True,
    timeout: float = 5.0,
) -> tuple[int, Any]:
    """Perform an HTTP request against the RabbitMQ Management API.

    Returns (status_code, parsed_json_or_text). Never swallows HTTP errors silently:
    HTTPError status codes are returned directly for explicit status assertions.
    """
    headers: dict[str, str] = {}
    if auth:
        u = user if user is not None else cfg.user
        p = password if password is not None else cfg.password
        token = base64.b64encode(f"{u}:{p}".encode("utf-8")).decode("ascii")
        headers["Authorization"] = f"Basic {token}"

    data: bytes | None = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"

    req = urllib.request.Request(
        f"http://{cfg.mgmt_addr}{path}",
        data=data,
        method=method,
        headers=headers,
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            if not raw:
                return resp.status, None
            try:
                return resp.status, json.loads(raw)
            except json.JSONDecodeError:
                return resp.status, raw
    except urllib.error.HTTPError as err:
        raw = err.read().decode("utf-8", errors="replace")
        try:
            parsed: Any = json.loads(raw) if raw else None
        except json.JSONDecodeError:
            parsed = raw
        return err.code, parsed


@pytest.fixture(scope="session")
def cfg() -> CompatConfig:
    return load_config()


@pytest.fixture()
def amqp_conn(cfg: CompatConfig):
    conn = open_amqp_connection(cfg)
    try:
        yield conn
    finally:
        if conn.is_open:
            conn.close()
