"""Comprehensive AMQP 0-9-1 compatibility tests using the official `pika` SDK."""

from __future__ import annotations

import time
from typing import Any

import pika
import pika.exceptions
import pytest

from conftest import CompatConfig, open_amqp_connection, poll_basic_get, unique


def _pump_until(
    conn: pika.BlockingConnection,
    predicate,
    timeout: float = 3.0,
) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        conn.process_data_events(time_limit=0.05)
    return bool(predicate())


def test_direct_exchange_routing(amqp_conn: pika.BlockingConnection) -> None:
    ch = amqp_conn.channel()
    ex = unique("direct.ex")
    q_match = unique("direct.match")
    q_other = unique("direct.other")

    ch.exchange_declare(exchange=ex, exchange_type="direct", durable=True)
    ch.queue_declare(queue=q_match, durable=True)
    ch.queue_declare(queue=q_other, durable=True)
    ch.queue_bind(queue=q_match, exchange=ex, routing_key="orders.eu")
    ch.queue_bind(queue=q_other, exchange=ex, routing_key="orders.us")

    ch.basic_publish(exchange=ex, routing_key="orders.eu", body=b"eu-order-1")

    res = poll_basic_get(ch, q_match, auto_ack=True)
    assert res is not None, "expected message in matching direct queue"
    method, _, body = res
    assert body == b"eu-order-1"
    assert method.routing_key == "orders.eu"

    m_other, _, _ = ch.basic_get(queue=q_other, auto_ack=True)
    assert m_other is None, "non-matching direct queue must remain empty"


def test_fanout_exchange_broadcast(amqp_conn: pika.BlockingConnection) -> None:
    ch = amqp_conn.channel()
    ex = unique("fanout.ex")
    q1 = unique("fanout.q1")
    q2 = unique("fanout.q2")
    q3 = unique("fanout.q3")

    ch.exchange_declare(exchange=ex, exchange_type="fanout", durable=True)
    for q in (q1, q2, q3):
        ch.queue_declare(queue=q, durable=True)
        ch.queue_bind(queue=q, exchange=ex, routing_key="ignored")

    ch.basic_publish(exchange=ex, routing_key="anything.goes", body=b"broadcast-msg")

    for q in (q1, q2, q3):
        res = poll_basic_get(ch, q, auto_ack=True)
        assert res is not None, f"expected broadcast message in {q}"
        assert res[2] == b"broadcast-msg"


def test_topic_exchange_wildcards(amqp_conn: pika.BlockingConnection) -> None:
    ch = amqp_conn.channel()
    ex = unique("topic.ex")
    q_star = unique("topic.star")
    q_hash = unique("topic.hash")
    q_exact = unique("topic.exact")

    ch.exchange_declare(exchange=ex, exchange_type="topic", durable=True)
    for q, pattern in (
        (q_star, "logs.*.error"),
        (q_hash, "logs.#"),
        (q_exact, "logs.auth.error"),
    ):
        ch.queue_declare(queue=q, durable=True)
        ch.queue_bind(queue=q, exchange=ex, routing_key=pattern)

    ch.basic_publish(exchange=ex, routing_key="logs.auth.error", body=b"m1")
    ch.basic_publish(exchange=ex, routing_key="logs.pay.v2.error", body=b"m2")
    ch.basic_publish(exchange=ex, routing_key="logs", body=b"m3")
    ch.basic_publish(exchange=ex, routing_key="metrics.cpu", body=b"m4")

    def drain(q: str) -> list[bytes]:
        out: list[bytes] = []
        time.sleep(0.05)
        while True:
            m, _, b = ch.basic_get(queue=q, auto_ack=True)
            if m is None:
                break
            out.append(b)
        return out

    assert drain(q_star) == [b"m1"]
    assert drain(q_hash) == [b"m1", b"m2", b"m3"]
    assert drain(q_exact) == [b"m1"]


def test_headers_exchange_all_and_any(amqp_conn: pika.BlockingConnection) -> None:
    ch = amqp_conn.channel()
    ex = unique("headers.ex")
    q_all = unique("headers.all")
    q_any = unique("headers.any")

    ch.exchange_declare(exchange=ex, exchange_type="headers", durable=True)
    ch.queue_declare(queue=q_all, durable=True)
    ch.queue_declare(queue=q_any, durable=True)

    ch.queue_bind(
        queue=q_all,
        exchange=ex,
        routing_key="",
        arguments={"x-match": "all", "format": "pdf", "region": "eu"},
    )
    ch.queue_bind(
        queue=q_any,
        exchange=ex,
        routing_key="",
        arguments={"x-match": "any", "format": "pdf", "region": "us"},
    )

    # Matches both (format=pdf, region=eu)
    ch.basic_publish(
        exchange=ex,
        routing_key="",
        body=b"both",
        properties=pika.BasicProperties(headers={"format": "pdf", "region": "eu"}),
    )
    # Matches only q_any (region=us)
    ch.basic_publish(
        exchange=ex,
        routing_key="",
        body=b"only-any",
        properties=pika.BasicProperties(headers={"format": "csv", "region": "us"}),
    )
    # Matches neither
    ch.basic_publish(
        exchange=ex,
        routing_key="",
        body=b"none",
        properties=pika.BasicProperties(headers={"format": "csv", "region": "ap"}),
    )

    def drain(q: str) -> list[bytes]:
        out: list[bytes] = []
        time.sleep(0.05)
        while True:
            m, _, b = ch.basic_get(queue=q, auto_ack=True)
            if m is None:
                break
            out.append(b)
        return out

    assert drain(q_all) == [b"both"]
    assert drain(q_any) == [b"both", b"only-any"]


def test_large_multiframe_and_full_basic_properties(
    cfg: CompatConfig, amqp_conn: pika.BlockingConnection
) -> None:
    ch = amqp_conn.channel()
    q = unique("large.props")
    ch.queue_declare(queue=q, durable=True)

    # 200 KiB exceeds default frame_max (131072), forcing multi-frame content body assembly.
    large_payload = bytes((i % 251 for i in range(204800)))
    props = pika.BasicProperties(
        content_type="application/octet-stream",
        content_encoding="identity",
        delivery_mode=2,
        priority=7,
        correlation_id="corr-large-001",
        reply_to="reply.target",
        message_id="msg-large-001",
        timestamp=1700000000,
        type="compat.large",
        user_id=cfg.user,
        app_id="py-compat-suite",
        headers={
            "lang": "python",
            "count": 42,
            "flag": True,
            "tags": ["a", "b", 3],
            "nested": {"ok": True, "depth": {"level": 2}},
        },
    )

    ch.basic_publish(exchange="", routing_key=q, body=large_payload, properties=props)

    res = poll_basic_get(ch, q, auto_ack=True)
    assert res is not None
    _, rx_props, rx_body = res
    assert len(rx_body) == len(large_payload)
    assert rx_body == large_payload
    assert rx_props.content_type == "application/octet-stream"
    assert rx_props.content_encoding == "identity"
    assert rx_props.delivery_mode == 2
    assert rx_props.priority == 7
    assert rx_props.correlation_id == "corr-large-001"
    assert rx_props.reply_to == "reply.target"
    assert rx_props.message_id == "msg-large-001"
    assert rx_props.timestamp == 1700000000
    assert rx_props.type == "compat.large"
    assert rx_props.user_id == cfg.user
    assert rx_props.app_id == "py-compat-suite"
    assert rx_props.headers["lang"] == "python"
    assert rx_props.headers["count"] == 42
    assert rx_props.headers["flag"] is True
    assert rx_props.headers["tags"] == ["a", "b", 3]
    assert rx_props.headers["nested"] == {"ok": True, "depth": {"level": 2}}


def test_publisher_confirms_and_mandatory_return(amqp_conn: pika.BlockingConnection) -> None:
    ch = amqp_conn.channel()
    ch.confirm_delivery()

    ex_ok = unique("confirm.ok")
    q_ok = unique("confirm.q")
    ch.exchange_declare(exchange=ex_ok, exchange_type="direct", durable=True)
    ch.queue_declare(queue=q_ok, durable=True)
    ch.queue_bind(queue=q_ok, exchange=ex_ok, routing_key="routable")

    # Confirmed routable publish succeeds without exception.
    ch.basic_publish(exchange=ex_ok, routing_key="routable", body=b"confirmed-ok", mandatory=True)
    res = poll_basic_get(ch, q_ok, auto_ack=True)
    assert res is not None and res[2] == b"confirmed-ok"

    # Unroutable mandatory publish on confirm channel MUST trigger Basic.Return -> UnroutableError.
    ex_empty = unique("confirm.empty")
    ch.exchange_declare(exchange=ex_empty, exchange_type="direct", durable=True)
    with pytest.raises(pika.exceptions.UnroutableError) as exc_info:
        ch.basic_publish(
            exchange=ex_empty,
            routing_key="no-such-binding",
            body=b"returned-body",
            mandatory=True,
        )
    returned = exc_info.value.messages
    assert len(returned) == 1
    assert returned[0].body == b"returned-body"
    assert returned[0].method.routing_key == "no-such-binding"
    assert returned[0].method.exchange == ex_empty


def test_nack_requeue_multiple_and_recover(amqp_conn: pika.BlockingConnection) -> None:
    ch = amqp_conn.channel()
    q = unique("nack.recover")
    ch.queue_declare(queue=q, durable=True)

    # 1. Single basic_nack(requeue=True) sets redelivered=True.
    ch.basic_publish(exchange="", routing_key=q, body=b"single-nack")
    m1, _, b1 = ch.basic_get(queue=q, auto_ack=False)
    assert m1 is not None and b1 == b"single-nack" and m1.redelivered is False
    ch.basic_nack(delivery_tag=m1.delivery_tag, multiple=False, requeue=True)

    res2 = poll_basic_get(ch, q, auto_ack=False)
    assert res2 is not None
    m2, _, b2 = res2
    assert b2 == b"single-nack" and m2.redelivered is True
    ch.basic_ack(delivery_tag=m2.delivery_tag)

    # 2. basic_nack(multiple=True, requeue=True) requeues multiple unacked deliveries at once.
    ch.basic_publish(exchange="", routing_key=q, body=b"multi-1")
    ch.basic_publish(exchange="", routing_key=q, body=b"multi-2")
    ga, _, ba = ch.basic_get(queue=q, auto_ack=False)
    gb, _, bb = ch.basic_get(queue=q, auto_ack=False)
    assert ga is not None and gb is not None
    assert [ba, bb] == [b"multi-1", b"multi-2"]
    ch.basic_nack(delivery_tag=gb.delivery_tag, multiple=True, requeue=True)

    requeued: list[tuple[bool, bytes]] = []
    for _ in range(2):
        r = poll_basic_get(ch, q, auto_ack=False)
        assert r is not None
        requeued.append((r[0].redelivered, r[2]))
        ch.basic_ack(delivery_tag=r[0].delivery_tag)
    assert all(flag for flag, _ in requeued), f"expected redelivered=True for all: {requeued}"
    assert sorted(body for _, body in requeued) == [b"multi-1", b"multi-2"]

    # 3. basic_recover(requeue=True) redelivers unacked consumer deliveries with redelivered=True.
    q_rec = unique("recover.q")
    ch.queue_declare(queue=q_rec, durable=True)
    ch.basic_publish(exchange="", routing_key=q_rec, body=b"recover-me")

    deliveries: list[tuple[int, bool, bytes]] = []

    def on_msg(_ch, method, _props, body):
        deliveries.append((method.delivery_tag, method.redelivered, body))
        if len(deliveries) == 1:
            _ch.basic_recover(requeue=True)
        else:
            _ch.basic_ack(delivery_tag=method.delivery_tag)

    ctag = ch.basic_consume(queue=q_rec, on_message_callback=on_msg, auto_ack=False)
    try:
        assert _pump_until(amqp_conn, lambda: len(deliveries) >= 2, timeout=3.0)
    finally:
        ch.basic_cancel(ctag)

    assert deliveries[0][1] is False and deliveries[0][2] == b"recover-me"
    assert deliveries[1][1] is True and deliveries[1][2] == b"recover-me"


def test_reject_requeue_false_to_dlx_with_x_death(amqp_conn: pika.BlockingConnection) -> None:
    ch = amqp_conn.channel()
    dlx = unique("reject.dlx")
    dlq = unique("reject.dlq")
    src = unique("reject.src")

    ch.exchange_declare(exchange=dlx, exchange_type="direct", durable=True)
    ch.queue_declare(queue=dlq, durable=True)
    ch.queue_bind(queue=dlq, exchange=dlx, routing_key="dead-rk")
    ch.queue_declare(
        queue=src,
        durable=True,
        arguments={
            "x-dead-letter-exchange": dlx,
            "x-dead-letter-routing-key": "dead-rk",
        },
    )

    ch.basic_publish(exchange="", routing_key=src, body=b"reject-to-dlx")
    m, _, b = ch.basic_get(queue=src, auto_ack=False)
    assert m is not None and b == b"reject-to-dlx"
    ch.basic_reject(delivery_tag=m.delivery_tag, requeue=False)

    dl = poll_basic_get(ch, dlq, auto_ack=True, timeout=3.0)
    assert dl is not None, "rejected message must be routed to DLQ"
    _, dl_props, dl_body = dl
    assert dl_body == b"reject-to-dlx"
    assert dl_props.headers is not None and "x-death" in dl_props.headers
    x_death = dl_props.headers["x-death"]
    assert isinstance(x_death, list) and len(x_death) >= 1
    entry = x_death[0]
    assert entry["queue"] == src
    assert entry["reason"] == "rejected"
    assert entry["count"] >= 1


def test_queue_ttl_and_per_message_expiration_to_dlx(amqp_conn: pika.BlockingConnection) -> None:
    ch = amqp_conn.channel()
    dlx = unique("ttl.dlx")
    dlq_queue_ttl = unique("ttl.dlq.q")
    dlq_msg_ttl = unique("ttl.dlq.m")
    q_ttl = unique("ttl.src.q")
    q_msg = unique("ttl.src.m")

    ch.exchange_declare(exchange=dlx, exchange_type="direct", durable=True)
    ch.queue_declare(queue=dlq_queue_ttl, durable=True)
    ch.queue_declare(queue=dlq_msg_ttl, durable=True)
    ch.queue_bind(queue=dlq_queue_ttl, exchange=dlx, routing_key="expired-q")
    ch.queue_bind(queue=dlq_msg_ttl, exchange=dlx, routing_key="expired-m")

    # 1. Queue-level x-message-ttl -> DLX
    ch.queue_declare(
        queue=q_ttl,
        durable=True,
        arguments={
            "x-message-ttl": 150,
            "x-dead-letter-exchange": dlx,
            "x-dead-letter-routing-key": "expired-q",
        },
    )
    ch.basic_publish(exchange="", routing_key=q_ttl, body=b"queue-ttl-msg")

    # 2. Per-message expiration -> DLX (queue has no x-message-ttl)
    ch.queue_declare(
        queue=q_msg,
        durable=True,
        arguments={
            "x-dead-letter-exchange": dlx,
            "x-dead-letter-routing-key": "expired-m",
        },
    )
    ch.basic_publish(
        exchange="",
        routing_key=q_msg,
        body=b"per-msg-ttl",
        properties=pika.BasicProperties(expiration="150"),
    )

    res_q = poll_basic_get(ch, dlq_queue_ttl, auto_ack=True, timeout=3.0)
    assert res_q is not None and res_q[2] == b"queue-ttl-msg"
    assert res_q[1].headers["x-death"][0]["reason"] == "expired"

    res_m = poll_basic_get(ch, dlq_msg_ttl, auto_ack=True, timeout=3.0)
    assert res_m is not None and res_m[2] == b"per-msg-ttl"
    assert res_m[1].headers["x-death"][0]["reason"] == "expired"


def test_dlx_loop_guard(amqp_conn: pika.BlockingConnection) -> None:
    """Per RabbitMQ DLX spec, an automatic (TTL-only) dead-letter cycle drops the message."""
    ch = amqp_conn.channel()
    q1 = unique("dlxloop.q1")
    q2 = unique("dlxloop.q2")

    ch.queue_declare(
        queue=q1,
        durable=True,
        arguments={
            "x-message-ttl": 120,
            "x-dead-letter-exchange": "",
            "x-dead-letter-routing-key": q2,
        },
    )
    ch.queue_declare(
        queue=q2,
        durable=True,
        arguments={
            "x-message-ttl": 120,
            "x-dead-letter-exchange": "",
            "x-dead-letter-routing-key": q1,
        },
    )

    ch.basic_publish(exchange="", routing_key=q1, body=b"cycle-msg")

    # Wait longer than 2x TTL so q1 -> q2 -> (cycle detected, dropped instead of returning to q1).
    time.sleep(0.55)

    m1, _, _ = ch.basic_get(queue=q1, auto_ack=True)
    m2, _, _ = ch.basic_get(queue=q2, auto_ack=True)
    assert m1 is None and m2 is None, (
        f"DLX loop guard failed: message still circulating (q1={m1 is not None}, q2={m2 is not None})"
    )


def test_priority_queue_ordering(amqp_conn: pika.BlockingConnection) -> None:
    ch = amqp_conn.channel()
    q = unique("prio.q")
    ch.queue_declare(queue=q, durable=True, arguments={"x-max-priority": 10})

    for prio, label in ((1, b"p1"), (9, b"p9"), (5, b"p5"), (10, b"p10"), (3, b"p3")):
        ch.basic_publish(
            exchange="",
            routing_key=q,
            body=label,
            properties=pika.BasicProperties(priority=prio),
        )

    received: list[bytes] = []
    for _ in range(5):
        res = poll_basic_get(ch, q, auto_ack=True)
        assert res is not None
        received.append(res[2])

    assert received == [b"p10", b"p9", b"p5", b"p3", b"p1"]


def test_delayed_message_exchange(amqp_conn: pika.BlockingConnection) -> None:
    ch = amqp_conn.channel()
    ex = unique("delayed.ex")
    q = unique("delayed.q")

    ch.exchange_declare(
        exchange=ex,
        exchange_type="x-delayed-message",
        durable=True,
        arguments={"x-delayed-type": "direct"},
    )
    ch.queue_declare(queue=q, durable=True)
    ch.queue_bind(queue=q, exchange=ex, routing_key="tick")

    t0 = time.monotonic()
    ch.basic_publish(
        exchange=ex,
        routing_key="tick",
        body=b"delayed-250ms",
        properties=pika.BasicProperties(headers={"x-delay": 250}),
    )

    # Must NOT be immediately available before delay elapses.
    early, _, _ = ch.basic_get(queue=q, auto_ack=True)
    assert early is None, "delayed message arrived immediately before x-delay elapsed"

    res = poll_basic_get(ch, q, auto_ack=True, timeout=3.0)
    elapsed_ms = (time.monotonic() - t0) * 1000.0
    assert res is not None and res[2] == b"delayed-250ms"
    assert elapsed_ms >= 180.0, f"delayed message arrived too early ({elapsed_ms:.1f}ms)"


def test_consistent_hash_exchange(amqp_conn: pika.BlockingConnection) -> None:
    ch = amqp_conn.channel()
    ex = unique("chash.ex")
    q1 = unique("chash.q1")
    q2 = unique("chash.q2")

    ch.exchange_declare(exchange=ex, exchange_type="x-consistent-hash", durable=True)
    ch.queue_declare(queue=q1, durable=True)
    ch.queue_declare(queue=q2, durable=True)
    ch.queue_bind(queue=q1, exchange=ex, routing_key="10")
    ch.queue_bind(queue=q2, exchange=ex, routing_key="10")

    # Identical routing key MUST consistently land in the exact same queue.
    for i in range(6):
        ch.basic_publish(exchange=ex, routing_key="sticky-key-42", body=f"s{i}".encode())

    def drain(q: str) -> list[bytes]:
        out: list[bytes] = []
        while True:
            m, _, b = ch.basic_get(queue=q, auto_ack=True)
            if m is None:
                break
            out.append(b)
        return out

    time.sleep(0.05)
    c1, c2 = drain(q1), drain(q2)
    assert sorted([len(c1), len(c2)]) == [0, 6], f"same key split across queues: {len(c1)}, {len(c2)}"

    # Diverse keys distribute across both queues (every message routed to exactly one queue).
    for i in range(40):
        ch.basic_publish(exchange=ex, routing_key=f"entity-{i}", body=f"e{i}".encode())
    time.sleep(0.05)
    d1, d2 = drain(q1), drain(q2)
    assert len(d1) + len(d2) == 40
    assert len(d1) > 0 and len(d2) > 0, f"expected distribution across both queues: {len(d1)}, {len(d2)}"


def test_random_exchange(amqp_conn: pika.BlockingConnection) -> None:
    ch = amqp_conn.channel()
    ex = unique("random.ex")
    q1 = unique("random.q1")
    q2 = unique("random.q2")

    ch.exchange_declare(exchange=ex, exchange_type="x-random", durable=True)
    ch.queue_declare(queue=q1, durable=True)
    ch.queue_declare(queue=q2, durable=True)
    ch.queue_bind(queue=q1, exchange=ex, routing_key="")
    ch.queue_bind(queue=q2, exchange=ex, routing_key="")

    total = 30
    for i in range(total):
        ch.basic_publish(exchange=ex, routing_key="", body=f"r{i}".encode())

    time.sleep(0.05)
    counts = []
    for q in (q1, q2):
        n = 0
        while ch.basic_get(queue=q, auto_ack=True)[0] is not None:
            n += 1
        counts.append(n)

    assert sum(counts) == total, f"x-random must route each message to exactly 1 queue, got {counts}"
    assert counts[0] > 0 and counts[1] > 0, f"x-random did not spread across queues: {counts}"


def test_exchange_to_exchange_binding_and_alternate_exchange(
    amqp_conn: pika.BlockingConnection,
) -> None:
    ch = amqp_conn.channel()
    ae = unique("ae.ex")
    src = unique("e2e.src")
    dst = unique("e2e.dst")
    q_dst = unique("e2e.q")
    q_ae = unique("ae.q")

    ch.exchange_declare(exchange=ae, exchange_type="fanout", durable=True)
    ch.queue_declare(queue=q_ae, durable=True)
    ch.queue_bind(queue=q_ae, exchange=ae, routing_key="")

    ch.exchange_declare(
        exchange=src,
        exchange_type="direct",
        durable=True,
        arguments={"alternate-exchange": ae},
    )
    ch.exchange_declare(exchange=dst, exchange_type="direct", durable=True)
    ch.queue_declare(queue=q_dst, durable=True)
    ch.queue_bind(queue=q_dst, exchange=dst, routing_key="forwarded")
    ch.exchange_bind(destination=dst, source=src, routing_key="forwarded")

    # Routable via E2E binding
    ch.basic_publish(exchange=src, routing_key="forwarded", body=b"via-e2e")
    res_e2e = poll_basic_get(ch, q_dst, auto_ack=True)
    assert res_e2e is not None and res_e2e[2] == b"via-e2e"
    assert ch.basic_get(queue=q_ae, auto_ack=True)[0] is None

    # Unroutable on src -> falls back to alternate-exchange
    ch.basic_publish(exchange=src, routing_key="unmatched", body=b"via-ae")
    res_ae = poll_basic_get(ch, q_ae, auto_ack=True)
    assert res_ae is not None and res_ae[2] == b"via-ae"


def test_cc_and_bcc_headers_routing_and_stripping(amqp_conn: pika.BlockingConnection) -> None:
    ch = amqp_conn.channel()
    ex = unique("ccbcc.ex")
    q_primary = unique("ccbcc.primary")
    q_cc = unique("ccbcc.cc")
    q_bcc = unique("ccbcc.bcc")

    ch.exchange_declare(exchange=ex, exchange_type="direct", durable=True)
    for q, rk in ((q_primary, "primary"), (q_cc, "cc-target"), (q_bcc, "bcc-target")):
        ch.queue_declare(queue=q, durable=True)
        ch.queue_bind(queue=q, exchange=ex, routing_key=rk)

    ch.basic_publish(
        exchange=ex,
        routing_key="primary",
        body=b"cc-bcc-msg",
        properties=pika.BasicProperties(
            headers={"CC": ["cc-target"], "BCC": ["bcc-target"], "keep": "yes"}
        ),
    )

    for q in (q_primary, q_cc, q_bcc):
        res = poll_basic_get(ch, q, auto_ack=True)
        assert res is not None, f"expected message in {q}"
        _, props, body = res
        assert body == b"cc-bcc-msg"
        hdrs = props.headers or {}
        assert hdrs.get("keep") == "yes"
        assert hdrs.get("CC") == ["cc-target"], f"CC header must be preserved in {q}: {hdrs}"
        assert "BCC" not in hdrs, f"BCC header MUST be stripped before delivery in {q}: {hdrs}"


def test_local_transactions_commit_and_rollback(amqp_conn: pika.BlockingConnection) -> None:
    ch = amqp_conn.channel()
    q = unique("tx.q")
    ch.queue_declare(queue=q, durable=True)

    ch.tx_select()
    ch.basic_publish(exchange="", routing_key=q, body=b"rolled-back")
    ch.tx_rollback()
    assert ch.basic_get(queue=q, auto_ack=True)[0] is None

    ch.basic_publish(exchange="", routing_key=q, body=b"committed")
    ch.tx_commit()

    res = poll_basic_get(ch, q, auto_ack=False)
    assert res is not None and res[2] == b"committed"
    # Ack inside TX and rollback -> message must remain unacked / requeued when channel closes.
    ch.basic_ack(delivery_tag=res[0].delivery_tag)
    ch.tx_rollback()
    ch.close()

    ch2 = amqp_conn.channel()
    res2 = poll_basic_get(ch2, q, auto_ack=True)
    assert res2 is not None and res2[2] == b"committed"


def test_quorum_queue_delivery_limit_to_dlx(amqp_conn: pika.BlockingConnection) -> None:
    ch = amqp_conn.channel()
    dlx = unique("quorum.dlx")
    dlq = unique("quorum.dlq")
    qq = unique("quorum.q")

    ch.exchange_declare(exchange=dlx, exchange_type="direct", durable=True)
    ch.queue_declare(queue=dlq, durable=True)
    ch.queue_bind(queue=dlq, exchange=dlx, routing_key="poison")
    ch.queue_declare(
        queue=qq,
        durable=True,
        arguments={
            "x-queue-type": "quorum",
            "x-delivery-limit": 2,
            "x-dead-letter-exchange": dlx,
            "x-dead-letter-routing-key": "poison",
        },
    )

    ch.basic_publish(exchange="", routing_key=qq, body=b"poison-pill")

    attempts = 0
    seen_delivery_counts: list[Any] = []
    for _ in range(5):
        res = poll_basic_get(ch, qq, auto_ack=False, timeout=0.35)
        if res is None:
            break
        method, props, body = res
        assert body == b"poison-pill"
        attempts += 1
        seen_delivery_counts.append((props.headers or {}).get("x-delivery-count"))
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

    assert 2 <= attempts <= 3, f"expected 2-3 delivery attempts for x-delivery-limit=2, got {attempts}"
    assert any(c is not None and c >= 1 for c in seen_delivery_counts), (
        f"expected x-delivery-count header on redelivery, got {seen_delivery_counts}"
    )

    dl = poll_basic_get(ch, dlq, auto_ack=True, timeout=3.0)
    assert dl is not None and dl[2] == b"poison-pill", "poison message must reach DLQ after delivery limit"


def test_stream_queue_amqp_non_destructive_replay(cfg: CompatConfig) -> None:
    stream_q = unique("amqp.stream")

    pub_conn = open_amqp_connection(cfg)
    try:
        pub_ch = pub_conn.channel()
        pub_ch.queue_declare(
            queue=stream_q,
            durable=True,
            arguments={"x-queue-type": "stream"},
        )
        for i in range(3):
            pub_ch.basic_publish(exchange="", routing_key=stream_q, body=f"evt-{i}".encode())
    finally:
        pub_conn.close()

    def consume_all_from_first() -> list[bytes]:
        conn = open_amqp_connection(cfg)
        got: list[bytes] = []
        try:
            ch = conn.channel()
            ch.basic_qos(prefetch_count=10)

            def on_msg(_ch, method, _props, body):
                got.append(body)
                _ch.basic_ack(delivery_tag=method.delivery_tag)

            ctag = ch.basic_consume(
                queue=stream_q,
                on_message_callback=on_msg,
                auto_ack=False,
                arguments={"x-stream-offset": "first"},
            )
            assert _pump_until(conn, lambda: len(got) >= 3, timeout=3.0), f"only got {got}"
            ch.basic_cancel(ctag)
        finally:
            conn.close()
        return got

    first_pass = consume_all_from_first()
    second_pass = consume_all_from_first()
    assert first_pass == [b"evt-0", b"evt-1", b"evt-2"]
    assert second_pass == [b"evt-0", b"evt-1", b"evt-2"]


def test_single_active_consumer_failover(cfg: CompatConfig) -> None:
    q = unique("sac.q")
    conn_a = open_amqp_connection(cfg)
    conn_b = open_amqp_connection(cfg)
    conn_pub = open_amqp_connection(cfg)
    try:
        ch_a = conn_a.channel()
        ch_b = conn_b.channel()
        ch_pub = conn_pub.channel()

        ch_a.queue_declare(queue=q, durable=True, arguments={"x-single-active-consumer": True})

        got_a: list[bytes] = []
        got_b: list[bytes] = []

        ctag_a = ch_a.basic_consume(
            queue=q,
            on_message_callback=lambda c, m, p, b: (got_a.append(b), c.basic_ack(m.delivery_tag)),
            auto_ack=False,
        )
        # Ensure consumer A is registered first before consumer B subscribes.
        conn_a.process_data_events(time_limit=0.05)

        ctag_b = ch_b.basic_consume(
            queue=q,
            on_message_callback=lambda c, m, p, b: (got_b.append(b), c.basic_ack(m.delivery_tag)),
            auto_ack=False,
        )
        conn_b.process_data_events(time_limit=0.05)

        for i in range(3):
            ch_pub.basic_publish(exchange="", routing_key=q, body=f"batch1-{i}".encode())

        assert _pump_until(conn_a, lambda: len(got_a) == 3, timeout=3.0)
        conn_b.process_data_events(time_limit=0.15)
        assert got_a == [b"batch1-0", b"batch1-1", b"batch1-2"]
        assert got_b == [], f"inactive SAC consumer B should not receive messages: {got_b}"

        # Cancel active consumer A -> consumer B must automatically become active!
        ch_a.basic_cancel(ctag_a)
        conn_a.close()

        for i in range(2):
            ch_pub.basic_publish(exchange="", routing_key=q, body=f"batch2-{i}".encode())

        assert _pump_until(conn_b, lambda: len(got_b) == 2, timeout=3.0)
        assert got_b == [b"batch2-0", b"batch2-1"]
        ch_b.basic_cancel(ctag_b)
    finally:
        for c in (conn_a, conn_b, conn_pub):
            if c.is_open:
                c.close()


def test_qos_prefetch_backpressure(cfg: CompatConfig) -> None:
    q = unique("qos.q")
    conn = open_amqp_connection(cfg)
    try:
        ch = conn.channel()
        ch.queue_declare(queue=q, durable=True)
        for i in range(3):
            ch.basic_publish(exchange="", routing_key=q, body=f"item-{i}".encode())

        ch.basic_qos(prefetch_count=1)
        received: list[tuple[int, bytes]] = []
        ctag = ch.basic_consume(
            queue=q,
            on_message_callback=lambda _c, m, _p, b: received.append((m.delivery_tag, b)),
            auto_ack=False,
        )
        try:
            assert _pump_until(conn, lambda: len(received) >= 1, timeout=2.0)
            # Pump additional window: prefetch_count=1 MUST hold back messages 2 and 3.
            conn.process_data_events(time_limit=0.25)
            assert len(received) == 1, f"prefetch=1 violated: got {len(received)} unacked deliveries"

            # Ack 1st -> 2nd arrives, 3rd still held back.
            ch.basic_ack(delivery_tag=received[0][0])
            assert _pump_until(conn, lambda: len(received) >= 2, timeout=2.0)
            conn.process_data_events(time_limit=0.2)
            assert len(received) == 2, f"prefetch=1 violated after 1st ack: got {len(received)}"

            # Ack 2nd -> 3rd arrives.
            ch.basic_ack(delivery_tag=received[1][0])
            assert _pump_until(conn, lambda: len(received) >= 3, timeout=2.0)
            ch.basic_ack(delivery_tag=received[2][0])
            assert [b for _, b in received] == [b"item-0", b"item-1", b"item-2"]
        finally:
            ch.basic_cancel(ctag)
    finally:
        if conn.is_open:
            conn.close()


def test_max_length_drop_head_and_reject_publish(amqp_conn: pika.BlockingConnection) -> None:
    ch = amqp_conn.channel()
    ch.confirm_delivery()

    # 1. drop-head overflow
    q_drop = unique("maxlen.drop")
    ch.queue_declare(
        queue=q_drop,
        durable=True,
        arguments={"x-max-length": 2, "x-overflow": "drop-head"},
    )
    for b in (b"d1", b"d2", b"d3"):
        ch.basic_publish(exchange="", routing_key=q_drop, body=b)

    got_drop: list[bytes] = []
    while True:
        m, _, b = ch.basic_get(queue=q_drop, auto_ack=True)
        if m is None:
            break
        got_drop.append(b)
    assert got_drop == [b"d2", b"d3"]

    # 2. reject-publish overflow must NACK the 3rd publish on confirm channel!
    q_rej = unique("maxlen.reject")
    ch.queue_declare(
        queue=q_rej,
        durable=True,
        arguments={"x-max-length": 2, "x-overflow": "reject-publish"},
    )
    ch.basic_publish(exchange="", routing_key=q_rej, body=b"r1")
    ch.basic_publish(exchange="", routing_key=q_rej, body=b"r2")
    with pytest.raises(pika.exceptions.NackError):
        ch.basic_publish(exchange="", routing_key=q_rej, body=b"r3")

    got_rej: list[bytes] = []
    while True:
        m, _, b = ch.basic_get(queue=q_rej, auto_ack=True)
        if m is None:
            break
        got_rej.append(b)
    assert got_rej == [b"r1", b"r2"]


def test_direct_reply_to_rpc(cfg: CompatConfig) -> None:
    rpc_q = unique("rpc.srv")
    corr_id = unique("rpc.corr")

    cli_conn = open_amqp_connection(cfg)
    srv_conn = open_amqp_connection(cfg)
    try:
        cli_ch = cli_conn.channel()
        srv_ch = srv_conn.channel()
        srv_ch.queue_declare(queue=rpc_q, durable=True)

        replies: list[tuple[str | None, bytes]] = []
        cli_ch.basic_consume(
            queue="amq.rabbitmq.reply-to",
            on_message_callback=lambda _c, _m, props, body: replies.append(
                (props.correlation_id, body)
            ),
            auto_ack=True,
        )

        cli_ch.basic_publish(
            exchange="",
            routing_key=rpc_q,
            body=b"ping:41",
            properties=pika.BasicProperties(
                reply_to="amq.rabbitmq.reply-to",
                correlation_id=corr_id,
            ),
        )

        req = poll_basic_get(srv_ch, rpc_q, auto_ack=True, timeout=3.0)
        assert req is not None
        _, req_props, req_body = req
        assert req_body == b"ping:41"
        assert req_props.correlation_id == corr_id
        assert req_props.reply_to is not None and req_props.reply_to.startswith(
            "amq.rabbitmq.reply-to."
        ), f"unexpected generated reply_to: {req_props.reply_to!r}"

        srv_ch.basic_publish(
            exchange="",
            routing_key=req_props.reply_to,
            body=b"pong:42",
            properties=pika.BasicProperties(correlation_id=req_props.correlation_id),
        )

        assert _pump_until(cli_conn, lambda: len(replies) == 1, timeout=3.0)
        assert replies[0] == (corr_id, b"pong:42")
    finally:
        for c in (cli_conn, srv_conn):
            if c.is_open:
                c.close()


def test_protocol_errors_and_lifecycle_ops(cfg: CompatConfig) -> None:
    # 1. Wrong password must be rejected during handshake.
    with pytest.raises((pika.exceptions.ProbableAuthenticationError, pika.exceptions.AMQPConnectionError)):
        open_amqp_connection(cfg, user=cfg.user, password="wrong-password-xyz")

    conn1 = open_amqp_connection(cfg)
    conn2 = open_amqp_connection(cfg)
    try:
        # 2. Passive declare nonexistent queue -> 404 NOT_FOUND.
        ch_404 = conn1.channel()
        with pytest.raises(pika.exceptions.ChannelClosedByBroker) as exc_404:
            ch_404.queue_declare(queue=unique("missing.q"), passive=True)
        assert exc_404.value.reply_code == 404

        # 3. Redeclare existing queue with mismatched durability -> 406 PRECONDITION_FAILED.
        q_conflict = unique("conflict.q")
        ch_ok = conn1.channel()
        ch_ok.queue_declare(queue=q_conflict, durable=True)
        ch_406 = conn1.channel()
        with pytest.raises(pika.exceptions.ChannelClosedByBroker) as exc_406:
            ch_406.queue_declare(queue=q_conflict, durable=False)
        assert exc_406.value.reply_code == 406

        # 4. Exclusive queue accessed from another connection -> 405 RESOURCE_LOCKED.
        q_excl = unique("excl.q")
        ch_ok.queue_declare(queue=q_excl, exclusive=True)
        ch_405 = conn2.channel()
        with pytest.raises(pika.exceptions.ChannelClosedByBroker) as exc_405:
            ch_405.queue_declare(queue=q_excl, passive=True)
        assert exc_405.value.reply_code == 405

        # 5. queue_purge, queue_delete, exchange_delete.
        q_life = unique("life.q")
        ex_life = unique("life.ex")
        ch_ok.exchange_declare(exchange=ex_life, exchange_type="direct", durable=True)
        ch_ok.queue_declare(queue=q_life, durable=True)
        ch_ok.queue_bind(queue=q_life, exchange=ex_life, routing_key="k")
        for i in range(3):
            ch_ok.basic_publish(exchange=ex_life, routing_key="k", body=f"m{i}".encode())

        purge_ok = ch_ok.queue_purge(queue=q_life)
        assert purge_ok.method.message_count == 3
        assert ch_ok.basic_get(queue=q_life, auto_ack=True)[0] is None

        ch_ok.queue_delete(queue=q_life)
        ch_chk_q = conn1.channel()
        with pytest.raises(pika.exceptions.ChannelClosedByBroker) as exc_qdel:
            ch_chk_q.queue_declare(queue=q_life, passive=True)
        assert exc_qdel.value.reply_code == 404

        ch_ok.exchange_delete(exchange=ex_life)
        ch_chk_ex = conn1.channel()
        with pytest.raises(pika.exceptions.ChannelClosedByBroker) as exc_exdel:
            ch_chk_ex.exchange_declare(exchange=ex_life, passive=True)
        assert exc_exdel.value.reply_code == 404
    finally:
        for c in (conn1, conn2):
            if c.is_open:
                c.close()
