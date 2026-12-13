"""Comprehensive STOMP 1.1 & 1.2 compatibility tests using official `stomp.py`."""

from __future__ import annotations

import queue
import time
from typing import Any

import stomp
import stomp.exception

from conftest import CompatConfig, open_amqp_connection, poll_basic_get, unique


class RecordingListener(stomp.ConnectionListener):
    def __init__(self) -> None:
        self.messages: queue.Queue[tuple[dict[str, str], str]] = queue.Queue()
        self.receipts: queue.Queue[str] = queue.Queue()
        self.errors: queue.Queue[tuple[dict[str, str], str]] = queue.Queue()
        self.connected_headers: dict[str, str] | None = None

    def on_connected(self, frame) -> None:
        self.connected_headers = dict(frame.headers)

    def on_message(self, frame) -> None:
        self.messages.put((dict(frame.headers), frame.body))

    def on_receipt(self, frame) -> None:
        self.receipts.put(frame.headers.get("receipt-id", ""))

    def on_error(self, frame) -> None:
        self.errors.put((dict(frame.headers), frame.body))


def _connect_stomp(
    cfg: CompatConfig,
    *,
    version: str = "1.2",
    user: str | None = None,
    password: str | None = None,
    wait: bool = True,
) -> tuple[Any, RecordingListener]:
    cls = stomp.Connection11 if version == "1.1" else stomp.Connection12
    conn = cls([(cfg.host, cfg.stomp_port)], vhost=cfg.vhost)
    listener = RecordingListener()
    conn.set_listener("compat", listener)
    conn.connect(
        user if user is not None else cfg.user,
        password if password is not None else cfg.password,
        wait=wait,
    )
    return conn, listener


def _safe_disconnect(conn: Any) -> None:
    try:
        if conn.is_connected():
            conn.disconnect()
    except Exception:
        pass


def test_stomp_queue_ack_modes_auto_client_and_client_individual(cfg: CompatConfig) -> None:
    # 1. ack="auto": messages are auto-acknowledged on delivery.
    q_auto = unique("stomp.auto")
    c1, l1 = _connect_stomp(cfg)
    try:
        c1.subscribe(destination=f"/queue/{q_auto}", id="sub-auto", ack="auto", headers={"receipt": "r-auto"})
        assert l1.receipts.get(timeout=5.0) == "r-auto"
        c1.send(destination=f"/queue/{q_auto}", body="auto-msg")
        _, body = l1.messages.get(timeout=5.0)
        assert body == "auto-msg"
    finally:
        _safe_disconnect(c1)

    # Verify queue is now empty after auto ack.
    c1_chk, l1_chk = _connect_stomp(cfg)
    try:
        c1_chk.subscribe(destination=f"/queue/{q_auto}", id="sub-chk", ack="auto", headers={"receipt": "r-chk"})
        assert l1_chk.receipts.get(timeout=5.0) == "r-chk"
        try:
            extra = l1_chk.messages.get(timeout=0.3)
            raise AssertionError(f"auto-acked message redelivered: {extra!r}")
        except queue.Empty:
            pass
    finally:
        _safe_disconnect(c1_chk)

    # 2. ack="client" (cumulative): ACKing the 2nd message acknowledges BOTH 1st and 2nd.
    q_cum = unique("stomp.client")
    c2, l2 = _connect_stomp(cfg)
    try:
        c2.subscribe(destination=f"/queue/{q_cum}", id="sub-cum", ack="client", headers={"receipt": "r-cum"})
        assert l2.receipts.get(timeout=5.0) == "r-cum"
        c2.send(destination=f"/queue/{q_cum}", body="cum-1")
        c2.send(destination=f"/queue/{q_cum}", body="cum-2")
        h1, b1 = l2.messages.get(timeout=5.0)
        h2, b2 = l2.messages.get(timeout=5.0)
        assert [b1, b2] == ["cum-1", "cum-2"]
        # Only ACK the 2nd message — cumulative mode must ack both!
        c2.ack(id=h2["ack"], receipt="r-ack-cum")
        assert l2.receipts.get(timeout=5.0) == "r-ack-cum"
    finally:
        _safe_disconnect(c2)

    c2_chk, l2_chk = _connect_stomp(cfg)
    try:
        c2_chk.subscribe(destination=f"/queue/{q_cum}", id="sub-cum2", ack="auto", headers={"receipt": "r-cum2"})
        assert l2_chk.receipts.get(timeout=5.0) == "r-cum2"
        try:
            extra = l2_chk.messages.get(timeout=0.35)
            raise AssertionError(f"cumulative client ACK failed to ack earlier msg: {extra!r}")
        except queue.Empty:
            pass
    finally:
        _safe_disconnect(c2_chk)

    # 3. ack="client-individual": ACKing only the 2nd leaves the 1st unacked -> requeued on disconnect.
    q_ind = unique("stomp.indiv")
    c3, l3 = _connect_stomp(cfg)
    try:
        c3.subscribe(
            destination=f"/queue/{q_ind}",
            id="sub-ind",
            ack="client-individual",
            headers={"receipt": "r-ind"},
        )
        assert l3.receipts.get(timeout=5.0) == "r-ind"
        c3.send(destination=f"/queue/{q_ind}", body="ind-1")
        c3.send(destination=f"/queue/{q_ind}", body="ind-2")
        _, b1 = l3.messages.get(timeout=5.0)
        h2, b2 = l3.messages.get(timeout=5.0)
        assert [b1, b2] == ["ind-1", "ind-2"]
        # ACK only ind-2, leaving ind-1 unacked.
        c3.ack(id=h2["ack"], receipt="r-ack-ind")
        assert l3.receipts.get(timeout=5.0) == "r-ack-ind"
    finally:
        _safe_disconnect(c3)

    c3_chk, l3_chk = _connect_stomp(cfg)
    try:
        c3_chk.subscribe(
            destination=f"/queue/{q_ind}",
            id="sub-ind2",
            ack="client-individual",
            headers={"receipt": "r-ind2"},
        )
        assert l3_chk.receipts.get(timeout=5.0) == "r-ind2"
        h_re, b_re = l3_chk.messages.get(timeout=5.0)
        assert b_re == "ind-1", f"expected unacked ind-1 to be redelivered, got {b_re!r}"
        c3_chk.ack(id=h_re["ack"])
    finally:
        _safe_disconnect(c3_chk)


def test_stomp11_protocol_compat(cfg: CompatConfig) -> None:
    q = unique("stomp11.q")
    conn, listener = _connect_stomp(cfg, version="1.1")
    try:
        assert listener.connected_headers is not None
        assert listener.connected_headers.get("version") == "1.1"

        conn.subscribe(
            destination=f"/queue/{q}",
            id="sub-11",
            ack="client-individual",
            headers={"receipt": "r11-sub"},
        )
        assert listener.receipts.get(timeout=5.0) == "r11-sub"

        conn.send(destination=f"/queue/{q}", body="hello-stomp-1.1", headers={"receipt": "r11-send"})
        assert listener.receipts.get(timeout=5.0) == "r11-send"

        headers, body = listener.messages.get(timeout=5.0)
        assert body == "hello-stomp-1.1"
        # STOMP 1.1 ACK uses (message-id, subscription).
        conn.ack(id=headers["message-id"], subscription=headers["subscription"], receipt="r11-ack")
        assert listener.receipts.get(timeout=5.0) == "r11-ack"
    finally:
        _safe_disconnect(conn)


def test_stomp_topic_fanout_exchange_and_amq_queue(cfg: CompatConfig) -> None:
    # 1. /topic/ fanout to two subscribers
    topic = unique("stomp.topic")
    c_sub1, l1 = _connect_stomp(cfg)
    c_sub2, l2 = _connect_stomp(cfg)
    c_pub, _ = _connect_stomp(cfg)
    try:
        c_sub1.subscribe(destination=f"/topic/{topic}", id="t1", ack="auto", headers={"receipt": "rt1"})
        c_sub2.subscribe(destination=f"/topic/{topic}", id="t2", ack="auto", headers={"receipt": "rt2"})
        assert l1.receipts.get(timeout=5.0) == "rt1"
        assert l2.receipts.get(timeout=5.0) == "rt2"

        c_pub.send(destination=f"/topic/{topic}", body="topic-broadcast")
        assert l1.messages.get(timeout=5.0)[1] == "topic-broadcast"
        assert l2.messages.get(timeout=5.0)[1] == "topic-broadcast"
    finally:
        for c in (c_sub1, c_sub2, c_pub):
            _safe_disconnect(c)

    # 2. /exchange/<ex>/<rk> routing & /amq/queue/<q> existing AMQP queue
    ex = unique("stomp.ex")
    q_bound = unique("stomp.ex.q")
    q_existing = unique("stomp.amq.q")

    amqp_conn = open_amqp_connection(cfg)
    c_stomp, l_stomp = _connect_stomp(cfg)
    try:
        ch = amqp_conn.channel()
        ch.exchange_declare(exchange=ex, exchange_type="direct", durable=True)
        ch.queue_declare(queue=q_bound, durable=True)
        ch.queue_bind(queue=q_bound, exchange=ex, routing_key="orders.new")
        ch.queue_declare(queue=q_existing, durable=True)

        # STOMP SEND -> /exchange/<ex>/<rk> -> AMQP queue
        c_stomp.send(
            destination=f"/exchange/{ex}/orders.new",
            body="via-stomp-exchange",
            headers={"receipt": "rex-send"},
        )
        assert l_stomp.receipts.get(timeout=5.0) == "rex-send"
        res_ex = poll_basic_get(ch, q_bound, auto_ack=True, timeout=3.0)
        assert res_ex is not None and res_ex[2] == b"via-stomp-exchange"

        # STOMP SUBSCRIBE + SEND on /amq/queue/<existing>
        c_stomp.subscribe(
            destination=f"/amq/queue/{q_existing}",
            id="sub-amq",
            ack="auto",
            headers={"receipt": "ramq-sub"},
        )
        assert l_stomp.receipts.get(timeout=5.0) == "ramq-sub"
        c_stomp.send(destination=f"/amq/queue/{q_existing}", body="via-amq-queue")
        _, body = l_stomp.messages.get(timeout=5.0)
        assert body == "via-amq-queue"
    finally:
        _safe_disconnect(c_stomp)
        if amqp_conn.is_open:
            amqp_conn.close()


def test_stomp_transactions_commit_and_abort(cfg: CompatConfig) -> None:
    q = unique("stomp.tx")
    conn, listener = _connect_stomp(cfg)
    try:
        conn.subscribe(destination=f"/queue/{q}", id="sub-tx", ack="client-individual", headers={"receipt": "r-sub"})
        assert listener.receipts.get(timeout=5.0) == "r-sub"

        tx_abort = conn.begin()
        conn.send(destination=f"/queue/{q}", body="tx-aborted", transaction=tx_abort)
        conn.abort(tx_abort)

        tx_commit = conn.begin()
        conn.send(destination=f"/queue/{q}", body="tx-committed", transaction=tx_commit)
        conn.commit(tx_commit)

        headers, body = listener.messages.get(timeout=5.0)
        assert body == "tx-committed", f"aborted TX message leaked or wrong body: {body!r}"
        conn.ack(id=headers["ack"])

        try:
            extra = listener.messages.get(timeout=0.3)
            raise AssertionError(f"unexpected extra message after TX: {extra!r}")
        except queue.Empty:
            pass
    finally:
        _safe_disconnect(conn)


def test_stomp_nack_redelivery_and_dead_lettering(cfg: CompatConfig) -> None:
    # Setup AMQP queue with DLX so STOMP NACK with requeue=true vs requeue=false can both be verified!
    dlx = unique("stomp.dlx")
    dlq = unique("stomp.dlq")
    src = unique("stomp.nack.src")

    amqp_conn = open_amqp_connection(cfg)
    c1, l1 = _connect_stomp(cfg)
    try:
        ch = amqp_conn.channel()
        ch.exchange_declare(exchange=dlx, exchange_type="direct", durable=True)
        ch.queue_declare(queue=dlq, durable=True)
        ch.queue_bind(queue=dlq, exchange=dlx, routing_key="stomp-dead")
        ch.queue_declare(
            queue=src,
            durable=True,
            arguments={
                "x-dead-letter-exchange": dlx,
                "x-dead-letter-routing-key": "stomp-dead",
            },
        )

        c1.subscribe(
            destination=f"/amq/queue/{src}",
            id="sub-nack",
            ack="client-individual",
            headers={"receipt": "r-nack-sub"},
        )
        assert l1.receipts.get(timeout=5.0) == "r-nack-sub"

        c1.send(destination=f"/amq/queue/{src}", body="nack-then-dlx")
        h1, b1 = l1.messages.get(timeout=5.0)
        assert b1 == "nack-then-dlx"

        # 1. NACK with requeue=true -> redelivered to subscriber!
        c1.nack(id=h1["ack"], requeue="true")
        h2, b2 = l1.messages.get(timeout=5.0)
        assert b2 == "nack-then-dlx"
        assert h2.get("redelivered") == "true", f"expected redelivered=true header, got {h2}"

        # 2. NACK with requeue=false -> routed to DLX/DLQ!
        c1.nack(id=h2["ack"], requeue="false")
        dl = poll_basic_get(ch, dlq, auto_ack=True, timeout=3.0)
        assert dl is not None and dl[2] == b"nack-then-dlx", "STOMP NACK(requeue=false) must route to DLQ"
    finally:
        _safe_disconnect(c1)
        if amqp_conn.is_open:
            amqp_conn.close()


def test_stomp_receipts_and_custom_headers(cfg: CompatConfig) -> None:
    q = unique("stomp.hdrs")
    conn, listener = _connect_stomp(cfg)
    try:
        conn.subscribe(
            destination=f"/queue/{q}",
            id="sub-hdrs",
            ack="auto",
            headers={"receipt": "rcpt-subscribe"},
        )
        assert listener.receipts.get(timeout=5.0) == "rcpt-subscribe"

        conn.send(
            destination=f"/queue/{q}",
            body="header-check-body",
            content_type="text/plain",
            headers={
                "receipt": "rcpt-send",
                "x-trace-id": "trace-stomp-99",
                "x-env": "compat",
                "correlation-id": "corr-stomp-7",
            },
        )
        assert listener.receipts.get(timeout=5.0) == "rcpt-send"

        headers, body = listener.messages.get(timeout=5.0)
        assert body == "header-check-body"
        assert headers.get("x-trace-id") == "trace-stomp-99", f"missing custom header: {headers}"
        assert headers.get("x-env") == "compat", f"missing custom header: {headers}"
        assert headers.get("correlation-id") == "corr-stomp-7", f"missing correlation-id: {headers}"
        assert headers.get("content-type") == "text/plain"

        # DISCONNECT with receipt must receive matching RECEIPT frame before close.
        conn.disconnect(receipt="rcpt-disconnect")
        assert listener.receipts.get(timeout=5.0) == "rcpt-disconnect"
    finally:
        _safe_disconnect(conn)


def test_stomp_amqp091_bidirectional_bridge(cfg: CompatConfig) -> None:
    q_s2a = unique("bridge.s2a")
    q_a2s = unique("bridge.a2s")

    amqp_conn = open_amqp_connection(cfg)
    stomp_conn, listener = _connect_stomp(cfg)
    try:
        ch = amqp_conn.channel()
        ch.queue_declare(queue=q_s2a, durable=True)
        ch.queue_declare(queue=q_a2s, durable=True)

        # Direction 1: STOMP -> AMQP 0-9-1
        stomp_conn.send(
            destination=f"/queue/{q_s2a}",
            body="stomp-to-amqp-msg",
            headers={"receipt": "r-s2a"},
        )
        assert listener.receipts.get(timeout=5.0) == "r-s2a"
        res = poll_basic_get(ch, q_s2a, auto_ack=True, timeout=3.0)
        assert res is not None and res[2] == b"stomp-to-amqp-msg"

        # Direction 2: AMQP 0-9-1 -> STOMP
        stomp_conn.subscribe(
            destination=f"/queue/{q_a2s}",
            id="sub-a2s",
            ack="auto",
            headers={"receipt": "r-a2s"},
        )
        assert listener.receipts.get(timeout=5.0) == "r-a2s"
        ch.basic_publish(exchange="", routing_key=q_a2s, body=b"amqp-to-stomp-msg")

        _, body = listener.messages.get(timeout=5.0)
        assert body == "amqp-to-stomp-msg"
    finally:
        _safe_disconnect(stomp_conn)
        if amqp_conn.is_open:
            amqp_conn.close()


def test_stomp_invalid_credentials_error_frame(cfg: CompatConfig) -> None:
    conn = stomp.Connection12([(cfg.host, cfg.stomp_port)], vhost=cfg.vhost)
    listener = RecordingListener()
    conn.set_listener("auth-err", listener)

    failed = False
    try:
        conn.connect(cfg.user, "wrong-stomp-password", wait=True)
    except (stomp.exception.ConnectFailedException, stomp.exception.StompException):
        failed = True
    finally:
        _safe_disconnect(conn)

    # Either stomp.py raised ConnectFailedException or listener captured an ERROR frame (or both).
    got_error_frame = False
    try:
        err_hdrs, err_body = listener.errors.get(timeout=1.0)
        got_error_frame = bool(err_hdrs or err_body)
    except queue.Empty:
        pass

    assert failed or got_error_frame, "STOMP broker failed to reject invalid credentials with ERROR frame"
    assert got_error_frame, "expected explicit STOMP ERROR frame on invalid credentials"
