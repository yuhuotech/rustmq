#!/usr/bin/env python3
"""Official Python SDK compatibility suite (pika AMQP 0-9-1 + paho-mqtt v5.0)."""

import base64
import json
import os
import queue
import sys
import threading
import time
import urllib.request

import paho.mqtt.client as mqtt
import pika


def env_or(key: str, fallback: str) -> str:
    return os.environ.get(key) or fallback


def env_int_or(key: str, fallback: int) -> int:
    v = os.environ.get(key)
    return int(v) if v else fallback


def test_pika_official_sdk() -> None:
    host = env_or("RUSTMQ_HOST", "127.0.0.1")
    port = env_int_or("RUSTMQ_AMQP_PORT", 25672)
    print(f"[Python 1/3] Official pika AMQP 0-9-1 ({host}:{port})...")

    creds = pika.PlainCredentials("guest", "guest")
    params = pika.ConnectionParameters(
        host=host,
        port=port,
        virtual_host="/",
        credentials=creds,
        heartbeat=30,
    )
    conn = pika.BlockingConnection(params)
    try:
        ch = conn.channel()
        ch.confirm_delivery()

        ch.exchange_declare(exchange="py.fanout", exchange_type="fanout", durable=True)
        ch.queue_declare(queue="py.q1", durable=True)
        ch.queue_declare(queue="py.q2", durable=True)
        ch.queue_bind(queue="py.q1", exchange="py.fanout", routing_key="")
        ch.queue_bind(queue="py.q2", exchange="py.fanout", routing_key="")

        # Publish a large 200 KiB multi-frame body (exceeding frame_max=131072) + rich headers!
        large_payload = b"P" * 204800
        props = pika.BasicProperties(
            content_type="application/octet-stream",
            delivery_mode=2,
            correlation_id="py-corr-001",
            headers={"lang": "python", "count": 42, "nested": {"ok": True}},
        )
        ch.basic_publish(
            exchange="py.fanout",
            routing_key="",
            body=large_payload,
            properties=props,
            mandatory=True,
        )

        # Verify both fanout queues received the exact 200 KiB payload & properties.
        for qname in ("py.q1", "py.q2"):
            method, rx_props, body = ch.basic_get(queue=qname, auto_ack=False)
            assert method is not None, f"expected message in {qname}"
            assert body == large_payload, f"payload mismatch in {qname}: len={len(body)}"
            assert rx_props.correlation_id == "py-corr-001"
            assert rx_props.headers["lang"] == "python"
            assert rx_props.headers["count"] == 42
            if qname == "py.q1":
                # Nack with requeue=True -> verify redelivered=True on re-fetch!
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
                method2, _, body2 = ch.basic_get(queue=qname, auto_ack=False)
                assert method2 is not None and method2.redelivered is True
                assert body2 == large_payload
                ch.basic_ack(delivery_tag=method2.delivery_tag)
            else:
                ch.basic_ack(delivery_tag=method.delivery_tag)

        # TTL expiration -> Dead-Letter Exchange test.
        ch.exchange_declare(exchange="py.dlx", exchange_type="direct", durable=True)
        ch.queue_declare(queue="py.dlq", durable=True)
        ch.queue_bind(queue="py.dlq", exchange="py.dlx", routing_key="ttl-dead")
        ch.queue_declare(
            queue="py.ttl.q",
            durable=True,
            arguments={
                "x-message-ttl": 150,
                "x-dead-letter-exchange": "py.dlx",
                "x-dead-letter-routing-key": "ttl-dead",
            },
        )
        ch.basic_publish(exchange="", routing_key="py.ttl.q", body=b"expire-me")

        dlq_body = None
        deadline = time.time() + 4.0
        while time.time() < deadline:
            m, _, b = ch.basic_get(queue="py.dlq", auto_ack=True)
            if m is not None:
                dlq_body = b
                break
            time.sleep(0.05)
        assert dlq_body == b"expire-me", f"expected expired message in py.dlq, got {dlq_body!r}"
    finally:
        conn.close()

    print("[Python 1/3] PASS: pika (Confirms, Fanout, 200KiB multi-frame, Nack redelivered, TTL->DLX)")


def test_paho_mqtt_v5_sdk() -> None:
    host = env_or("RUSTMQ_HOST", "127.0.0.1")
    port = env_int_or("RUSTMQ_MQTT_PORT", 21883)
    print(f"[Python 2/3] Official paho-mqtt v5.0 ({host}:{port})...")

    received: queue.Queue[tuple[str, bytes, bool]] = queue.Queue()
    connected = threading.Event()

    def on_connect(client, userdata, flags, reason_code, properties):
        if reason_code == 0:
            connected.set()

    def on_message(client, userdata, msg):
        received.put((msg.topic, msg.payload, msg.retain))

    pub = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id="py-mqtt5-pub",
        protocol=mqtt.MQTTv5,
    )
    pub.username_pw_set("guest", "guest")
    pub.on_connect = on_connect
    pub.connect(host, port, keepalive=30)
    pub.loop_start()
    try:
        assert connected.wait(5.0), "MQTT v5 publisher failed to connect"
        info = pub.publish("py/status/node1", b"online-v5", qos=1, retain=True)
        info.wait_for_publish(timeout=5.0)

        # Fresh subscriber must immediately receive the retained message!
        sub_connected = threading.Event()
        sub = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id="py-mqtt5-sub",
            protocol=mqtt.MQTTv5,
        )
        sub.username_pw_set("guest", "guest")
        sub.on_connect = lambda c, u, f, rc, p: sub_connected.set() if rc == 0 else None
        sub.on_message = on_message
        sub.connect(host, port, keepalive=30)
        sub.loop_start()
        try:
            assert sub_connected.wait(5.0), "MQTT v5 subscriber failed to connect"
            sub.subscribe("py/status/#", qos=1)
            topic, payload, retain = received.get(timeout=5.0)
            assert topic == "py/status/node1"
            assert payload == b"online-v5"
            assert retain is True
        finally:
            sub.loop_stop()
            sub.disconnect()
    finally:
        pub.loop_stop()
        pub.disconnect()

    print("[Python 2/3] PASS: paho-mqtt v5.0 (MQTT 5.0 CONNACK + Retained message immediate delivery)")


def test_management_api_from_python() -> None:
    mgmt = env_or("RUSTMQ_MGMT_ADDR", "127.0.0.1:25673")
    print(f"[Python 3/3] RabbitMQ Management HTTP API ({mgmt})...")
    token = base64.b64encode(b"guest:guest").decode("ascii")
    req = urllib.request.Request(
        f"http://{mgmt}/api/definitions",
        headers={"Authorization": f"Basic {token}"},
    )
    with urllib.request.urlopen(req, timeout=5) as resp:
        assert resp.status == 200
        defs = json.loads(resp.read().decode("utf-8"))
        qnames = {q["name"] for q in defs.get("queues", [])}
        assert "py.q1" in qnames and "py.dlq" in qnames, f"expected py queues in definitions: {qnames}"
    print("[Python 3/3] PASS: Management HTTP API /api/definitions")


def main() -> int:
    suites = [
        ("Python pika AMQP 0-9-1", test_pika_official_sdk),
        ("Python paho-mqtt v5.0", test_paho_mqtt_v5_sdk),
        ("Python Management API", test_management_api_from_python),
    ]
    failed = 0
    for name, fn in suites:
        try:
            fn()
        except Exception as exc:
            print(f"FAIL [{name}]: {exc}", file=sys.stderr)
            failed += 1
    if failed:
        print(f"{failed}/{len(suites)} Python official SDK suites failed!", file=sys.stderr)
        return 1
    print("ALL 3/3 PYTHON OFFICIAL SDK SUITES PASSED!")
    return 0


if __name__ == "__main__":
    sys.exit(main())
