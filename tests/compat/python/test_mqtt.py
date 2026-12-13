"""Comprehensive MQTT 3.1.1 & MQTT 5.0 compatibility tests using official `paho-mqtt`."""

from __future__ import annotations

import queue
import threading
import time
from typing import Any

import paho.mqtt.client as mqtt
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.properties import Properties

from conftest import CompatConfig, open_amqp_connection, poll_basic_get, unique


def _connect_mqtt(
    cfg: CompatConfig,
    *,
    client_id: str,
    protocol: int = mqtt.MQTTv5,
    clean_session: bool | None = None,
    clean_start: Any = mqtt.MQTT_CLEAN_START_FIRST_ONLY,
    connect_properties: Properties | None = None,
    will: tuple[str, bytes, int, bool] | None = None,
    user: str | None = None,
    password: str | None = None,
    on_message=None,
    timeout: float = 5.0,
) -> tuple[mqtt.Client, threading.Event, list[Any]]:
    connected = threading.Event()
    rc_box: list[Any] = []

    kwargs: dict[str, Any] = {
        "callback_api_version": mqtt.CallbackAPIVersion.VERSION2,
        "client_id": client_id,
        "protocol": protocol,
        "reconnect_on_failure": False,
    }
    if protocol != mqtt.MQTTv5 and clean_session is not None:
        kwargs["clean_session"] = clean_session

    cli = mqtt.Client(**kwargs)
    cli.username_pw_set(
        user if user is not None else cfg.user,
        password if password is not None else cfg.password,
    )
    if will is not None:
        w_topic, w_payload, w_qos, w_retain = will
        cli.will_set(w_topic, payload=w_payload, qos=w_qos, retain=w_retain)

    def _on_connect(_c, _u, _f, reason_code, _props):
        rc_box.append(reason_code)
        connected.set()

    cli.on_connect = _on_connect
    if on_message is not None:
        cli.on_message = on_message

    if protocol == mqtt.MQTTv5:
        cli.connect(
            cfg.host,
            cfg.mqtt_port,
            keepalive=30,
            clean_start=clean_start,
            properties=connect_properties,
        )
    else:
        cli.connect(cfg.host, cfg.mqtt_port, keepalive=30)

    cli.loop_start()
    assert connected.wait(timeout), f"MQTT client {client_id} timed out waiting for CONNACK"
    return cli, connected, rc_box


def _subscribe_and_wait(
    cli: mqtt.Client, topic: str, qos: int = 1, timeout: float = 5.0
) -> None:
    subbed = threading.Event()
    cli.on_subscribe = lambda _c, _u, _mid, _rcs, _props: subbed.set()
    res, _ = cli.subscribe(topic, qos=qos)
    assert res == mqtt.MQTT_ERR_SUCCESS, f"subscribe failed: {res}"
    assert subbed.wait(timeout), f"timed out waiting for SUBACK on {topic}"


def _close_mqtt(cli: mqtt.Client) -> None:
    try:
        cli.disconnect()
    except Exception:
        pass
    cli.loop_stop()


def test_mqtt311_qos0_1_2_and_wildcards(cfg: CompatConfig) -> None:
    prefix = unique("m311").replace(".", "/")
    rx_plus: queue.Queue[tuple[str, bytes, int]] = queue.Queue()
    rx_hash: queue.Queue[tuple[str, bytes, int]] = queue.Queue()

    sub_plus, _, rc1 = _connect_mqtt(
        cfg,
        client_id=unique("m311-plus"),
        protocol=mqtt.MQTTv311,
        clean_session=True,
        on_message=lambda _c, _u, m: rx_plus.put((m.topic, m.payload, m.qos)),
    )
    sub_hash, _, rc2 = _connect_mqtt(
        cfg,
        client_id=unique("m311-hash"),
        protocol=mqtt.MQTTv311,
        clean_session=True,
        on_message=lambda _c, _u, m: rx_hash.put((m.topic, m.payload, m.qos)),
    )
    pub, _, rc3 = _connect_mqtt(
        cfg,
        client_id=unique("m311-pub"),
        protocol=mqtt.MQTTv311,
        clean_session=True,
    )
    try:
        assert rc1[0] == 0 and rc2[0] == 0 and rc3[0] == 0
        _subscribe_and_wait(sub_plus, f"{prefix}/+/temp", qos=2)
        _subscribe_and_wait(sub_hash, f"{prefix}/#", qos=2)

        for qos, topic, payload in (
            (0, f"{prefix}/room1/temp", b"qos0-val"),
            (1, f"{prefix}/room2/temp", b"qos1-val"),
            (2, f"{prefix}/room3/sub/deep", b"qos2-deep"),
        ):
            info = pub.publish(topic, payload, qos=qos)
            info.wait_for_publish(timeout=5.0)

        got_plus = [rx_plus.get(timeout=5.0) for _ in range(2)]
        assert {(t, p) for t, p, _ in got_plus} == {
            (f"{prefix}/room1/temp", b"qos0-val"),
            (f"{prefix}/room2/temp", b"qos1-val"),
        }
        # Deep 2-level topic MUST NOT match single-level '+' wildcard.
        try:
            extra = rx_plus.get(timeout=0.25)
            raise AssertionError(f"'+' wildcard matched multi-level topic: {extra!r}")
        except queue.Empty:
            pass

        got_hash = [rx_hash.get(timeout=5.0) for _ in range(3)]
        assert {(t, p) for t, p, _ in got_hash} == {
            (f"{prefix}/room1/temp", b"qos0-val"),
            (f"{prefix}/room2/temp", b"qos1-val"),
            (f"{prefix}/room3/sub/deep", b"qos2-deep"),
        }
    finally:
        for c in (pub, sub_plus, sub_hash):
            _close_mqtt(c)


def test_mqtt5_connack_qos_and_properties(cfg: CompatConfig) -> None:
    prefix = unique("m5props").replace(".", "/")
    received: queue.Queue[mqtt.MQTTMessage] = queue.Queue()

    sub, _, rc_sub = _connect_mqtt(
        cfg,
        client_id=unique("m5-sub"),
        protocol=mqtt.MQTTv5,
        on_message=lambda _c, _u, m: received.put(m),
    )
    pub, _, rc_pub = _connect_mqtt(
        cfg,
        client_id=unique("m5-pub"),
        protocol=mqtt.MQTTv5,
    )
    try:
        assert rc_sub[0] == 0 and rc_pub[0] == 0
        _subscribe_and_wait(sub, f"{prefix}/#", qos=2)

        for qos in (0, 1, 2):
            props = Properties(PacketTypes.PUBLISH)
            props.UserProperty = [("trace-id", f"tr-{qos}"), ("sdk", "paho-v5")]
            props.ResponseTopic = f"{prefix}/reply/{qos}"
            props.CorrelationData = f"corr-{qos}".encode()

            info = pub.publish(
                f"{prefix}/req/{qos}",
                payload=f"body-qos-{qos}".encode(),
                qos=qos,
                properties=props,
            )
            info.wait_for_publish(timeout=5.0)

        msgs: dict[str, mqtt.MQTTMessage] = {}
        for _ in range(3):
            m = received.get(timeout=5.0)
            msgs[m.topic] = m

        for qos in (0, 1, 2):
            m = msgs[f"{prefix}/req/{qos}"]
            assert m.payload == f"body-qos-{qos}".encode()
            assert m.properties is not None, f"missing MQTT 5 properties on QoS {qos} message"
            user_props = dict(getattr(m.properties, "UserProperty", []) or [])
            assert user_props.get("trace-id") == f"tr-{qos}", f"UserProperty lost: {user_props}"
            assert user_props.get("sdk") == "paho-v5", f"UserProperty lost: {user_props}"
            assert getattr(m.properties, "ResponseTopic", None) == f"{prefix}/reply/{qos}"
            assert getattr(m.properties, "CorrelationData", None) == f"corr-{qos}".encode()
    finally:
        _close_mqtt(pub)
        _close_mqtt(sub)


def test_mqtt_retained_delivery_overwrite_and_clear(cfg: CompatConfig) -> None:
    topic = unique("mret").replace(".", "/") + "/state"
    pub, _, rc = _connect_mqtt(cfg, client_id=unique("mret-pub"), protocol=mqtt.MQTTv5)
    try:
        assert rc[0] == 0

        # 1. Publish initial retained message
        pub.publish(topic, b"v1", qos=1, retain=True).wait_for_publish(timeout=5.0)

        q1: queue.Queue[mqtt.MQTTMessage] = queue.Queue()
        s1, _, _ = _connect_mqtt(
            cfg,
            client_id=unique("mret-s1"),
            protocol=mqtt.MQTTv5,
            on_message=lambda _c, _u, m: q1.put(m),
        )
        try:
            _subscribe_and_wait(s1, topic, qos=1)
            m1 = q1.get(timeout=5.0)
            assert m1.payload == b"v1" and m1.retain is True
        finally:
            _close_mqtt(s1)

        # 2. Overwrite retained message
        pub.publish(topic, b"v2-updated", qos=1, retain=True).wait_for_publish(timeout=5.0)

        q2: queue.Queue[mqtt.MQTTMessage] = queue.Queue()
        s2, _, _ = _connect_mqtt(
            cfg,
            client_id=unique("mret-s2"),
            protocol=mqtt.MQTTv5,
            on_message=lambda _c, _u, m: q2.put(m),
        )
        try:
            _subscribe_and_wait(s2, topic, qos=1)
            m2 = q2.get(timeout=5.0)
            assert m2.payload == b"v2-updated" and m2.retain is True
        finally:
            _close_mqtt(s2)

        # 3. Clear retained message with empty payload + retain=True
        pub.publish(topic, b"", qos=1, retain=True).wait_for_publish(timeout=5.0)

        q3: queue.Queue[mqtt.MQTTMessage] = queue.Queue()
        s3, _, _ = _connect_mqtt(
            cfg,
            client_id=unique("mret-s3"),
            protocol=mqtt.MQTTv5,
            on_message=lambda _c, _u, m: q3.put(m),
        )
        try:
            _subscribe_and_wait(s3, topic, qos=1)
            try:
                unexpected = q3.get(timeout=0.35)
                raise AssertionError(
                    f"cleared retained message was still delivered: {unexpected.payload!r}"
                )
            except queue.Empty:
                pass
        finally:
            _close_mqtt(s3)
    finally:
        _close_mqtt(pub)


def test_mqtt_lwt_fires_on_abrupt_drop_not_clean_disconnect(cfg: CompatConfig) -> None:
    base = unique("mlwt").replace(".", "/")
    clean_topic = f"{base}/clean"
    crash_topic = f"{base}/crash"
    rx: queue.Queue[tuple[str, bytes]] = queue.Queue()

    watcher, _, rc = _connect_mqtt(
        cfg,
        client_id=unique("mlwt-watch"),
        protocol=mqtt.MQTTv5,
        on_message=lambda _c, _u, m: rx.put((m.topic, m.payload)),
    )
    try:
        assert rc[0] == 0
        _subscribe_and_wait(watcher, f"{base}/#", qos=1)

        # 1. Clean DISCONNECT must NOT publish the will message.
        clean_cli, _, rc_c = _connect_mqtt(
            cfg,
            client_id=unique("mlwt-clean"),
            protocol=mqtt.MQTTv5,
            will=(clean_topic, b"should-not-fire", 1, False),
        )
        assert rc_c[0] == 0
        _close_mqtt(clean_cli)
        try:
            got = rx.get(timeout=0.35)
            raise AssertionError(f"LWT fired on clean disconnect: {got!r}")
        except queue.Empty:
            pass

        # 2. Abrupt TCP close without DISCONNECT MUST publish the will message.
        crash_cli, _, rc_x = _connect_mqtt(
            cfg,
            client_id=unique("mlwt-crash"),
            protocol=mqtt.MQTTv5,
            will=(crash_topic, b"worker-died", 1, False),
        )
        assert rc_x[0] == 0
        sock = crash_cli.socket()
        assert sock is not None
        sock.close()
        crash_cli.loop_stop()

        topic, payload = rx.get(timeout=5.0)
        assert topic == crash_topic and payload == b"worker-died"
    finally:
        _close_mqtt(watcher)


def test_mqtt_persistent_session_offline_buffering(cfg: CompatConfig) -> None:
    topic = unique("mpersist").replace(".", "/") + "/jobs"
    sub_id = unique("mpersist-sub")

    # 1. Subscriber connects with clean_session=False, subscribes QoS 1, then goes offline.
    sub1, _, rc1 = _connect_mqtt(
        cfg,
        client_id=sub_id,
        protocol=mqtt.MQTTv311,
        clean_session=False,
    )
    assert rc1[0] == 0
    _subscribe_and_wait(sub1, topic, qos=1)
    _close_mqtt(sub1)
    time.sleep(0.1)

    # 2. Publisher sends QoS 1 messages while subscriber is offline.
    pub, _, rc_p = _connect_mqtt(
        cfg,
        client_id=unique("mpersist-pub"),
        protocol=mqtt.MQTTv311,
        clean_session=True,
    )
    try:
        assert rc_p[0] == 0
        pub.publish(topic, b"offline-1", qos=1).wait_for_publish(timeout=5.0)
        pub.publish(topic, b"offline-2", qos=1).wait_for_publish(timeout=5.0)
    finally:
        _close_mqtt(pub)

    # 3. Subscriber reconnects with same client_id & clean_session=False (no re-subscribe needed).
    rx: queue.Queue[bytes] = queue.Queue()
    sub2, _, rc2 = _connect_mqtt(
        cfg,
        client_id=sub_id,
        protocol=mqtt.MQTTv311,
        clean_session=False,
        on_message=lambda _c, _u, m: rx.put(m.payload),
    )
    try:
        assert rc2[0] == 0
        got = [rx.get(timeout=5.0), rx.get(timeout=5.0)]
        assert got == [b"offline-1", b"offline-2"]
    finally:
        _close_mqtt(sub2)


def test_mqtt5_message_expiry_interval(cfg: CompatConfig) -> None:
    base = unique("m5exp").replace(".", "/")
    topic_exp = f"{base}/short"
    topic_live = f"{base}/long"

    pub, _, rc_p = _connect_mqtt(cfg, client_id=unique("m5exp-pub"), protocol=mqtt.MQTTv5)
    try:
        assert rc_p[0] == 0

        # Publish retained messages: one with 1s MessageExpiryInterval, one with 60s.
        p_short = Properties(PacketTypes.PUBLISH)
        p_short.MessageExpiryInterval = 1
        pub.publish(topic_exp, b"must-expire", qos=1, retain=True, properties=p_short).wait_for_publish(
            timeout=5.0
        )

        p_long = Properties(PacketTypes.PUBLISH)
        p_long.MessageExpiryInterval = 60
        pub.publish(topic_live, b"must-survive", qos=1, retain=True, properties=p_long).wait_for_publish(
            timeout=5.0
        )

        # Wait past the 1s expiry interval.
        time.sleep(1.35)

        rx: queue.Queue[tuple[str, bytes]] = queue.Queue()
        sub, _, rc_s = _connect_mqtt(
            cfg,
            client_id=unique("m5exp-sub"),
            protocol=mqtt.MQTTv5,
            on_message=lambda _c, _u, m: rx.put((m.topic, m.payload)),
        )
        try:
            assert rc_s[0] == 0
            _subscribe_and_wait(sub, f"{base}/#", qos=1)
            t, body = rx.get(timeout=3.0)
            assert (t, body) == (topic_live, b"must-survive")

            # Expired message must NOT be delivered.
            try:
                extra = rx.get(timeout=0.35)
                raise AssertionError(f"expired MQTT 5 message was still delivered: {extra!r}")
            except queue.Empty:
                pass
        finally:
            _close_mqtt(sub)
    finally:
        _close_mqtt(pub)


def test_mqtt_amqp091_bidirectional_bridge(cfg: CompatConfig) -> None:
    base_dot = unique("mbridge")
    base_slash = base_dot.replace(".", "/")

    amqp_conn = open_amqp_connection(cfg)
    mqtt_cli = None
    try:
        ch = amqp_conn.channel()
        q_from_mqtt = unique("mbridge.from.mqtt")
        ch.queue_declare(queue=q_from_mqtt, durable=True)
        ch.queue_bind(queue=q_from_mqtt, exchange="amq.topic", routing_key=f"{base_dot}.m2a.#")

        mqtt_rx: queue.Queue[tuple[str, bytes]] = queue.Queue()
        mqtt_cli, _, rc = _connect_mqtt(
            cfg,
            client_id=unique("mbridge-cli"),
            protocol=mqtt.MQTTv5,
            on_message=lambda _c, _u, m: mqtt_rx.put((m.topic, m.payload)),
        )
        assert rc[0] == 0
        _subscribe_and_wait(mqtt_cli, f"{base_slash}/a2m/#", qos=1)

        # Direction 1: MQTT -> AMQP 0-9-1 (amq.topic converts '/' <-> '.')
        mqtt_cli.publish(f"{base_slash}/m2a/sensor1", b"from-mqtt-payload", qos=1).wait_for_publish(
            timeout=5.0
        )
        res = poll_basic_get(ch, q_from_mqtt, auto_ack=True, timeout=3.0)
        assert res is not None, "AMQP queue did not receive bridged MQTT message"
        assert res[2] == b"from-mqtt-payload"
        assert res[0].routing_key == f"{base_dot}.m2a.sensor1"

        # Direction 2: AMQP 0-9-1 (amq.topic) -> MQTT
        ch.basic_publish(
            exchange="amq.topic",
            routing_key=f"{base_dot}.a2m.alert1",
            body=b"from-amqp-payload",
        )
        mt, mp = mqtt_rx.get(timeout=5.0)
        assert mt == f"{base_slash}/a2m/alert1"
        assert mp == b"from-amqp-payload"
    finally:
        if mqtt_cli is not None:
            _close_mqtt(mqtt_cli)
        if amqp_conn.is_open:
            amqp_conn.close()


def test_mqtt_auth_failure_connack_reason(cfg: CompatConfig) -> None:
    # 1. MQTT 3.1.1 invalid credentials -> wire CONNACK rc 4/5, which paho-mqtt v2 VERSION2
    # converts via convert_connack_rc_to_reason_code() to ReasonCode 134 ("Bad user name or password")
    # or 135 ("Not authorized").
    c311, _, rc311 = _connect_mqtt(
        cfg,
        client_id=unique("mauth-311"),
        protocol=mqtt.MQTTv311,
        clean_session=True,
        user=cfg.user,
        password="bad-password-311",
    )
    try:
        assert rc311[0].is_failure, f"expected MQTT 3.1.1 auth failure, got {rc311[0]!r}"
        assert rc311[0].value in (134, 135) and str(rc311[0]) in (
            "Bad user name or password",
            "Not authorized",
        ), f"expected Bad user name or password / Not authorized, got {rc311[0]!r}"
    finally:
        _close_mqtt(c311)

    # 2. MQTT 5.0 invalid credentials -> CONNACK reason code 0x86 (134) or 0x87 (135)
    c5, _, rc5 = _connect_mqtt(
        cfg,
        client_id=unique("mauth-5"),
        protocol=mqtt.MQTTv5,
        user=cfg.user,
        password="bad-password-5",
    )
    try:
        assert rc5[0].is_failure, f"expected MQTT 5.0 auth failure, got {rc5[0]!r}"
        assert rc5[0].value in (134, 135), (
            f"expected MQTT 5 reason code 134 (Bad user name or password) or 135 (Not authorized), got {rc5[0]!r}"
        )
    finally:
        _close_mqtt(c5)
