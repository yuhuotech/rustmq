"""Comprehensive RabbitMQ Management HTTP API compatibility tests using stdlib `urllib.request`."""

from __future__ import annotations

import base64
import urllib.parse

from conftest import CompatConfig, mgmt_request, open_amqp_connection, poll_basic_get, unique


def _enc(segment: str) -> str:
    return urllib.parse.quote(segment, safe="")


def test_overview_whoami_aliveness_and_401(cfg: CompatConfig) -> None:
    # 1. Invalid credentials -> 401
    status_bad, _ = mgmt_request(cfg, "GET", "/api/overview", user=cfg.user, password="wrong-mgmt-pass")
    assert status_bad == 401, f"expected 401 for bad password, got {status_bad}"

    # 2. Missing Authorization header -> 401
    status_noauth, _ = mgmt_request(cfg, "GET", "/api/overview", auth=False)
    assert status_noauth == 401, f"expected 401 for missing auth, got {status_noauth}"

    # 3. GET /api/overview -> 200 JSON
    status_ov, overview = mgmt_request(cfg, "GET", "/api/overview")
    assert status_ov == 200 and isinstance(overview, dict)
    assert "management_version" in overview or "rabbitmq_version" in overview

    # 4. GET /api/whoami -> 200 with authenticated user
    status_me, whoami = mgmt_request(cfg, "GET", "/api/whoami")
    assert status_me == 200 and isinstance(whoami, dict)
    assert whoami.get("name") == cfg.user

    # 5. GET /api/aliveness-test/%2F -> 200 {"status": "ok"}
    status_alive, alive = mgmt_request(cfg, "GET", "/api/aliveness-test/%2F")
    assert status_alive == 200 and isinstance(alive, dict)
    assert alive.get("status") == "ok"


def test_vhost_crud_and_404(cfg: CompatConfig) -> None:
    missing = unique("vh.missing")
    st_missing, _ = mgmt_request(cfg, "GET", f"/api/vhosts/{_enc(missing)}")
    assert st_missing == 404, f"expected 404 for nonexistent vhost, got {st_missing}"

    vh = unique("vh.crud")
    try:
        st_put, _ = mgmt_request(cfg, "PUT", f"/api/vhosts/{_enc(vh)}", body={})
        assert st_put in (201, 204), f"expected 201/204 creating vhost, got {st_put}"

        st_get, vh_obj = mgmt_request(cfg, "GET", f"/api/vhosts/{_enc(vh)}")
        assert st_get == 200 and vh_obj["name"] == vh

        st_list, all_vhs = mgmt_request(cfg, "GET", "/api/vhosts")
        assert st_list == 200 and any(v["name"] == vh for v in all_vhs)

        st_del, _ = mgmt_request(cfg, "DELETE", f"/api/vhosts/{_enc(vh)}")
        assert st_del in (200, 204), f"expected 200/204 deleting vhost, got {st_del}"

        st_after, _ = mgmt_request(cfg, "GET", f"/api/vhosts/{_enc(vh)}")
        assert st_after == 404, f"deleted vhost still returned {st_after}"
    finally:
        mgmt_request(cfg, "DELETE", f"/api/vhosts/{_enc(vh)}")


def test_user_permissions_crud_and_real_login(cfg: CompatConfig) -> None:
    username = unique("usr")
    password = "S3cret-Password!"
    q_verify = unique("usr.verify.q")

    try:
        # 1. Create user
        st_u, _ = mgmt_request(
            cfg,
            "PUT",
            f"/api/users/{_enc(username)}",
            body={"password": password, "tags": "administrator"},
        )
        assert st_u in (201, 204), f"expected 201/204 creating user, got {st_u}"

        st_ug, u_obj = mgmt_request(cfg, "GET", f"/api/users/{_enc(username)}")
        assert st_ug == 200 and u_obj["name"] == username

        # 2. Grant vhost permissions
        st_p, _ = mgmt_request(
            cfg,
            "PUT",
            f"/api/permissions/%2F/{_enc(username)}",
            body={"configure": ".*", "write": ".*", "read": ".*"},
        )
        assert st_p in (201, 204), f"expected 201/204 setting permissions, got {st_p}"

        st_pg, p_obj = mgmt_request(cfg, "GET", f"/api/permissions/%2F/{_enc(username)}")
        assert st_pg == 200 and p_obj["user"] == username
        assert p_obj["configure"] == ".*" and p_obj["write"] == ".*" and p_obj["read"] == ".*"

        # 3. Verify newly created user can actually log in via Management HTTP API!
        st_me, me_obj = mgmt_request(cfg, "GET", "/api/whoami", user=username, password=password)
        assert st_me == 200 and me_obj.get("name") == username

        # 4. Verify newly created user can actually log in and pub/sub via real AMQP 0-9-1!
        conn = open_amqp_connection(cfg, user=username, password=password, vhost="/")
        try:
            ch = conn.channel()
            ch.queue_declare(queue=q_verify, durable=True)
            ch.basic_publish(exchange="", routing_key=q_verify, body=b"new-user-ok")
            res = poll_basic_get(ch, q_verify, auto_ack=True)
            assert res is not None and res[2] == b"new-user-ok"
            ch.queue_delete(queue=q_verify)
        finally:
            conn.close()

        # 5. Delete permissions and user -> verify user rejected afterwards.
        st_dp, _ = mgmt_request(cfg, "DELETE", f"/api/permissions/%2F/{_enc(username)}")
        assert st_dp in (200, 204)

        st_du, _ = mgmt_request(cfg, "DELETE", f"/api/users/{_enc(username)}")
        assert st_du in (200, 204)

        st_after, _ = mgmt_request(cfg, "GET", "/api/whoami", user=username, password=password)
        assert st_after == 401, f"deleted user should get 401, got {st_after}"
    finally:
        mgmt_request(cfg, "DELETE", f"/api/users/{_enc(username)}")


def test_exchange_crud_and_http_publish_string_base64(cfg: CompatConfig) -> None:
    ex = unique("mgmt.ex")
    q = unique("mgmt.ex.q")

    try:
        st_ex, _ = mgmt_request(
            cfg,
            "PUT",
            f"/api/exchanges/%2F/{_enc(ex)}",
            body={"type": "direct", "durable": True, "auto_delete": False},
        )
        assert st_ex in (201, 204)

        st_exg, ex_obj = mgmt_request(cfg, "GET", f"/api/exchanges/%2F/{_enc(ex)}")
        assert st_exg == 200 and ex_obj["name"] == ex and ex_obj["type"] == "direct"

        st_q, _ = mgmt_request(cfg, "PUT", f"/api/queues/%2F/{_enc(q)}", body={"durable": True})
        assert st_q in (201, 204)

        st_b, _ = mgmt_request(
            cfg,
            "POST",
            f"/api/bindings/%2F/e/{_enc(ex)}/q/{_enc(q)}",
            body={"routing_key": "rk.http", "arguments": {}},
        )
        assert st_b in (201, 204)

        # 1. Publish string payload
        st_p1, r1 = mgmt_request(
            cfg,
            "POST",
            f"/api/exchanges/%2F/{_enc(ex)}/publish",
            body={
                "routing_key": "rk.http",
                "payload": "hello-utf8-string",
                "payload_encoding": "string",
                "properties": {"content_type": "text/plain"},
            },
        )
        assert st_p1 == 200 and r1.get("routed") is True

        # 2. Publish base64 binary payload (non-UTF-8 bytes!)
        raw_bin = b"\x00\x01\xfe\xffbinary-payload\x80\x99"
        b64_str = base64.b64encode(raw_bin).decode("ascii")
        st_p2, r2 = mgmt_request(
            cfg,
            "POST",
            f"/api/exchanges/%2F/{_enc(ex)}/publish",
            body={
                "routing_key": "rk.http",
                "payload": b64_str,
                "payload_encoding": "base64",
                "properties": {"content_type": "application/octet-stream"},
            },
        )
        assert st_p2 == 200 and r2.get("routed") is True

        # Verify exact bytes delivered via AMQP!
        conn = open_amqp_connection(cfg)
        try:
            ch = conn.channel()
            m1 = poll_basic_get(ch, q, auto_ack=True)
            m2 = poll_basic_get(ch, q, auto_ack=True)
            assert m1 is not None and m1[2] == b"hello-utf8-string"
            assert m2 is not None and m2[2] == raw_bin
        finally:
            conn.close()

        # Delete exchange -> 404
        st_del, _ = mgmt_request(cfg, "DELETE", f"/api/exchanges/%2F/{_enc(ex)}")
        assert st_del in (200, 204)
        st_gone, _ = mgmt_request(cfg, "GET", f"/api/exchanges/%2F/{_enc(ex)}")
        assert st_gone == 404
    finally:
        mgmt_request(cfg, "DELETE", f"/api/queues/%2F/{_enc(q)}")
        mgmt_request(cfg, "DELETE", f"/api/exchanges/%2F/{_enc(ex)}")


def test_queue_crud_http_get_ackmodes_and_purge(cfg: CompatConfig) -> None:
    dlx = unique("mgmt.dlx")
    dlq = unique("mgmt.dlq")
    q = unique("mgmt.q")

    try:
        assert mgmt_request(cfg, "PUT", f"/api/exchanges/%2F/{_enc(dlx)}", body={"type": "direct", "durable": True})[0] in (201, 204)
        assert mgmt_request(cfg, "PUT", f"/api/queues/%2F/{_enc(dlq)}", body={"durable": True})[0] in (201, 204)
        assert mgmt_request(cfg, "POST", f"/api/bindings/%2F/e/{_enc(dlx)}/q/{_enc(dlq)}", body={"routing_key": "dead"})[0] in (201, 204)

        st_q, _ = mgmt_request(
            cfg,
            "PUT",
            f"/api/queues/%2F/{_enc(q)}",
            body={
                "durable": True,
                "arguments": {
                    "x-dead-letter-exchange": dlx,
                    "x-dead-letter-routing-key": "dead",
                },
            },
        )
        assert st_q in (201, 204)

        st_qg, q_obj = mgmt_request(cfg, "GET", f"/api/queues/%2F/{_enc(q)}")
        assert st_qg == 200 and q_obj["name"] == q

        for label in ("msg-1", "msg-2", "msg-3", "msg-4"):
            st_p, r_p = mgmt_request(
                cfg,
                "POST",
                "/api/exchanges/%2F/amq.default/publish",
                body={
                    "routing_key": q,
                    "payload": label,
                    "payload_encoding": "string",
                    "properties": {},
                },
            )
            assert st_p == 200 and r_p.get("routed") is True

        # 1. ack_requeue_true: peeks msg-1 without removing it
        st_g1, g1 = mgmt_request(
            cfg,
            "POST",
            f"/api/queues/%2F/{_enc(q)}/get",
            body={"count": 1, "ackmode": "ack_requeue_true", "encoding": "auto"},
        )
        assert st_g1 == 200 and len(g1) == 1 and g1[0]["payload"] == "msg-1"

        # 2. ack_requeue_false: gets msg-1 again and removes it
        st_g2, g2 = mgmt_request(
            cfg,
            "POST",
            f"/api/queues/%2F/{_enc(q)}/get",
            body={"count": 1, "ackmode": "ack_requeue_false", "encoding": "auto"},
        )
        assert st_g2 == 200 and len(g2) == 1 and g2[0]["payload"] == "msg-1"

        # 3. reject_requeue_false: consumes msg-2 and dead-letters it to DLQ
        st_g3, g3 = mgmt_request(
            cfg,
            "POST",
            f"/api/queues/%2F/{_enc(q)}/get",
            body={"count": 1, "ackmode": "reject_requeue_false", "encoding": "auto"},
        )
        assert st_g3 == 200 and len(g3) == 1 and g3[0]["payload"] == "msg-2"

        st_dl, dl_msgs = mgmt_request(
            cfg,
            "POST",
            f"/api/queues/%2F/{_enc(dlq)}/get",
            body={"count": 1, "ackmode": "ack_requeue_false", "encoding": "auto"},
        )
        assert st_dl == 200 and len(dl_msgs) == 1 and dl_msgs[0]["payload"] == "msg-2"

        # 4. Purge remaining messages (msg-3, msg-4) via DELETE /contents
        st_purge, _ = mgmt_request(cfg, "DELETE", f"/api/queues/%2F/{_enc(q)}/contents")
        assert st_purge in (200, 204)

        st_empty, empty_msgs = mgmt_request(
            cfg,
            "POST",
            f"/api/queues/%2F/{_enc(q)}/get",
            body={"count": 5, "ackmode": "ack_requeue_false", "encoding": "auto"},
        )
        assert st_empty == 200 and empty_msgs == []

        # 5. Delete queue -> 404
        st_del, _ = mgmt_request(cfg, "DELETE", f"/api/queues/%2F/{_enc(q)}")
        assert st_del in (200, 204)
        st_gone, _ = mgmt_request(cfg, "GET", f"/api/queues/%2F/{_enc(q)}")
        assert st_gone == 404
    finally:
        mgmt_request(cfg, "DELETE", f"/api/queues/%2F/{_enc(q)}")
        mgmt_request(cfg, "DELETE", f"/api/queues/%2F/{_enc(dlq)}")
        mgmt_request(cfg, "DELETE", f"/api/exchanges/%2F/{_enc(dlx)}")


def test_bindings_crud(cfg: CompatConfig) -> None:
    ex = unique("mgmt.bind.ex")
    q = unique("mgmt.bind.q")

    try:
        assert mgmt_request(cfg, "PUT", f"/api/exchanges/%2F/{_enc(ex)}", body={"type": "direct", "durable": True})[0] in (201, 204)
        assert mgmt_request(cfg, "PUT", f"/api/queues/%2F/{_enc(q)}", body={"durable": True})[0] in (201, 204)

        st_add, _ = mgmt_request(
            cfg,
            "POST",
            f"/api/bindings/%2F/e/{_enc(ex)}/q/{_enc(q)}",
            body={"routing_key": "rk.alpha", "arguments": {}},
        )
        assert st_add in (201, 204)

        st_list, bindings = mgmt_request(cfg, "GET", f"/api/bindings/%2F/e/{_enc(ex)}/q/{_enc(q)}")
        assert st_list == 200 and isinstance(bindings, list)
        matched = [b for b in bindings if b.get("routing_key") == "rk.alpha"]
        assert len(matched) == 1
        prop_key = matched[0]["properties_key"]

        # Publish succeeds while bound
        st_p1, r1 = mgmt_request(
            cfg,
            "POST",
            f"/api/exchanges/%2F/{_enc(ex)}/publish",
            body={"routing_key": "rk.alpha", "payload": "bound", "payload_encoding": "string", "properties": {}},
        )
        assert st_p1 == 200 and r1.get("routed") is True

        # Delete binding by properties_key
        st_del, _ = mgmt_request(
            cfg,
            "DELETE",
            f"/api/bindings/%2F/e/{_enc(ex)}/q/{_enc(q)}/{_enc(prop_key)}",
        )
        assert st_del in (200, 204)

        # Publish after unbind MUST return routed=false
        st_p2, r2 = mgmt_request(
            cfg,
            "POST",
            f"/api/exchanges/%2F/{_enc(ex)}/publish",
            body={"routing_key": "rk.alpha", "payload": "unbound", "payload_encoding": "string", "properties": {}},
        )
        assert st_p2 == 200 and r2.get("routed") is False
    finally:
        mgmt_request(cfg, "DELETE", f"/api/queues/%2F/{_enc(q)}")
        mgmt_request(cfg, "DELETE", f"/api/exchanges/%2F/{_enc(ex)}")


def test_policies_crud(cfg: CompatConfig) -> None:
    pol = unique("pol")

    try:
        pol_body = {
            "pattern": r"^py\.pol\.target\.",
            "definition": {"max-length": 50},
            "priority": 5,
            "apply-to": "queues",
        }
        st_pp, _ = mgmt_request(cfg, "PUT", f"/api/policies/%2F/{_enc(pol)}", body=pol_body)
        assert st_pp in (201, 204)

        st_pg, p_obj = mgmt_request(cfg, "GET", f"/api/policies/%2F/{_enc(pol)}")
        assert st_pg == 200 and p_obj["name"] == pol
        assert p_obj["pattern"] == pol_body["pattern"]
        assert p_obj["definition"]["max-length"] == 50

        st_pl, pols = mgmt_request(cfg, "GET", "/api/policies/%2F")
        assert st_pl == 200 and any(p["name"] == pol for p in pols)

        st_pd, _ = mgmt_request(cfg, "DELETE", f"/api/policies/%2F/{_enc(pol)}")
        assert st_pd in (200, 204)
        st_pgone, _ = mgmt_request(cfg, "GET", f"/api/policies/%2F/{_enc(pol)}")
        assert st_pgone == 404
    finally:
        mgmt_request(cfg, "DELETE", f"/api/policies/%2F/{_enc(pol)}")


def test_parameters_crud(cfg: CompatConfig) -> None:
    param_comp = "federation-upstream"
    param_name = unique("param")

    try:
        param_body = {"value": {"uri": "amqp://127.0.0.1:5672", "expires": 3600000}}
        st_rp, _ = mgmt_request(
            cfg,
            "PUT",
            f"/api/parameters/{_enc(param_comp)}/%2F/{_enc(param_name)}",
            body=param_body,
        )
        assert st_rp in (201, 204)

        st_rg, r_obj = mgmt_request(
            cfg,
            "GET",
            f"/api/parameters/{_enc(param_comp)}/%2F/{_enc(param_name)}",
        )
        assert st_rg == 200 and r_obj["name"] == param_name and r_obj["component"] == param_comp
        assert r_obj["value"]["uri"] == "amqp://127.0.0.1:5672"

        st_rl, params = mgmt_request(cfg, "GET", "/api/parameters")
        assert st_rl == 200 and any(p["name"] == param_name for p in params)

        st_rd, _ = mgmt_request(
            cfg,
            "DELETE",
            f"/api/parameters/{_enc(param_comp)}/%2F/{_enc(param_name)}",
        )
        assert st_rd in (200, 204)
        st_rgone, _ = mgmt_request(
            cfg,
            "GET",
            f"/api/parameters/{_enc(param_comp)}/%2F/{_enc(param_name)}",
        )
        assert st_rgone == 404
    finally:
        mgmt_request(cfg, "DELETE", f"/api/parameters/{_enc(param_comp)}/%2F/{_enc(param_name)}")


def test_definitions_export_and_import(cfg: CompatConfig) -> None:
    ex = unique("def.ex")
    q = unique("def.q")
    rk = "def.route"

    try:
        assert mgmt_request(cfg, "PUT", f"/api/exchanges/%2F/{_enc(ex)}", body={"type": "direct", "durable": True})[0] in (201, 204)
        assert mgmt_request(cfg, "PUT", f"/api/queues/%2F/{_enc(q)}", body={"durable": True})[0] in (201, 204)
        assert mgmt_request(cfg, "POST", f"/api/bindings/%2F/e/{_enc(ex)}/q/{_enc(q)}", body={"routing_key": rk, "arguments": {}})[0] in (201, 204)

        # 1. Export definitions and locate our topology
        st_exp, defs = mgmt_request(cfg, "GET", "/api/definitions")
        assert st_exp == 200 and isinstance(defs, dict)
        ex_defs = [e for e in defs.get("exchanges", []) if e.get("name") == ex]
        q_defs = [item for item in defs.get("queues", []) if item.get("name") == q]
        b_defs = [
            b
            for b in defs.get("bindings", [])
            if b.get("source") == ex and b.get("destination") == q and b.get("routing_key") == rk
        ]
        assert len(ex_defs) == 1, f"exported definitions missing exchange {ex}"
        assert len(q_defs) == 1, f"exported definitions missing queue {q}"
        assert len(b_defs) == 1, f"exported definitions missing binding {ex}->{q}"

        # 2. Delete exchange and queue
        assert mgmt_request(cfg, "DELETE", f"/api/queues/%2F/{_enc(q)}")[0] in (200, 204)
        assert mgmt_request(cfg, "DELETE", f"/api/exchanges/%2F/{_enc(ex)}")[0] in (200, 204)
        assert mgmt_request(cfg, "GET", f"/api/queues/%2F/{_enc(q)}")[0] == 404
        assert mgmt_request(cfg, "GET", f"/api/exchanges/%2F/{_enc(ex)}")[0] == 404

        # 3. Re-import exported subset via POST /api/definitions
        st_imp, _ = mgmt_request(
            cfg,
            "POST",
            "/api/definitions",
            body={
                "exchanges": ex_defs,
                "queues": q_defs,
                "bindings": b_defs,
            },
        )
        assert st_imp in (200, 201, 204), f"expected 200/201/204 importing definitions, got {st_imp}"

        # 4. Verify exchange, queue, and binding were all recreated and work end-to-end!
        assert mgmt_request(cfg, "GET", f"/api/exchanges/%2F/{_enc(ex)}")[0] == 200
        assert mgmt_request(cfg, "GET", f"/api/queues/%2F/{_enc(q)}")[0] == 200

        st_pub, r_pub = mgmt_request(
            cfg,
            "POST",
            f"/api/exchanges/%2F/{_enc(ex)}/publish",
            body={"routing_key": rk, "payload": "after-import", "payload_encoding": "string", "properties": {}},
        )
        assert st_pub == 200 and r_pub.get("routed") is True

        st_get, msgs = mgmt_request(
            cfg,
            "POST",
            f"/api/queues/%2F/{_enc(q)}/get",
            body={"count": 1, "ackmode": "ack_requeue_false", "encoding": "auto"},
        )
        assert st_get == 200 and len(msgs) == 1 and msgs[0]["payload"] == "after-import"
    finally:
        mgmt_request(cfg, "DELETE", f"/api/queues/%2F/{_enc(q)}")
        mgmt_request(cfg, "DELETE", f"/api/exchanges/%2F/{_enc(ex)}")
